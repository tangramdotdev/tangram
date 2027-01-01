use {
	crate::{
		Component,
		graph::{
			Graph,
			put::{Actions, Node},
		},
		put::State,
	},
	futures::{StreamExt as _, TryStreamExt as _},
	std::sync::{Arc, Mutex},
	tangram_client::{authorization::Subject, prelude::*},
	tangram_server_core::Session,
};

#[cfg(test)]
mod tests;

/// The work that each change to the graph gives to the stages.
pub(super) struct Queue {
	/// Notifies the stages that wait for a node that the peer has more nodes.
	available: tokio::sync::Notify,

	database: async_channel::Sender<Node>,
	graph: Arc<Mutex<Graph>>,
	lookups: async_channel::Sender<Option<Subject>>,
	objects: crate::priority::Queue<Node>,
	processes: crate::priority::Queue<Node>,
	sandboxes: async_channel::Sender<Node>,
	specifiers: async_channel::Sender<tg::Specifier>,

	/// The objects that the store stage reads.
	pub store_objects: crate::priority::Queue<Node>,

	/// The processes that the store stage reads.
	pub store_processes: crate::priority::Queue<Node>,
}

pub(super) struct Receivers {
	pub database: async_channel::Receiver<Node>,

	/// The subjects whose lookups finished, or none for the caller.
	pub lookups: async_channel::Receiver<Option<Subject>>,

	pub sandboxes: async_channel::Receiver<Node>,

	/// The specifiers to resolve.
	pub specifiers: async_channel::Receiver<tg::Specifier>,
}

pub(super) struct SyncPutQueueArg {
	pub database_sender: tokio::sync::mpsc::Sender<Node>,
	pub index_object_sender: tokio::sync::mpsc::Sender<tg::object::Id>,
	pub index_process_sender: tokio::sync::mpsc::Sender<tg::process::Id>,
	pub queue_database_receiver: async_channel::Receiver<Node>,
	pub queue_sandbox_receiver: async_channel::Receiver<Node>,
	pub sandbox_sender: tokio::sync::mpsc::Sender<Node>,
	pub state: Arc<State>,
}

impl Queue {
	pub fn new(capacity: usize, graph: Arc<Mutex<Graph>>) -> (Self, Receivers) {
		let (database_sender, database) = async_channel::unbounded();
		let (lookups_sender, lookups) = async_channel::unbounded();
		let (sandboxes_sender, sandboxes) = async_channel::unbounded();
		let (specifiers_sender, specifiers) = async_channel::unbounded();
		let queue = Self {
			available: tokio::sync::Notify::new(),
			database: database_sender,
			graph,
			lookups: lookups_sender,
			objects: crate::priority::Queue::default(),
			processes: crate::priority::Queue::default(),
			sandboxes: sandboxes_sender,
			specifiers: specifiers_sender,
			store_objects: crate::priority::Queue::new(capacity),
			store_processes: crate::priority::Queue::new(capacity),
		};
		let receivers = Receivers {
			database,
			lookups,
			sandboxes,
			specifiers,
		};

		(queue, receivers)
	}

	/// Update the graph, and give the stages the work that follows from the change. Every change to what the sync puts goes through here.
	pub fn update<T>(&self, f: impl FnOnce(&mut Graph) -> T) -> T {
		let mut graph = self.graph.lock().unwrap();
		let output = f(&mut graph);

		// Keep the graph locked, so that the stages get the work in the order of the changes.
		let Actions {
			available,
			lookups,
			nodes,
			promotions,
			specifiers,
		} = graph.take_remote_actions();
		for subject in lookups {
			self.lookups.try_send(subject).ok();
		}
		for node in nodes {
			let id = node.id.clone();
			match id.kind() {
				tg::id::Kind::Process => {
					let order = graph.remote_order(&node);
					self.processes.push(id, node, order).ok();
				},
				tg::id::Kind::Sandbox => {
					self.sandboxes.try_send(node).ok();
				},
				kind if kind.is_object() => {
					let order = graph.remote_order(&node);
					self.objects.push(id, node, order).ok();
				},
				_ => {
					self.database.try_send(node).ok();
				},
			}
		}
		for (id, order) in promotions {
			let queues = match id.kind() {
				tg::id::Kind::Process => [&self.processes, &self.store_processes],
				kind if kind.is_object() => [&self.objects, &self.store_objects],
				_ => continue,
			};
			for queue in queues {
				queue.promote(&id, order);
			}
		}
		for specifier in specifiers {
			self.specifiers.try_send(specifier).ok();
		}
		if graph.end_remote() {
			self.database.close();
			self.lookups.close();
			self.objects.close();
			self.processes.close();
			self.sandboxes.close();
			self.specifiers.close();
			self.store_objects.close();
			self.store_processes.close();
		}
		if available {
			self.available.notify_waiters();
		}

		output
	}

	/// Give a node to the store stage once the stage has space for it, or immediately if the node is urgent.
	async fn store(&self, node: Node) -> tg::Result<()> {
		let queue = match node.id.kind() {
			tg::id::Kind::Process => &self.store_processes,
			_ => &self.store_objects,
		};
		loop {
			let space = queue.space();
			{
				// Keep the graph locked, so that a promotion finds the node in the queue.
				let graph = self.graph.lock().unwrap();
				let order = graph.remote_order(&node);
				if order.0.is_high() || !queue.full() {
					return queue.push(node.id.clone(), node, order);
				}
			}
			space.await;
		}
	}

	/// Wait until the peer has one of the nodes.
	pub async fn wait_available(&self, ids: &[tg::Id]) {
		loop {
			// Register before checking the graph, so that an update cannot be missed.
			let notified = self.available.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			{
				let graph = self.graph.lock().unwrap();
				if ids.iter().any(|id| graph.node_remote_available(id)) {
					return;
				}
			}
			notified.await;
		}
	}
}

impl Component {
	#[tracing::instrument(err, level = "trace", name = "queue", ret, skip_all)]
	pub(super) async fn sync_put_queue(
		&self,
		session: &Session,
		arg: SyncPutQueueArg,
	) -> tg::Result<()> {
		let SyncPutQueueArg {
			database_sender,
			index_object_sender,
			index_process_sender,
			queue_database_receiver,
			queue_sandbox_receiver,
			sandbox_sender,
			state,
		} = arg;

		// Create the database future.
		let database_future = queue_database_receiver.map(Ok).try_for_each(|node| {
			let database_sender = database_sender.clone();
			let session = session.clone();
			async move {
				tangram_server_core::checkpoint!(
					session.server,
					"sync.put.queue.database",
					descendants = node.descendants,
					id = %node.id,
					selector = %node.selector.as_ref().unwrap(),
				)
				.await;
				database_sender
					.send(node)
					.await
					.map_err(|_| tg::error!("failed to send the node to the database task"))?;

				Ok(())
			}
		});

		// Create the objects future.
		let object_batch_size = session.server.config.sync.put.queue.object_batch_size;
		let object_batch_timeout = session.server.config.sync.put.queue.object_batch_timeout;
		let object_concurrency = session.server.config.sync.put.queue.object_concurrency;
		let objects_future = state
			.queue
			.objects
			.batches(object_batch_size, object_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(object_concurrency, |nodes| {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				let index_object_sender = index_object_sender.clone();
				let index_process_sender = index_process_sender.clone();
				async move {
					component
						.sync_put_queue_batch(
							&session,
							&state,
							nodes,
							&index_object_sender,
							&index_process_sender,
						)
						.await
				}
			});

		// Create the processes future.
		let process_batch_size = session.server.config.sync.put.queue.process_batch_size;
		let process_batch_timeout = session.server.config.sync.put.queue.process_batch_timeout;
		let process_concurrency = session.server.config.sync.put.queue.process_concurrency;
		let processes_future = state
			.queue
			.processes
			.batches(process_batch_size, process_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(process_concurrency, |nodes| {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				let index_object_sender = index_object_sender.clone();
				let index_process_sender = index_process_sender.clone();
				async move {
					component
						.sync_put_queue_batch(
							&session,
							&state,
							nodes,
							&index_object_sender,
							&index_process_sender,
						)
						.await
				}
			});

		// Create the sandboxes future.
		let sandboxes_future = queue_sandbox_receiver.map(Ok).try_for_each(|node| {
			let sandbox_sender = sandbox_sender.clone();
			async move {
				sandbox_sender
					.send(node)
					.await
					.map_err(|_| tg::error!("failed to send the sandbox to the sandbox task"))?;

				Ok(())
			}
		});

		// Join the futures.
		futures::try_join!(
			database_future,
			objects_future,
			processes_future,
			sandboxes_future
		)?;

		Ok(())
	}

	async fn sync_put_queue_batch(
		&self,
		session: &Session,
		state: &State,
		mut nodes: Vec<Node>,
		index_object_sender: &tokio::sync::mpsc::Sender<tg::object::Id>,
		index_process_sender: &tokio::sync::mpsc::Sender<tg::process::Id>,
	) -> tg::Result<()> {
		// Refresh what the destination has and skip the nodes that were already sent.
		for node in &mut nodes {
			if node.subject.is_some() {
				continue;
			}
			let graph = state.graph.lock().unwrap();
			node.available = graph.node_remote_available(&node.id);
			if node.available {
				node.descendants = false;
				node.send = false;
			} else if graph.node_remote_sent(&node.id) || graph.node_remote_missing(&node.id) {
				node.send = false;
			}
		}

		self.sync_put_authorize(session, state, &mut nodes).await?;

		// Route the nodes in the original order, including repeated IDs.
		for node in nodes {
			if node.subject.is_none() && state.graph.lock().unwrap().node_remote_available(&node.id)
			{
				if node.available {
					if let Ok(id) = tg::process::Id::try_from(node.id.clone()) {
						index_process_sender.send(id).await.ok();
					} else {
						let id = node.id.clone().try_into()?;
						index_object_sender.send(id).await.ok();
					}
				}
				state.finish_node(&node, []);
				continue;
			}
			if !node
				.permissions
				.contains(Graph::goal_permissions(&node.id, false))
			{
				tracing::trace!(
					id = %node.id,
					subject = ?node.subject.clone().unwrap_or_else(|| session.context.principal.to_subject()),
					permissions = ?node.permissions,
					"authorization denied"
				);
				state.finish_missing(session, &node).await;
				continue;
			}
			if !node.descendants && !node.send && !node.lookup {
				state.finish_node(&node, []);
				continue;
			}
			state
				.queue
				.store(node)
				.await
				.map_err(|_| tg::error!("failed to send the node to the store task"))?;
		}

		Ok(())
	}

	/// Set the permissions that each node's subject has on it.
	async fn sync_put_authorize(
		&self,
		session: &Session,
		state: &State,
		nodes: &mut [Node],
	) -> tg::Result<()> {
		// Collect the nodes whose permissions the graph does not know.
		let mut args = Vec::new();
		for (position, node) in nodes.iter_mut().enumerate() {
			let required = Graph::goal_permissions(&node.id, false);
			let graph = state.graph.lock().unwrap();
			if let Some(subject) = &node.subject {
				node.permissions = required.empty_like();
				let Some(subtree) = graph.scope_permissions(&node.id, subject) else {
					continue;
				};
				let goal = graph.remote_process_goal(&node.id, subject);
				let requested = Graph::permissions_for_goal(&node.id, &goal);
				if subtree {
					node.permissions = requested;
					continue;
				}
				let ancestors = graph.scope_ancestors(&node.id, subject).to_vec();
				let resource = tg::node::Arg::new(node.id.clone(), ancestors);
				args.push((position, subject.clone(), resource, requested));
				continue;
			}
			let requested = if node.descendants || node.lookup {
				let goal = graph.remote_process_goal(&node.id, &state.subject);
				Graph::permissions_for_goal(&node.id, &goal)
			} else {
				required
			};
			node.permissions = graph.local_permissions(&node.id);
			if !node.permissions.contains(requested) {
				let subject = session.context.principal.to_subject();
				args.push((
					position,
					subject,
					graph.resource(node.id.clone()),
					requested,
				));
			}
		}

		// Authorize only the nodes that the destination still needs.
		loop {
			args.retain(|(position, _, resource, _)| {
				nodes[*position].subject.is_some()
					|| !state
						.graph
						.lock()
						.unwrap()
						.node_remote_available(&resource.node)
			});
			if args.is_empty() {
				return Ok(());
			}
			let verify_args = args
				.iter()
				.map(|(_, subject, resource, requested)| {
					let arg = tangram_server_core::verify::Arg::new(resource.clone())
						.required(Graph::goal_permissions(&resource.node, false))
						.optional(*requested)
						.current_sync(Some(&state.current_sync));
					(subject.clone(), arg)
				})
				.collect::<Vec<_>>();
			let verification = session
				.server
				.verify_batch(session.context.origin, verify_args);
			tokio::pin!(verification);

			// Tell the peer which nodes are pending, and stop if it gets one of them another way.
			let pending = args
				.iter()
				.filter(|(position, ..)| {
					let node = &nodes[*position];
					node.subject.is_none() && !node.lookup
				})
				.map(|(_, _, resource, _)| resource.node.clone())
				.collect::<Vec<_>>();
			let outputs = if pending.is_empty() {
				verification.await
			} else if let Some(outputs) =
				futures::future::poll_immediate(verification.as_mut()).await
			{
				outputs
			} else {
				for id in &pending {
					state.send_pending(id).await?;
				}
				tokio::select! {
					biased;
					() = state.queue.wait_available(&pending) => continue,
					outputs = &mut verification => outputs,
				}
			}
			.map_err(|error| tg::error!(!error, "failed to authorize the nodes"))?;

			for ((position, _, resource, _), output) in std::iter::zip(&args, outputs) {
				let node = &mut nodes[*position];
				if node.subject.is_some() {
					node.permissions = output.permissions;
					continue;
				}
				state.queue.update(|graph| {
					if !graph.node_remote_available(&resource.node) {
						graph.update_local_permissions(&resource.node, output.permissions);
					}
				});
			}

			// The permissions on one node can give permissions on another.
			for node in nodes.iter_mut().filter(|node| node.subject.is_none()) {
				node.permissions = state.graph.lock().unwrap().local_permissions(&node.id);
			}

			return Ok(());
		}
	}
}
