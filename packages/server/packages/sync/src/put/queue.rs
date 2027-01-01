use {
	crate::{
		Component,
		{
			graph::{Graph, ObjectKind, UpdateNodeRemoteArg},
			put::State,
		},
	},
	futures::{StreamExt as _, TryStreamExt as _},
	std::sync::{
		Arc, Mutex,
		atomic::{AtomicUsize, Ordering},
	},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

pub(super) struct Queue {
	database: async_channel::Sender<Node>,
	graph: Arc<Mutex<Graph>>,
	object: crate::priority::Queue<Node>,
	pending_nodes: AtomicUsize,
	process: crate::priority::Queue<Node>,
	sandbox: async_channel::Sender<Node>,
	pub store_object: crate::priority::Queue<Node>,
	pub store_process: crate::priority::Queue<Node>,
}

/// A node of any kind to put.
pub(super) struct Node {
	/// Whether the peer already has everything that it needs from the node.
	pub available: bool,

	/// The peer has the node, so this side only finds its children. The sender is dropped once they are found.
	pub completion: Option<tokio::sync::oneshot::Sender<()>>,

	pub descendants: bool,
	pub eager: bool,
	pub id: tg::Id,
	pub kind: Option<ObjectKind>,
	pub parent: Option<tg::Id>,
	pub permissions: tg::authorization::permission::Set,
	pub push_kind: Option<tg::sync::PushKind>,
	pub selector: Option<tg::Selector<tg::Id>>,
	pub send: bool,

	/// The subject to put the node for, or none for the caller. The peer asks for each node of another subject individually.
	pub subject: Option<tg::authorization::Subject>,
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

impl Node {
	pub fn new(id: tg::Id, eager: bool) -> Self {
		let permissions = Queue::node_permissions(&id);
		Self {
			available: false,
			completion: None,
			descendants: true,
			eager,
			id,
			kind: None,
			parent: None,
			permissions,
			push_kind: None,
			selector: None,
			send: true,
			subject: None,
		}
	}
}

impl Queue {
	pub fn new(
		capacity: usize,
		database: async_channel::Sender<Node>,
		graph: Arc<Mutex<Graph>>,
		sandbox: async_channel::Sender<Node>,
	) -> Self {
		Self {
			database,
			graph,
			object: crate::priority::Queue::new(usize::MAX),
			pending_nodes: AtomicUsize::new(0),
			process: crate::priority::Queue::new(usize::MAX),
			sandbox,
			store_object: crate::priority::Queue::new(capacity),
			store_process: crate::priority::Queue::new(capacity),
		}
	}

	pub fn promote(&self, id: &tg::Id, order: crate::Order) {
		match id.kind() {
			tg::id::Kind::Process => {
				self.process.promote(id, order);
				self.store_process.promote(id, order);
			},
			kind if kind.is_object() => {
				self.object.promote(id, order);
				self.store_object.promote(id, order);
			},
			_ => {},
		}
	}

	pub fn forget(&self, id: &tg::Id) {
		self.object.forget(id);
		self.process.forget(id);
		self.store_object.forget(id);
		self.store_process.forget(id);
	}

	pub fn resolve(&self, specifier: &tg::Specifier, id: Option<tg::Id>) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		let request = graph
			.resolve_remote_selector(specifier, id.as_ref())
			.ok_or_else(|| tg::error!(%specifier, "missing the selector request"))?;
		let Some(id) = id else {
			return Ok(());
		};
		let subject = graph.principal().clone();
		graph.require_remote_process(&id, &subject, &request.process);
		let node = Node {
			descendants: request.descendants,
			selector: Some(tg::Selector::Specifier(specifier.clone())),
			..Node::new(id, request.eager)
		};
		self.enqueue_root_with_graph(&mut graph, node)
	}

	/// Enqueue a root, or a node that the peer asked for.
	pub fn enqueue_root(&self, node: Node) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		self.enqueue_root_with_graph(&mut graph, node)
	}

	pub fn enqueue_root_with_graph(&self, graph: &mut Graph, node: Node) -> tg::Result<()> {
		if node.subject.is_none() {
			graph.insert_remote_root(node.id.clone());

			// A lazy peer asks again only if another subject needs the node.
			if !node.eager {
				graph.reset_node_remote(&node.id);
			}
		}
		self.enqueue_with_graph(graph, node)
	}

	pub fn enqueue(&self, node: Node) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		self.enqueue_with_graph(&mut graph, node)
	}

	pub fn enqueue_with_graph(&self, graph: &mut Graph, mut node: Node) -> tg::Result<()> {
		if node.subject.is_some() {
			node.descendants = false;
		} else if node.completion.is_none() {
			// Skip what this side already sent, and what the peer already has.
			let selector = node
				.selector
				.take()
				.unwrap_or_else(|| tg::Selector::Id(node.id.clone()));
			let arg = UpdateNodeRemoteArg {
				descendants: node.descendants,
				eager: node.eager,
				kind: node.kind,
				parent: node.parent.take(),
				selector: Some(selector.clone()),
			};
			let action = graph.update_node_remote(&node.id, arg);
			node.available = graph.node_remote_available(&node.id);
			node.descendants = action.descendants;
			node.selector = Some(selector);
			node.send = action.send;
			if !node.available && !node.descendants && !node.send {
				return Ok(());
			}
		}
		self.push(node)
	}

	fn push(&self, node: Node) -> tg::Result<()> {
		self.pending_nodes.fetch_add(1, Ordering::Relaxed);
		let id = node.id.clone();
		let order = (tg::sync::Priority::Normal, node.push_kind);
		let pushed = match id.kind() {
			tg::id::Kind::Group
			| tg::id::Kind::Organization
			| tg::id::Kind::Secret
			| tg::id::Kind::Tag
			| tg::id::Kind::User => self.database.force_send(node).is_ok(),
			tg::id::Kind::Process => self.process.push(id.clone(), node, order).is_ok(),
			tg::id::Kind::Sandbox => self.sandbox.force_send(node).is_ok(),
			kind if kind.is_object() => self.object.push(id.clone(), node, order).is_ok(),
			_ => false,
		};
		if !pushed {
			self.decrement_pending_nodes();
			return Err(tg::error!(%id, "failed to enqueue the node"));
		}

		Ok(())
	}

	/// Get the permissions that a node needs to be sent.
	fn node_permissions(id: &tg::Id) -> tg::authorization::permission::Set {
		use tg::authorization::permission::{Set, object, process};
		match id.kind() {
			tg::id::Kind::Process => Set::Process(process::Set::NODE),
			_ => Set::Object(object::Set::NODE),
		}
	}

	pub fn finish_node(&self) {
		let graph = self.graph.lock().unwrap();
		self.decrement_pending_nodes();
		self.close_if_end_with_graph(&graph);
	}

	fn decrement_pending_nodes(&self) {
		let pending_nodes = self.pending_nodes.fetch_sub(1, Ordering::Relaxed);
		assert!(pending_nodes > 0, "the pending node count must be positive");
	}

	pub fn close_if_end(&self) -> bool {
		let graph = self.graph.lock().unwrap();
		self.close_if_end_with_graph(&graph)
	}

	fn close_if_end_with_graph(&self, graph: &Graph) -> bool {
		let end = graph.end_remote() && self.pending_nodes.load(Ordering::Relaxed) == 0;
		if end {
			self.database.close();
			self.object.close();
			self.process.close();
			self.sandbox.close();
			self.store_object.close();
			self.store_process.close();
		}

		end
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
			.object
			.batches(object_batch_size, object_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(object_concurrency, |nodes| {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				let index_object_sender = index_object_sender.clone();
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
			.process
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
						let id = node.id.try_into()?;
						index_object_sender.send(id).await.ok();
					}
				}
				state.queue.finish_node();
				continue;
			}
			if !node.permissions.contains(Queue::node_permissions(&node.id)) {
				tracing::trace!(
					id = %node.id,
					subject = ?node.subject.clone().unwrap_or_else(|| session.context.principal.to_subject()),
					permissions = ?node.permissions,
					"authorization denied"
				);
				state.finish_missing(session, node).await;
				continue;
			}
			if !node.descendants && !node.send && node.completion.is_none() {
				state.queue.finish_node();
				continue;
			}
			let queue = match node.id.kind() {
				tg::id::Kind::Process => &state.queue.store_process,
				_ => &state.queue.store_object,
			};
			let order = (tg::sync::Priority::Normal, node.push_kind);
			queue
				.send(node.id.clone(), node, order)
				.await
				.map_err(|_| tg::error!("failed to send the node to the store task"))?;
		}

		state.queue.close_if_end();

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
			let required = Queue::node_permissions(&node.id);
			let graph = state.graph.lock().unwrap();
			if let Some(subject) = &node.subject {
				node.permissions = required.empty_like();
				let Some(subtree) = graph.scope_permissions(&node.id, subject) else {
					continue;
				};
				let goal = graph.remote_process_goal(&node.id, subject);
				let requested = Self::sync_put_goal_permissions(&node.id, &goal);
				if subtree {
					node.permissions = requested;
					continue;
				}
				let ancestors = graph.scope_ancestors(&node.id, subject).to_vec();
				let resource = tg::node::Arg::new(node.id.clone(), ancestors);
				args.push((position, subject.clone(), resource, requested));
				continue;
			}
			let requested = if node.descendants || node.completion.is_some() {
				let goal = graph.remote_process_goal(&node.id, &state.subject);
				Self::sync_put_goal_permissions(&node.id, &goal)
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
						.required(Queue::node_permissions(&resource.node))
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
					node.subject.is_none() && node.completion.is_none()
				})
				.map(|(_, _, resource, _)| &resource.node)
				.collect::<Vec<_>>();
			let outputs = if pending.is_empty() {
				verification.await
			} else if let Some(outputs) =
				futures::future::poll_immediate(verification.as_mut()).await
			{
				outputs
			} else {
				for &id in &pending {
					self.sync_put_pending(state, id.clone()).await?;
				}
				let available = state
					.wait_remote(|graph| pending.iter().any(|id| graph.node_remote_available(id)));
				tokio::select! {
					biased;
					() = available => continue,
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
				let mut graph = state.graph.lock().unwrap();
				if graph.node_remote_available(&resource.node) {
					continue;
				}
				graph.update_local_permissions(&resource.node, output.permissions);
			}

			// The permissions on one node can give permissions on another.
			for node in nodes.iter_mut().filter(|node| node.subject.is_none()) {
				node.permissions = state.graph.lock().unwrap().local_permissions(&node.id);
			}

			return Ok(());
		}
	}

	/// Get the permissions that cover a node and its descendants within the goal.
	pub(super) fn sync_put_goal_permissions(
		id: &tg::Id,
		goal: &tg::process::Availability,
	) -> tg::authorization::permission::Set {
		if id.kind() == tg::id::Kind::Process {
			return Graph::process_goal_permissions(goal);
		}
		Graph::goal_permissions(id, true)
	}
}
