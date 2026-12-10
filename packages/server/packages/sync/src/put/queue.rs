use {
	crate::{
		Component,
		{
			graph::{Graph, ObjectKind},
			put::State,
			queue as raw,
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
	database: async_channel::Sender<DatabaseNode>,
	graph: Arc<Mutex<Graph>>,
	object: super::priority::Sender<ObjectNode>,
	pending_nodes: AtomicUsize,
	process: super::priority::Sender<ProcessNode>,
	sandbox: async_channel::Sender<SandboxNode>,
}

pub(super) struct DatabaseNode {
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::Id,
	pub selector: tg::Selector<tg::Id>,
	pub send: bool,
	pub tokens: tg::authorization::tokens::Entry,
}

pub(super) struct ObjectNode {
	pub available: bool,
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::object::Id,
	pub kind: Option<ObjectKind>,
	pub priority: tg::sync::Priority,
	pub send: bool,
}

pub(super) struct ProcessNode {
	pub available: bool,
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::process::Id,
	pub priority: tg::sync::Priority,
	pub send: bool,
}

pub(super) struct SandboxNode {
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::sandbox::Id,
	pub send: bool,
	pub tokens: tg::authorization::tokens::Entry,
}

pub(super) struct SyncPutQueueArg {
	pub database_sender: tokio::sync::mpsc::Sender<super::database::Node>,
	pub index_object_sender: tokio::sync::mpsc::Sender<super::index::ObjectNode>,
	pub index_process_sender: tokio::sync::mpsc::Sender<super::index::ProcessNode>,
	pub queue_database_receiver: async_channel::Receiver<DatabaseNode>,
	pub queue_object_receiver: super::priority::Receiver<ObjectNode>,
	pub queue_process_receiver: super::priority::Receiver<ProcessNode>,
	pub queue_sandbox_receiver: async_channel::Receiver<SandboxNode>,
	pub sandbox_sender: tokio::sync::mpsc::Sender<super::sandbox::Node>,
	pub state: Arc<State>,
	pub store_object_sender: super::priority::Sender<super::store::ObjectNode>,
	pub store_process_sender: super::priority::Sender<super::store::ProcessNode>,
}

impl Queue {
	pub fn new(
		database: async_channel::Sender<DatabaseNode>,
		graph: Arc<Mutex<Graph>>,
		object: super::priority::Sender<ObjectNode>,
		process: super::priority::Sender<ProcessNode>,
		sandbox: async_channel::Sender<SandboxNode>,
	) -> Self {
		Self {
			database,
			graph,
			object,
			pending_nodes: AtomicUsize::new(0),
			process,
			sandbox,
		}
	}

	pub fn enqueue(
		&self,
		eager: bool,
		id: tg::Id,
		tokens: tg::authorization::tokens::Entry,
	) -> tg::Result<()> {
		self.enqueue_with_descendants(true, eager, id, tokens)
	}

	pub fn enqueue_root_with_descendants_and_priority(
		&self,
		descendants: bool,
		eager: bool,
		id: tg::Id,
		priority: tg::sync::Priority,
		tokens: tg::authorization::tokens::Entry,
	) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		graph.insert_remote_root(id.clone());
		self.enqueue_with_descendants_with_graph(
			&mut graph,
			descendants,
			eager,
			id,
			priority,
			tokens,
		)
	}

	pub fn enqueue_with_descendants(
		&self,
		descendants: bool,
		eager: bool,
		id: tg::Id,
		tokens: tg::authorization::tokens::Entry,
	) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		self.enqueue_with_descendants_with_graph(
			&mut graph,
			descendants,
			eager,
			id,
			tg::sync::Priority::Normal,
			tokens,
		)
	}

	pub fn enqueue_object_with_priority(
		&self,
		node: raw::ObjectNode,
		priority: tg::sync::Priority,
	) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		self.enqueue_object_with_graph(&mut graph, node, priority)
	}

	pub fn enqueue_process_with_priority(
		&self,
		node: raw::ProcessNode,
		priority: tg::sync::Priority,
	) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		self.enqueue_process_with_graph(&mut graph, node, priority)
	}

	pub fn resolve(&self, specifier: &tg::Specifier, id: Option<tg::Id>) -> tg::Result<()> {
		let mut graph = self.graph.lock().unwrap();
		let request = graph
			.resolve_remote_selector(specifier)
			.ok_or_else(|| tg::error!(%specifier, "missing the selector request"))?;
		let Some(id) = id else {
			return Ok(());
		};
		graph.resolve_location_tokens(specifier, &id);
		graph.insert_remote_root(id.clone());
		let selector = tg::Selector::Specifier(specifier.clone());
		let node = raw::DatabaseNode {
			descendants: request.descendants,
			eager: request.eager,
			id,
			local_tokens: request.tokens,
			remote_tokens: tg::authorization::tokens::Entry::default(),
			selector,
		};
		self.enqueue_database_with_graph(&mut graph, node)
	}

	pub fn close_if_end(&self) -> bool {
		let graph = self.graph.lock().unwrap();
		self.close_if_end_with_graph(&graph)
	}

	pub fn finish_node(&self) {
		let graph = self.graph.lock().unwrap();
		self.decrement_pending_nodes();
		self.close_if_end_with_graph(&graph);
	}

	fn close_if_end_with_graph(&self, graph: &Graph) -> bool {
		let end = graph.end_remote() && self.pending_nodes.load(Ordering::Relaxed) == 0;
		if end {
			self.database.close();
			self.object.close();
			self.process.close();
			self.sandbox.close();
		}

		end
	}

	fn decrement_pending_nodes(&self) {
		let pending_nodes = self.pending_nodes.fetch_sub(1, Ordering::Relaxed);
		assert!(pending_nodes > 0, "the pending node count must be positive");
	}

	fn enqueue_with_descendants_with_graph(
		&self,
		graph: &mut Graph,
		descendants: bool,
		eager: bool,
		id: tg::Id,
		priority: tg::sync::Priority,
		tokens: tg::authorization::tokens::Entry,
	) -> tg::Result<()> {
		match id.kind() {
			tg::id::Kind::Group
			| tg::id::Kind::Organization
			| tg::id::Kind::Secret
			| tg::id::Kind::Tag
			| tg::id::Kind::User => {
				let selector = tg::Selector::Id(id.clone());
				let node = raw::DatabaseNode {
					descendants,
					eager,
					id,
					local_tokens: tokens,
					remote_tokens: tg::authorization::tokens::Entry::default(),
					selector,
				};
				self.enqueue_database_with_graph(graph, node)?;
			},
			tg::id::Kind::Process => {
				let node = raw::ProcessNode {
					availability: None,
					descendants,
					eager,
					id: id.try_into()?,
					local_tokens: tokens,
					parent: None,
					principal: None,
					priority: tg::sync::Priority::Normal,
					remote_tokens: tg::authorization::tokens::Entry::default(),
				};
				self.enqueue_process_with_graph(graph, node, priority)?;
			},
			tg::id::Kind::Sandbox => {
				let node = raw::SandboxNode {
					descendants,
					eager,
					id: id.try_into()?,
					local_tokens: tokens,
					remote_tokens: tg::authorization::tokens::Entry::default(),
				};
				self.enqueue_sandbox_with_graph(graph, node)?;
			},
			_ => {
				let id = tg::object::Id::try_from(id)
					.map_err(|_| tg::error!("invalid sync node kind"))?;
				let node = raw::ObjectNode {
					descendants,
					eager,
					id,
					kind: None,
					local_tokens: tokens,
					parent: None,
					principal: None,
					priority,
					remote_tokens: tg::authorization::tokens::Entry::default(),
				};
				self.enqueue_object_with_graph(graph, node, priority)?;
			},
		}

		Ok(())
	}

	fn enqueue_database_with_graph(
		&self,
		graph: &mut Graph,
		node: raw::DatabaseNode,
	) -> tg::Result<()> {
		let action = graph.update_database_node_remote(
			node.descendants,
			&node.id,
			node.selector.clone(),
			&node.local_tokens,
		);
		if !action.descendants && !action.send {
			return Ok(());
		}
		let tokens = graph.get_node_local_tokens(&node.id);
		let node = DatabaseNode {
			descendants: action.descendants,
			eager: node.eager,
			id: node.id,
			selector: node.selector,
			send: action.send,
			tokens,
		};
		self.pending_nodes.fetch_add(1, Ordering::Relaxed);
		if self.database.force_send(node).is_err() {
			self.decrement_pending_nodes();
			return Err(tg::error!("failed to enqueue the database node"));
		}

		Ok(())
	}

	fn enqueue_object_with_graph(
		&self,
		graph: &mut Graph,
		node: raw::ObjectNode,
		priority: tg::sync::Priority,
	) -> tg::Result<()> {
		graph.update_object_tokens(&node.id, &node.local_tokens, &node.remote_tokens);
		let parent = node.parent.clone();
		let (action, _) = graph.update_object_remote_with_priority(
			node.descendants,
			node.eager,
			&node.id,
			parent,
			node.kind,
			None,
			priority,
		);
		let available = graph.object_remote_available(&node.id);
		let skip = !action.descendants && !action.send && node.parent.is_none() && !available;
		if skip {
			return Ok(());
		}
		let node = ObjectNode {
			available,
			descendants: action.descendants,
			eager: node.eager,
			id: node.id,
			kind: node.kind,
			priority,
			send: action.send,
		};
		self.pending_nodes.fetch_add(1, Ordering::Relaxed);
		if self.object.force_send(priority, node).is_err() {
			self.decrement_pending_nodes();
			return Err(tg::error!("failed to enqueue the object"));
		}

		Ok(())
	}

	fn enqueue_process_with_graph(
		&self,
		graph: &mut Graph,
		node: raw::ProcessNode,
		priority: tg::sync::Priority,
	) -> tg::Result<()> {
		graph.update_process_tokens(&node.id, &node.local_tokens, &node.remote_tokens);
		let parent = node.parent.clone().map(Into::into);
		let (action, _) = graph.update_process_remote_with_priority(
			node.descendants,
			node.eager,
			&node.id,
			parent,
			None,
			priority,
		);
		let available = graph.process_remote_available(&node.id);
		let skip = !action.descendants && !action.send && node.parent.is_none() && !available;
		if skip {
			return Ok(());
		}
		let node = ProcessNode {
			available,
			descendants: action.descendants,
			eager: node.eager,
			id: node.id,
			priority,
			send: action.send,
		};
		self.pending_nodes.fetch_add(1, Ordering::Relaxed);
		if self.process.force_send(priority, node).is_err() {
			self.decrement_pending_nodes();
			return Err(tg::error!("failed to enqueue the process"));
		}

		Ok(())
	}

	fn enqueue_sandbox_with_graph(
		&self,
		graph: &mut Graph,
		node: raw::SandboxNode,
	) -> tg::Result<()> {
		let id = node.id.clone().into();
		let action = graph.update_node_remote(node.descendants, &id, &node.local_tokens);
		if !action.descendants && !action.send {
			return Ok(());
		}
		let tokens = graph.get_node_local_tokens(&id);
		let node = SandboxNode {
			descendants: action.descendants,
			eager: node.eager,
			id: node.id,
			send: action.send,
			tokens,
		};
		self.pending_nodes.fetch_add(1, Ordering::Relaxed);
		if self.sandbox.force_send(node).is_err() {
			self.decrement_pending_nodes();
			return Err(tg::error!("failed to enqueue the sandbox"));
		}

		Ok(())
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
			queue_object_receiver,
			queue_process_receiver,
			queue_sandbox_receiver,
			sandbox_sender,
			state,
			store_object_sender,
			store_process_sender,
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
					selector = %node.selector,
				)
				.await;
				let node = super::database::Node {
					descendants: node.descendants,
					eager: node.eager,
					id: node.id,
					send: node.send,
					tokens: node.tokens,
				};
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
		let objects_future = queue_object_receiver
			.into_batch_stream(object_batch_size, object_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(object_concurrency, |nodes| {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				let index_object_sender = index_object_sender.clone();
				let store_object_sender = store_object_sender.clone();
				async move {
					component
						.sync_put_queue_object_batch(
							&session,
							&state,
							nodes,
							index_object_sender,
							store_object_sender,
						)
						.await
				}
			});

		// Create the processes future.
		let process_batch_size = session.server.config.sync.put.queue.process_batch_size;
		let process_batch_timeout = session.server.config.sync.put.queue.process_batch_timeout;
		let process_concurrency = session.server.config.sync.put.queue.process_concurrency;
		let processes_future = queue_process_receiver
			.into_batch_stream(process_batch_size, process_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(process_concurrency, |nodes| {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				let index_process_sender = index_process_sender.clone();
				let store_process_sender = store_process_sender.clone();
				async move {
					component
						.sync_put_queue_process_batch(
							&session,
							&state,
							nodes,
							index_process_sender,
							store_process_sender,
						)
						.await
				}
			});

		// Create the sandboxes future.
		let sandboxes_future = queue_sandbox_receiver.map(Ok).try_for_each(|node| {
			let sandbox_sender = sandbox_sender.clone();
			async move {
				let node = super::sandbox::Node {
					descendants: node.descendants,
					eager: node.eager,
					id: node.id,
					send: node.send,
					tokens: node.tokens,
				};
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

	async fn sync_put_queue_object_batch(
		&self,
		session: &Session,
		state: &State,
		mut nodes: Vec<ObjectNode>,
		index_object_sender: tokio::sync::mpsc::Sender<super::index::ObjectNode>,
		store_object_sender: super::priority::Sender<super::store::ObjectNode>,
	) -> tg::Result<()> {
		// Refresh the destination's availability and skip already-sent duplicates.
		for node in &mut nodes {
			let graph = state.graph.lock().unwrap();
			node.available = graph.object_remote_available(&node.id);
			if node.available {
				node.descendants = false;
				node.send = false;
			} else if node.send
				&& (graph.object_remote_sent(&node.id) || graph.object_remote_missing(&node.id))
			{
				node.send = false;
			}
		}

		// Collect the objects requiring authorization.
		let required = Self::sync_put_object_permissions();
		let mut authorization_args = Vec::new();
		for node in &nodes {
			let requested = if node.descendants {
				required
			} else {
				Self::sync_put_object_node_permissions()
			};
			let graph = state.graph.lock().unwrap();
			let authorization = graph.get_object_local_authorization(&node.id, requested);
			if authorization.permissions.contains(requested) {
				continue;
			}

			let id = node.id.clone();
			drop(graph);
			let tokens = tg::authorization::Tokens::with_local_entry(authorization.tokens);
			let resource = tg::Referent::with_node_and_tokens(id.clone(), tokens);
			authorization_args.push((resource, requested));
		}

		// Authorize only the nodes the destination still needs.
		loop {
			authorization_args.retain(|(resource, _)| {
				!state
					.graph
					.lock()
					.unwrap()
					.object_remote_available(&resource.node)
			});
			if authorization_args.is_empty() {
				break;
			}
			let authorization = session.authorize_batch_with_required(
				authorization_args.clone(),
				Self::sync_put_object_node_permissions(),
				state
					.arg
					.sync
					.as_ref()
					.and_then(tg::sync::Join::sync)
					.map(|sync| &sync.node),
			);
			tokio::pin!(authorization);
			let outputs = if let Some(outputs) =
				futures::future::poll_immediate(authorization.as_mut()).await
			{
				outputs
			} else {
				for (resource, _) in &authorization_args {
					self.sync_put_pending(state, resource.node.clone().into())
						.await?;
				}
				let available = state.wait_remote(|graph| {
					authorization_args
						.iter()
						.any(|(resource, _)| graph.object_remote_available(&resource.node))
				});
				tokio::select! {
					biased;
					() = available => continue,
					outputs = &mut authorization => outputs,
				}
			}
			.map_err(|error| tg::error!(!error, "failed to authorize the objects"))?;
			for ((resource, _), output) in std::iter::zip(&authorization_args, outputs) {
				let mut graph = state.graph.lock().unwrap();
				if graph.object_remote_available(&resource.node) {
					continue;
				}
				graph.update_object_local_permissions(&resource.node, output.permissions);
			}
			break;
		}

		// Route the objects.
		for node in nodes {
			if state
				.graph
				.lock()
				.unwrap()
				.object_remote_available(&node.id)
			{
				if node.available {
					let node = super::index::ObjectNode { id: node.id };
					index_object_sender
						.send(node)
						.await
						.map_err(|_| tg::error!("failed to send the object to the index task"))?;
				}
				state.queue.finish_node();
				continue;
			}
			let requested = Self::sync_put_object_node_permissions();
			let authorization = state
				.graph
				.lock()
				.unwrap()
				.get_object_local_authorization(&node.id, requested);
			if !authorization.permissions.contains(requested) {
				tracing::trace!(
					id = %node.id,
					principal = ?session.context.principal,
					permissions = ?authorization.permissions,
					"authorization denied"
				);
				if node.send && !state.graph.lock().unwrap().object_remote_missing(&node.id) {
					state
						.graph
						.lock()
						.unwrap()
						.update_object_remote_missing(&node.id);
					state.remote_notify.notify_waiters();
					let message = tg::sync::PutMessage::Missing(tg::sync::PutMissingMessage {
						principal: None,
						selector: tg::Selector::Id(node.id.clone().into()),
						tokens: Vec::new(),
					});
					state.sender.send(Ok(message)).await.ok();
				}
				if node.descendants {
					state
						.graph
						.lock()
						.unwrap()
						.finish_object_remote_descendants(&node.id, node.eager);
				}
				state.queue.finish_node();
				continue;
			}
			if !node.descendants && !node.send {
				state.queue.finish_node();
			} else {
				let priority = node.priority;
				let node = super::store::ObjectNode {
					descendants: node.descendants,
					eager: node.eager,
					id: node.id,
					kind: node.kind,
					permissions: authorization.permissions,
					send: node.send,
					tokens: authorization.tokens,
				};
				store_object_sender
					.send(priority, node)
					.await
					.map_err(|_| tg::error!("failed to send the object to the store task"))?;
			}
		}

		state.queue.close_if_end();

		Ok(())
	}

	async fn sync_put_queue_process_batch(
		&self,
		session: &Session,
		state: &State,
		mut nodes: Vec<ProcessNode>,
		index_process_sender: tokio::sync::mpsc::Sender<super::index::ProcessNode>,
		store_process_sender: super::priority::Sender<super::store::ProcessNode>,
	) -> tg::Result<()> {
		// Refresh the destination's availability and skip already-sent duplicates.
		for node in &mut nodes {
			let graph = state.graph.lock().unwrap();
			node.available = graph.process_remote_available(&node.id);
			if node.available {
				node.descendants = false;
				node.send = false;
			} else if node.send
				&& (graph.process_remote_sent(&node.id) || graph.process_remote_missing(&node.id))
			{
				node.send = false;
			}
		}

		// Collect the processes requiring authorization.
		let required = Self::sync_put_process_permissions(&state.arg);
		let mut authorization_args = Vec::new();
		for node in &nodes {
			let requested = if node.descendants {
				required
			} else {
				Self::sync_put_process_node_permissions()
			};
			let graph = state.graph.lock().unwrap();
			let authorization = graph.get_process_local_authorization(&node.id, requested);
			if authorization.permissions.contains(requested) {
				continue;
			}

			let id = node.id.clone();
			drop(graph);
			let tokens = tg::authorization::Tokens::with_local_entry(authorization.tokens);
			let resource = tg::Referent::with_node_and_tokens(id.clone(), tokens);
			authorization_args.push((resource, requested));
		}

		// Authorize only the nodes the destination still needs.
		loop {
			authorization_args.retain(|(resource, _)| {
				!state
					.graph
					.lock()
					.unwrap()
					.process_remote_available(&resource.node)
			});
			if authorization_args.is_empty() {
				break;
			}
			let authorization = session.authorize_batch_with_required(
				authorization_args.clone(),
				Self::sync_put_process_node_permissions(),
				state
					.arg
					.sync
					.as_ref()
					.and_then(tg::sync::Join::sync)
					.map(|sync| &sync.node),
			);
			tokio::pin!(authorization);
			let outputs = if let Some(outputs) =
				futures::future::poll_immediate(authorization.as_mut()).await
			{
				outputs
			} else {
				for (resource, _) in &authorization_args {
					self.sync_put_pending(state, resource.node.clone().into())
						.await?;
				}
				let available = state.wait_remote(|graph| {
					authorization_args
						.iter()
						.any(|(resource, _)| graph.process_remote_available(&resource.node))
				});
				tokio::select! {
					biased;
					() = available => continue,
					outputs = &mut authorization => outputs,
				}
			}
			.map_err(|error| tg::error!(!error, "failed to authorize the processes"))?;
			for ((resource, _), output) in std::iter::zip(&authorization_args, outputs) {
				let mut graph = state.graph.lock().unwrap();
				if graph.process_remote_available(&resource.node) {
					continue;
				}
				graph.update_process_local_permissions(&resource.node, output.permissions);
			}
			break;
		}

		// Route the processes.
		for node in nodes {
			if state
				.graph
				.lock()
				.unwrap()
				.process_remote_available(&node.id)
			{
				if node.available {
					let node = super::index::ProcessNode { id: node.id };
					index_process_sender
						.send(node)
						.await
						.map_err(|_| tg::error!("failed to send the process to the index task"))?;
				}
				state.queue.finish_node();
				continue;
			}
			let requested = Self::sync_put_process_node_permissions();
			let authorization = state
				.graph
				.lock()
				.unwrap()
				.get_process_local_authorization(&node.id, requested);
			if !authorization.permissions.contains(requested) {
				tracing::trace!(
					id = %node.id,
					principal = ?session.context.principal,
					permissions = ?authorization.permissions,
					"authorization denied"
				);
				if node.send && !state.graph.lock().unwrap().process_remote_missing(&node.id) {
					state
						.graph
						.lock()
						.unwrap()
						.update_process_remote_missing(&node.id);
					state.remote_notify.notify_waiters();
					let message = tg::sync::PutMessage::Missing(tg::sync::PutMissingMessage {
						principal: None,
						selector: tg::Selector::Id(node.id.clone().into()),
						tokens: Vec::new(),
					});
					state.sender.send(Ok(message)).await.ok();
				}
				if node.descendants {
					state
						.graph
						.lock()
						.unwrap()
						.finish_process_remote_descendants(&node.id, node.eager);
				}
				state.queue.finish_node();
				continue;
			}
			if !node.descendants && !node.send {
				state.queue.finish_node();
			} else {
				let priority = node.priority;
				let node = super::store::ProcessNode {
					descendants: node.descendants,
					eager: node.eager,
					id: node.id,
					permissions: authorization.permissions,
					send: node.send,
					tokens: authorization.tokens,
				};
				store_process_sender
					.send(priority, node)
					.await
					.map_err(|_| tg::error!("failed to send the process to the store task"))?;
			}
		}

		state.queue.close_if_end();

		Ok(())
	}

	fn sync_put_object_node_permissions() -> tg::authorization::permission::Set {
		tg::authorization::permission::Set::from_permission(tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		))
	}

	fn sync_put_object_permissions() -> tg::authorization::permission::Set {
		let mut permissions = Self::sync_put_object_node_permissions();
		permissions.insert(tg::authorization::permission::Set::from_permission(
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			),
		));
		permissions
	}

	fn sync_put_process_node_permissions() -> tg::authorization::permission::Set {
		tg::authorization::permission::Set::from_permission(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		))
	}

	fn sync_put_process_permissions(arg: &tg::sync::Arg) -> tg::authorization::permission::Set {
		let mut permissions = Self::sync_put_process_node_permissions();
		let mut insert = |permission| {
			permissions.insert(tg::authorization::permission::Set::from_permission(
				tg::authorization::Permission::Process(permission),
			));
		};
		if arg.process_children {
			insert(tg::authorization::permission::process::Permission::Subtree);
		}
		for (enabled, node, subtree) in [
			(
				arg.process_command_objects,
				tg::authorization::permission::process::Permission::NodeCommandObjects,
				tg::authorization::permission::process::Permission::SubtreeCommandObjects,
			),
			(
				arg.process_error_objects,
				tg::authorization::permission::process::Permission::NodeErrorObjects,
				tg::authorization::permission::process::Permission::SubtreeErrorObjects,
			),
			(
				arg.process_log_objects,
				tg::authorization::permission::process::Permission::NodeLogObjects,
				tg::authorization::permission::process::Permission::SubtreeLogObjects,
			),
			(
				arg.process_output_objects,
				tg::authorization::permission::process::Permission::NodeOutputObjects,
				tg::authorization::permission::process::Permission::SubtreeOutputObjects,
			),
		] {
			if enabled {
				insert(node);
				if arg.process_children {
					insert(subtree);
				}
			}
		}
		permissions
	}
}
