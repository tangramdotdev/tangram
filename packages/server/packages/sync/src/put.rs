use {
	super::{graph::Graph, progress::Progress},
	crate::Component,
	futures::stream::BoxStream,
	std::{
		collections::BTreeSet,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tangram_server_core::Session,
	tracing::Instrument as _,
};

mod database;
mod index;
mod input;
mod queue;
mod resolve;
mod roots;
mod sandbox;
mod store;

struct State {
	arg: tg::sync::Arg,
	current_sync: tg::sync::Key,
	graph: Arc<Mutex<Graph>>,
	pending: Mutex<BTreeSet<tg::Id>>,
	progress: Progress,
	queue: self::queue::Queue,
	remote_notify: tokio::sync::Notify,
	resolve_sender: async_channel::Sender<self::resolve::Node>,

	/// Whether the sync puts only the roots and their descendants, rather than every node that the peer asks for.
	restricted: bool,

	roots: Mutex<roots::Roots>,
	sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::PutMessage>>,
	sources: tokio::sync::OnceCell<(Vec<String>, Vec<tangram_server_core::location::Remote>)>,
	subject: tg::authorization::Subject,
}

impl State {
	async fn send_node(
		&self,
		node: &self::queue::Node,
		message: Option<tg::sync::PutNodeMessage>,
	) -> tg::Result<()> {
		let Some(message) = message else {
			return Ok(());
		};
		self.sender
			.send(Ok(tg::sync::PutMessage::Node(message)))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the node"))?;
		if node.subject.is_none() {
			self.graph.lock().unwrap().update_node_remote_sent(&node.id);
			self.remote_notify.notify_waiters();
		}

		Ok(())
	}

	/// Enqueue the children of a node that was sent, then finish the node.
	fn finish_node(
		&self,
		node: &self::queue::Node,
		children: impl IntoIterator<Item = (tg::Id, Option<crate::graph::ObjectKind>)>,
	) -> tg::Result<()> {
		if node.descendants && node.eager {
			for (id, kind) in children {
				let child = self::queue::Node {
					kind: kind.or(node.kind),
					parent: Some(node.id.clone()),
					..self::queue::Node::new(id, true)
				};
				self.queue.enqueue(child)?;
			}
		}
		self.queue.finish_node();

		Ok(())
	}

	/// Finish a node that this side cannot send, and tell the peer once.
	async fn finish_missing(&self, session: &Session, node: self::queue::Node) {
		let selectors = {
			let mut graph = self.graph.lock().unwrap();
			if !node.send {
				BTreeSet::new()
			} else if node.subject.is_some() {
				std::iter::once(tg::Selector::Id(node.id.clone())).collect()
			} else if graph.node_remote_missing(&node.id) {
				BTreeSet::new()
			} else {
				graph.update_node_remote_missing(&node.id)
			}
		};
		if node.subject.is_none() && !selectors.is_empty() {
			self.remote_notify.notify_waiters();
		}
		let subject = node.subject.as_ref().unwrap_or(&self.subject);
		for selector in selectors {
			let message = tg::sync::PutMissingMessage {
				ancestors: self.missing_ancestors(session, &node.id, subject),
				selector,
				subject: node.subject.clone(),
			};
			let message = tg::sync::PutMessage::Missing(message);
			self.sender.send(Ok(message)).await.ok();
		}
		self.queue.finish_node();
	}

	/// Get the ancestors through which the peer may be able to read a node that this side cannot send. Follow the scope back to the nearest known path, because a sync can read a directory without caching the ancestors of its children.
	fn missing_ancestors(
		&self,
		session: &Session,
		id: &tg::Id,
		subject: &tg::authorization::Subject,
	) -> Vec<tg::Id> {
		let server = &session.server;
		let limit = server.config.verification.permissions.max_ancestor_hints;
		let principal = subject.try_to_principal().ok();
		let mut path = Vec::new();
		let mut current = id.clone();
		while path.len() < limit {
			let (mut ancestors, parent) = {
				let graph = self.graph.lock().unwrap();
				if !graph.in_scope(&current, subject) {
					break;
				}
				let ancestors = graph.scope_ancestors(&current, subject).to_vec();
				(ancestors, graph.scope_parent(&current, subject))
			};
			if ancestors.is_empty()
				&& let Some(principal) = &principal
				&& let Ok(object) = tg::object::Id::try_from(current)
			{
				ancestors = server
					.components
					.verify
					.object_ancestors(server, principal, &object);
			}
			if !ancestors.is_empty() {
				path.extend(ancestors.into_iter().rev().take(limit - path.len()));
				break;
			}
			let Some(parent) = parent else {
				break;
			};
			path.push(parent.clone());
			current = parent;
		}
		path.reverse();
		path
	}

	async fn wait_remote(&self, available: impl Fn(&Graph) -> bool) {
		loop {
			// Register before checking the graph so an availability update cannot be missed.
			let notified = self.remote_notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if available(&self.graph.lock().unwrap()) {
				return;
			}
			notified.await;
		}
	}
}

impl Component {
	pub(super) async fn sync_put(
		&self,
		session: &Session,
		arg: tg::sync::Arg,
		graph: Arc<Mutex<Graph>>,
		stream: BoxStream<'static, tg::sync::GetMessage>,
		sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::PutMessage>>,
		submissions: Option<tokio::sync::mpsc::Receiver<tangram_server_core::sync::Submission>>,
	) -> tg::Result<()> {
		// Finish announcing the initial roots unless a channel will supply more.
		if submissions.is_none() {
			sender
				.send(Ok(tg::sync::PutMessage::EndRoots))
				.await
				.map_err(|_| tg::error!("the sync closed"))?;
		}

		// Create the progress.
		let progress = Progress::new();

		// Create the queue.
		let (queue_database_sender, queue_database_receiver) =
			async_channel::unbounded::<self::queue::Node>();
		let (queue_sandbox_sender, queue_sandbox_receiver) =
			async_channel::unbounded::<self::queue::Node>();
		let queue = self::queue::Queue::new(
			session.server.config.sync.put.channel_capacity,
			queue_database_sender,
			graph.clone(),
			queue_sandbox_sender,
		);
		let (resolve_sender, resolve_receiver) = async_channel::unbounded();

		// Create the state.
		let current_sync = tg::sync::Key {
			nonce: arg.nonce,
			principal: session.context.principal.clone(),
		};
		let restricted = submissions.is_some() || !arg.put.is_empty();
		let state = Arc::new(State {
			arg,
			current_sync,
			graph,
			pending: Mutex::default(),
			progress,
			queue,
			remote_notify: tokio::sync::Notify::new(),
			resolve_sender,
			restricted,
			roots: Mutex::default(),
			sender,
			sources: tokio::sync::OnceCell::new(),
			subject: session.context.principal.to_subject(),
		});

		// Add the initial roots.
		for root in &state.arg.put {
			let id = root.node.node.clone();
			let sequence = state.roots.lock().unwrap().next_sequence();
			let principal = &session.context.principal;
			let message = crate::root::initial(&state.arg, root, id, principal, sequence);
			state.add_root(&message, &root.node.ancestors)?;
		}

		// Create the channels.
		let capacity = session.server.config.sync.put.channel_capacity;
		let (database_sender, database_receiver) =
			tokio::sync::mpsc::channel::<self::queue::Node>(capacity);
		let (index_object_sender, index_object_receiver) =
			tokio::sync::mpsc::channel::<tg::object::Id>(capacity);
		let (index_process_sender, index_process_receiver) =
			tokio::sync::mpsc::channel::<tg::process::Id>(capacity);
		let (sandbox_sender, sandbox_receiver) =
			tokio::sync::mpsc::channel::<self::queue::Node>(capacity);

		// Create the input future.
		let input_future = self
			.sync_put_input_task(session, &state, submissions, stream)
			.instrument(tracing::Span::current());

		// Create the queue future.
		let queue_arg = self::queue::SyncPutQueueArg {
			database_sender,
			state: state.clone(),
			queue_database_receiver,
			queue_sandbox_receiver,
			index_object_sender,
			index_process_sender,
			sandbox_sender,
		};
		let queue_future = self
			.sync_put_queue(session, queue_arg)
			.instrument(tracing::Span::current());

		// Create the database future.
		let database_future = self
			.sync_put_database(session, state.clone(), database_receiver)
			.instrument(tracing::Span::current());

		// Create the index future.
		let index_future = self
			.sync_put_index(
				session,
				state.clone(),
				index_object_receiver,
				index_process_receiver,
			)
			.instrument(tracing::Span::current());

		// Create the store future.
		let store_future = self
			.sync_put_store(session, state.clone())
			.instrument(tracing::Span::current());

		// Create the sandbox future.
		let sandbox_future = self
			.sync_put_sandbox(session, state.clone(), sandbox_receiver)
			.instrument(tracing::Span::current());

		// Create the resolve future.
		let resolve_future = self
			.sync_put_resolve(session, state.clone(), resolve_receiver)
			.instrument(tracing::Span::current());

		// Spawn the progress task.
		let progress_task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			let state = state.clone();
			|stop| {
				async move {
					component
						.sync_put_progress_task(&session, &state.progress, stop, &state.sender)
						.await;
				}
				.instrument(tracing::Span::current())
			}
		});

		// Await the futures.
		futures::try_join!(
			input_future,
			database_future,
			index_future,
			queue_future,
			resolve_future,
			sandbox_future,
			store_future,
		)?;

		// Send the put end message after all futures complete.
		tangram_server_core::checkpoint!(session.server, "sync.put.end").await;
		state
			.sender
			.send(Ok(tg::sync::PutMessage::End))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the put end message"))?;

		// Stop and await the progress task.
		progress_task.stop();
		progress_task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the progress task panicked"))?;

		Ok(())
	}

	async fn sync_put_pending(&self, state: &State, id: tg::Id) -> tg::Result<()> {
		if !state.pending.lock().unwrap().insert(id.clone()) {
			return Ok(());
		}
		state
			.sender
			.send(Ok(tg::sync::PutMessage::Pending(id)))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the pending message"))?;
		Ok(())
	}
}
