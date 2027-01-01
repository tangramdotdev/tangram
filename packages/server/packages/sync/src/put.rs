use {
	super::{
		graph::{Graph, ObjectKind, put::Node},
		progress::Progress,
	},
	crate::Component,
	futures::stream::BoxStream,
	std::sync::{Arc, Mutex},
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
mod sandbox;
mod store;

struct State {
	arg: tg::sync::Arg,
	current_sync: tg::sync::Key,
	graph: Arc<Mutex<Graph>>,
	progress: Progress,
	queue: self::queue::Queue,

	/// Whether the sync puts only the roots and their descendants, rather than every node that the peer asks for.
	restricted: bool,

	sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::PutMessage>>,
	sources: tokio::sync::OnceCell<(Vec<String>, Vec<tangram_server_core::location::Remote>)>,
	subject: tg::authorization::Subject,
}

impl State {
	/// Tell the peer once that this side is looking for a node.
	async fn send_pending(&self, id: &tg::Id) -> tg::Result<()> {
		let send = self
			.queue
			.update(|graph| graph.update_node_remote_pending(id));
		if !send {
			return Ok(());
		}
		self.sender
			.send(Ok(tg::sync::PutMessage::Pending(id.clone())))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the pending message"))?;

		Ok(())
	}

	async fn send_node(
		&self,
		node: &Node,
		message: Option<tg::sync::PutNodeMessage>,
	) -> tg::Result<()> {
		let Some(message) = message else {
			return Ok(());
		};
		self.sender
			.send(Ok(tg::sync::PutMessage::Node(message)))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the node"))?;
		self.queue
			.update(|graph| graph.update_node_remote_sent(node));

		Ok(())
	}

	/// Finish a node whose children this side found.
	fn finish_node(
		&self,
		node: &Node,
		children: impl IntoIterator<Item = (tg::Id, Option<ObjectKind>)>,
	) {
		self.queue
			.update(|graph| graph.finish_node_remote(node, children));
	}

	/// Finish a node that this side cannot send, and tell the peer once.
	async fn finish_missing(&self, session: &Session, node: &Node) {
		let selectors = self
			.queue
			.update(|graph| graph.update_node_remote_missing(node));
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
		self.finish_node(node, []);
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
		let (queue, receivers) = self::queue::Queue::new(
			session.server.config.sync.put.channel_capacity,
			graph.clone(),
		);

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
			progress,
			queue,
			restricted,
			sender,
			sources: tokio::sync::OnceCell::new(),
			subject: session.context.principal.to_subject(),
		});

		// Add the initial roots.
		state.queue.update(|graph| {
			graph.start_remote(restricted);
			for root in &state.arg.put {
				let id = root.node.node.clone();
				let principal = &session.context.principal;
				let mut message = crate::root::initial(&state.arg, root, id, principal, 0);
				graph.insert_remote_root(&mut message, &root.node.ancestors, false);
			}
		});

		// Create the channels.
		let capacity = session.server.config.sync.put.channel_capacity;
		let (database_sender, database_receiver) = tokio::sync::mpsc::channel::<Node>(capacity);
		let (index_object_sender, index_object_receiver) =
			tokio::sync::mpsc::channel::<tg::object::Id>(capacity);
		let (index_process_sender, index_process_receiver) =
			tokio::sync::mpsc::channel::<tg::process::Id>(capacity);
		let (sandbox_sender, sandbox_receiver) = tokio::sync::mpsc::channel::<Node>(capacity);

		// Create the input future.
		let input_future = self
			.sync_put_input_task(session, &state, receivers.lookups, submissions, stream)
			.instrument(tracing::Span::current());

		// Create the queue future.
		let queue_arg = self::queue::SyncPutQueueArg {
			database_sender,
			index_object_sender,
			index_process_sender,
			queue_database_receiver: receivers.database,
			queue_sandbox_receiver: receivers.sandboxes,
			sandbox_sender,
			state: state.clone(),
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
			.sync_put_resolve(session, state.clone(), receivers.specifiers)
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
}
