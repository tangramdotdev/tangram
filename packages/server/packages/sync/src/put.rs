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
	roots: Mutex<roots::Roots>,
	sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::PutMessage>>,
	sources: tokio::sync::OnceCell<(Vec<String>, Vec<tangram_server_core::location::Remote>)>,
}

impl State {
	// Record the children before sending their parent, so that a lazy request can reach them immediately.
	fn include_children<'a>(
		&self,
		parent: &tg::Id,
		children: impl Iterator<Item = &'a tg::Id> + Clone,
	) -> tg::Result<()> {
		let goal = self.graph.lock().unwrap().remote_process_goal(parent);
		self.require_children(children.clone(), &goal)?;
		if !self.arg.put.is_empty() {
			for child in children {
				self.include(child.clone())?;
			}
		}

		Ok(())
	}

	fn require_children<'a>(
		&self,
		children: impl Iterator<Item = &'a tg::Id>,
		goal: &tg::process::Availability,
	) -> tg::Result<()> {
		// Merge the goal into the children.
		let children = {
			let mut graph = self.graph.lock().unwrap();
			children
				.filter(|child| graph.require_remote_process(child, goal))
				.collect::<Vec<_>>()
		};

		// Traverse the children of a lazy explicit put again, so that the objects that the stronger goal requires are included.
		if !self.arg.put.is_empty() && !self.arg.eager {
			for child in children {
				self.queue.enqueue(false, child.clone())?;
			}
		}

		Ok(())
	}

	fn missing_object(
		&self,
		session: &Session,
		id: &tg::object::Id,
		subject: Option<tg::authorization::Subject>,
	) -> tg::sync::PutMissingMessage {
		let resource = tg::Id::from(id.clone());
		let server = &session.server;
		let ancestors = if self.try_scope(&resource, subject.as_ref()).is_none() {
			Vec::new()
		} else if let Some(subject) = &subject {
			self.missing_push_ancestors(session, id, subject)
		} else {
			let ancestors = self.graph.lock().unwrap().ancestors(&resource).to_vec();
			if ancestors.is_empty() {
				server
					.components
					.verify
					.object_ancestors(server, &session.context.principal, id)
			} else {
				ancestors
			}
		};
		tg::sync::PutMissingMessage {
			ancestors,
			selector: tg::Selector::Id(resource),
			subject,
		}
	}

	// A sync can read a directory without a normal object get populating the
	// child's cache entry. Follow the push back to the nearest known path.
	fn missing_push_ancestors(
		&self,
		session: &Session,
		id: &tg::object::Id,
		subject: &tg::authorization::Subject,
	) -> Vec<tg::Id> {
		let server = &session.server;
		let limit = server.config.verification.permissions.max_ancestor_hints;
		let principal = subject.try_to_principal().ok();
		let mut path = Vec::new();
		let mut current = id.clone();
		while path.len() < limit {
			let mut ancestors = self
				.graph
				.lock()
				.unwrap()
				.push_ancestors(&current, subject)
				.to_vec();
			if ancestors.is_empty()
				&& let Some(principal) = &principal
			{
				ancestors = server
					.components
					.verify
					.object_ancestors(server, principal, &current);
			}
			if !ancestors.is_empty() {
				path.extend(ancestors.into_iter().rev().take(limit - path.len()));
				break;
			}
			let Some(parent) = self.graph.lock().unwrap().push_parent(&current, subject) else {
				break;
			};
			path.push(parent.clone().into());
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
		submissions: Option<crate::Submissions>,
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
			async_channel::unbounded::<self::queue::DatabaseNode>();
		let (queue_sandbox_sender, queue_sandbox_receiver) =
			async_channel::unbounded::<self::queue::SandboxNode>();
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
		let state = Arc::new(State {
			current_sync,
			roots: Mutex::default(),
			arg,
			graph,
			pending: Mutex::default(),
			progress,
			queue,
			remote_notify: tokio::sync::Notify::new(),
			resolve_sender,
			sender,
			sources: tokio::sync::OnceCell::new(),
		});

		// Enqueue the nodes.
		for initial in &state.arg.put {
			let id = &initial.node.node;
			if id.kind().is_object() {
				let sequence = state.roots.lock().unwrap().next_sequence();
				let root = crate::root::initial(
					&state.arg,
					initial,
					id.clone().try_into()?,
					&session.context.principal,
					sequence,
				);
				let subject = (root.principal != session.context.principal)
					.then(|| root.principal.to_subject());
				state.add_root(&root, subject, &initial.node.ancestors)?;
			} else {
				state.include(id.clone())?;

				state
					.queue
					.enqueue_root(true, state.arg.eager, id.clone(), None, None)?;
			}
		}

		// Create the channels.
		let capacity = session.server.config.sync.put.channel_capacity;
		let (database_sender, database_receiver) =
			tokio::sync::mpsc::channel::<self::database::Node>(capacity);
		let (index_object_sender, index_object_receiver) =
			tokio::sync::mpsc::channel::<self::index::ObjectNode>(capacity);
		let (index_process_sender, index_process_receiver) =
			tokio::sync::mpsc::channel::<self::index::ProcessNode>(capacity);
		let (sandbox_sender, sandbox_receiver) =
			tokio::sync::mpsc::channel::<self::sandbox::Node>(capacity);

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

		// Hit a checkpoint once for each computation of a node's remote End state, so that a test can count how the End checks scale.
		let remote_end_updates = state.graph.lock().unwrap().remote_end_updates();
		for _ in 0..remote_end_updates {
			tangram_server_core::checkpoint!(session.server, "sync.put.remote_end.update").await;
		}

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
