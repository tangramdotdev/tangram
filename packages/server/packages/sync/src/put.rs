use {
	super::{graph::Graph, progress::Progress},
	crate::Component,
	futures::stream::BoxStream,
	std::{
		collections::{BTreeSet, HashSet},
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
mod priority;
mod queue;
mod resolve;
mod sandbox;
mod store;

struct State {
	arg: tg::sync::Arg,
	graph: Arc<Mutex<Graph>>,
	high_priority: Mutex<HashSet<tg::Id>>,
	pending: Mutex<BTreeSet<tg::Id>>,
	progress: Progress,
	put_scope: Mutex<HashSet<tg::Id>>,
	put_sent: Mutex<HashSet<tg::Id>>,
	queue: self::queue::Queue,
	remote_notify: tokio::sync::Notify,
	resolve_sender: async_channel::Sender<self::resolve::Node>,
	sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::PutMessage>>,
	sources: tokio::sync::OnceCell<(Vec<String>, Vec<tangram_server_core::location::Remote>)>,
}

impl State {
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
	) -> tg::Result<()> {
		// Create the progress.
		let progress = Progress::new();

		// Create the queue.
		let (queue_database_sender, queue_database_receiver) =
			async_channel::unbounded::<self::queue::DatabaseNode>();
		let (queue_object_sender, queue_object_receiver) =
			self::priority::unbounded::<self::queue::ObjectNode>();
		let (queue_process_sender, queue_process_receiver) =
			self::priority::unbounded::<self::queue::ProcessNode>();
		let (queue_sandbox_sender, queue_sandbox_receiver) =
			async_channel::unbounded::<self::queue::SandboxNode>();
		let queue = self::queue::Queue::new(
			queue_database_sender,
			graph.clone(),
			queue_object_sender,
			queue_process_sender,
			queue_sandbox_sender,
		);
		let (resolve_sender, resolve_receiver) = async_channel::unbounded();

		// Create the state.
		let put_scope = arg.put.iter().cloned().collect();
		let state = Arc::new(State {
			arg,
			graph,
			high_priority: Mutex::default(),
			pending: Mutex::default(),
			progress,
			put_scope: Mutex::new(put_scope),
			put_sent: Mutex::default(),
			queue,
			remote_notify: tokio::sync::Notify::new(),
			resolve_sender,
			sender,
			sources: tokio::sync::OnceCell::new(),
		});

		// Enqueue the nodes.
		for node in &state.arg.put {
			let selector = tg::Selector::Id(node.clone());
			let tokens = state.arg.root_tokens(&selector).local_entry();
			state.queue.enqueue(state.arg.eager, node.clone(), tokens)?;
		}

		// Create the channels.
		let capacity = session.server.config.sync.put.channel_capacity;
		let (database_sender, database_receiver) =
			tokio::sync::mpsc::channel::<self::database::Node>(capacity);
		let (index_object_sender, index_object_receiver) =
			tokio::sync::mpsc::channel::<self::index::ObjectNode>(capacity);
		let (index_process_sender, index_process_receiver) =
			tokio::sync::mpsc::channel::<self::index::ProcessNode>(capacity);
		let (store_object_sender, store_object_receiver) =
			self::priority::bounded::<self::store::ObjectNode>(capacity);
		let (store_process_sender, store_process_receiver) =
			self::priority::bounded::<self::store::ProcessNode>(capacity);
		let (sandbox_sender, sandbox_receiver) =
			tokio::sync::mpsc::channel::<self::sandbox::Node>(capacity);

		// Create the input future.
		let input_future = self
			.sync_put_input_task(session, &state, stream)
			.instrument(tracing::Span::current());

		// Create the queue future.
		let queue_arg = self::queue::SyncPutQueueArg {
			database_sender,
			state: state.clone(),
			queue_database_receiver,
			queue_object_receiver,
			queue_process_receiver,
			queue_sandbox_receiver,
			index_object_sender,
			index_process_sender,
			sandbox_sender,
			store_object_sender,
			store_process_sender,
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
			.sync_put_store(
				session,
				state.clone(),
				store_object_receiver,
				store_process_receiver,
			)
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
