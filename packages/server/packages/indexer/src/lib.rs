use {
	futures::{
		FutureExt as _, StreamExt as _, future::BoxFuture, stream::BoxStream,
		stream::FuturesUnordered,
	},
	std::{
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_futures::task::{Shared as SharedTask, Stopper, Task},
	tangram_http::body::Boxed as BoxBody,
	tangram_server_core::{Server, Session, indexer::CleanBatchArg},
};

mod billing;
mod capture;
mod cleaning;
mod database;
mod enqueue;
mod index;
mod log;
mod object;
mod partition;
mod request;
mod update;
mod wait;
mod write;

pub mod queue;

/// The ID of the only indexer of a single server, which multi-server mode replaces with a configured ID.
const SINGLE_SERVER_ID: &str = "idx_0000000000000000000000000000";

/// The component.
#[derive(Clone)]
pub struct Component(Arc<State>);

pub struct State {
	pub(crate) capture_wake: tokio::sync::Notify,
	pub(crate) index_changed: tokio::sync::Notify,
	pub(crate) index_wait_receiver: Mutex<Option<index::wait::Receivers>>,
	pub(crate) index_wait_sender: index::wait::Sender,
	pub(crate) index_wait_task: Mutex<Option<Task<()>>>,
	pub(crate) indexer_cache_task: Mutex<Option<Task<()>>>,
	pub(crate) indexer_task: Mutex<Option<Task<()>>>,
	pub(crate) indexers: tangram_server_service::discovery::Cache<request::Kind>,
	priority_wait_sender: index::wait::Sender,
}

#[derive(Clone)]
pub struct Indexer {
	component: Component,
	id: tg::indexer::Id,
	server: Server,
}

struct ShutdownArgs<'a> {
	changed: &'a tokio::sync::Notify,
	checkpoints: &'a queue::CheckpointSender,
	queues: &'a queue::Queues,
	state: &'a Mutex<IndexerState>,
	tasks: Tasks,
}

/// The state of the indexer that is not about a queue, behind a lock that no queue shares.
pub struct IndexerState {
	available: bool,
	enqueues: usize,
}

struct Tasks {
	archive_queue: SharedTask<tg::Result<()>>,
	archive_sequence_reservations: SharedTask<tg::Result<()>>,
	archive_write: SharedTask<tg::Result<()>>,
	billing_cleanup: Task<tg::Result<()>>,
	capture: SharedTask<tg::Result<()>>,
	cleaning: Task<tg::Result<()>>,
	database_index_queue: Task<tg::Result<()>>,
	index_queue: SharedTask<tg::Result<()>>,
	index_sequence_reservations: SharedTask<tg::Result<()>>,
	index_write: SharedTask<tg::Result<()>>,
	log_cache: Task<tg::Result<()>>,
	object_cache: Task<tg::Result<()>>,
	permission_update: Task<tg::Result<()>>,
	priority_queue: SharedTask<tg::Result<()>>,
	priority_sequence_reservations: SharedTask<tg::Result<()>>,
	priority_write: SharedTask<tg::Result<()>>,
	queue_checkpoints: SharedTask<tg::Result<()>>,
	request: SharedTask<tg::Result<()>>,
	storage_and_metadata_update: Task<tg::Result<()>>,
	usage_aggregation_update: Task<tg::Result<()>>,
	usage_propagation_update: Task<tg::Result<()>>,
	wait: SharedTask<tg::Result<()>>,
}

impl Component {
	#[must_use]
	pub fn new(arg: &tangram_server_core::component::Arg<'_>) -> Self {
		// Create the index wait channels.
		let (index_wait_sender, index_wait_receiver) =
			tokio::sync::mpsc::channel(arg.config.indexer.request.wait_batch_size);
		let (priority_wait_sender, priority_wait_receiver) =
			tokio::sync::mpsc::channel(arg.config.indexer.request.wait_batch_size);
		let index_wait_receiver = Mutex::new(Some(index::wait::Receivers {
			default: index_wait_receiver,
			priority: priority_wait_receiver,
		}));

		// Create the indexer cache.
		let indexers = tangram_server_service::discovery::Cache::default();

		// Create the index change notification.
		let index_changed = tokio::sync::Notify::new();

		// Create the notification that wakes the capture tasks.
		let capture_wake = tokio::sync::Notify::new();

		// Create the task handles.
		let index_wait_task = Mutex::new(None);
		let indexer_cache_task = Mutex::new(None);
		let indexer_task = Mutex::new(None);

		// Create the state.
		let state = State {
			capture_wake,
			index_changed,
			index_wait_receiver,
			index_wait_sender,
			index_wait_task,
			indexer_cache_task,
			indexer_task,
			indexers,
			priority_wait_sender,
		};

		Self(Arc::new(state))
	}

	fn spawn_index_wait_task(&self, server: &Server, receiver: index::wait::Receivers) -> Task<()> {
		let component = self.clone();
		let server = server.clone();
		Task::spawn(move |stopper| async move {
			component.index_wait_task(&server, receiver, stopper).await;
		})
	}

	pub(crate) async fn get_indexers(
		server: &Server,
	) -> tg::Result<Vec<tangram_index::indexer::Indexer>> {
		server
			.index
			.get_indexers()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the indexers"))
	}

	fn spawn_indexer_cache_task(&self, server: &Server) -> Task<()> {
		let poll_interval = server.config.indexer.cache.poll_interval;
		let component = self.clone();
		let server = server.clone();
		Task::spawn(move |stopper| async move {
			component
				.indexers
				.task(&server, poll_interval, stopper)
				.await;
		})
	}

	async fn register_indexer(
		server: &Server,
	) -> tg::Result<Option<tangram_index::indexer::Indexer>> {
		if !server
			.config
			.roles
			.contains(&tangram_server_core::config::Role::Indexer)
		{
			return Ok(None);
		}
		let id = match &server.config.indexer.id {
			Some(id) => id.clone(),
			None => SINGLE_SERVER_ID
				.parse()
				.map_err(|error| tg::error!(!error, "failed to parse the indexer ID"))?,
		};
		let arg = tangram_index::indexer::get::Arg { id: id.clone() };
		let indexer = server
			.index
			.try_get_indexer(arg)
			.await?
			.unwrap_or_else(|| tangram_index::indexer::Indexer::new(id));
		let arg = tangram_index::indexer::put::Arg {
			indexer: indexer.clone(),
		};
		server.index.put_indexer(arg).await?;

		Ok(Some(indexer))
	}

	fn spawn_indexer_task(
		&self,
		server: &Server,
		indexer_state: tangram_index::indexer::Indexer,
		ready: tokio::sync::oneshot::Sender<tg::Result<()>>,
	) -> Task<()> {
		let config = server.config.indexer.clone();
		let component = self.clone();
		let server = server.clone();
		Task::spawn(|stopper| async move {
			// Report a failure before the indexer accepts requests to the start, and exit for crash recovery after.
			let mut ready = Some(ready);
			let result = component
				.indexer_task(&server, &config, indexer_state, &mut ready, stopper)
				.await;
			if let Err(error) = result {
				if let Some(ready) = ready.take() {
					ready.send(Err(error)).ok();
					return;
				}
				tracing::error!(error = %error.trace(), "the indexer failed; exiting for crash recovery");
				std::process::exit(1);
			}
		})
	}

	pub(crate) async fn indexer_task(
		&self,
		server: &Server,
		config: &tangram_server_core::config::Indexer,
		indexer_state: tangram_index::indexer::Indexer,
		ready: &mut Option<tokio::sync::oneshot::Sender<tg::Result<()>>>,
		stopper: Stopper,
	) -> tg::Result<()> {
		let id = indexer_state.id.clone();
		let indexer = Indexer {
			component: self.clone(),
			id,
			server: server.clone(),
		};
		// Restore each durable queue from its own sequences.
		let (archive_queue, archive_queue_receiver) = indexer
			.create_queue(queue::Kind::Archive, &indexer_state)
			.await?;
		let (index_queue, index_queue_receiver) = indexer
			.create_queue(queue::Kind::Index, &indexer_state)
			.await?;
		let (priority_queue, priority_queue_receiver) = indexer
			.create_queue(queue::Kind::Priority, &indexer_state)
			.await?;
		let queues = queue::Queues {
			archive: Arc::new(archive_queue),
			index: Arc::new(index_queue),
			priority: Arc::new(priority_queue),
		};

		// Create the indexer state, which is independent of the queues' states.
		let state = IndexerState {
			available: false,
			enqueues: 0,
		};
		let state = Arc::new(Mutex::new(state));
		let changed = Arc::new(tokio::sync::Notify::new());
		let (checkpoint_sender, checkpoint_receiver) = tokio::sync::mpsc::unbounded_channel();

		// Run each queue independently, including its durable reservations and cache writes.
		let spawn = |queue: &Arc<queue::Queue>, receiver| {
			let write_task = SharedTask::spawn({
				let indexer = indexer.clone();
				let queue = queue.clone();
				move |stopper| async move { indexer.write_task(&queue, stopper).await }
			});
			let queue_task = SharedTask::spawn({
				let indexer = indexer.clone();
				let queue = queue.clone();
				move |stopper| async move {
					tokio::select! {
						result = indexer.queue_task(&queue, receiver) => result,
						() = stopper.wait() => Ok(()),
					}
				}
			});
			let reservations = SharedTask::spawn({
				let indexer = indexer.clone();
				let changed = changed.clone();
				let queue = queue.clone();
				let state = state.clone();
				move |stopper| async move {
					if !queue.options.durable {
						stopper.wait().await;
						return Ok(());
					}
					tokio::select! {
						result = indexer.sequence_reservations_task(&state, &changed, &queue) => result,
						() = stopper.wait() => Ok(()),
					}
				}
			});
			(queue_task, write_task, reservations)
		};
		let (archive_queue_task, archive_write_task, archive_sequence_reservations_task) =
			spawn(&queues.archive, archive_queue_receiver);
		let (index_queue_task, index_write_task, index_sequence_reservations_task) =
			spawn(&queues.index, index_queue_receiver);
		let (priority_queue_task, priority_write_task, priority_sequence_reservations_task) =
			spawn(&queues.priority, priority_queue_receiver);

		// Spawn the queue checkpoints task.
		let queue_checkpoints_task = SharedTask::spawn({
			let indexer = indexer.clone();
			let queues = queues.clone();
			move |stopper| async move {
				if !queues.archive.options.durable
					&& !queues.index.options.durable
					&& !queues.priority.options.durable
				{
					stopper.wait().await;
					return Ok(());
				}
				tokio::select! {
					result = indexer.queue_checkpoints_task(&queues, checkpoint_receiver) => result,
					() = stopper.wait() => Ok(()),
				}
			}
		});

		let usage_enabled = server.config.usage.enabled;

		// Spawn the cleaning task.
		let cleaning_task = Task::spawn({
			let config = config.clone();
			let indexer = indexer.clone();
			move |stopper| async move {
				if !config.cleaning.enabled {
					stopper.wait().await;
					return Ok(());
				}
				indexer
					.cleaning_task(
						&config.cleaning,
						config.cleaning.partitions.start,
						config.cleaning.partitions.end,
						&stopper,
					)
					.await
			}
		});

		// Service capture separately so its verification can await indexing.
		let capture_task = SharedTask::spawn({
			let indexer = indexer.clone();
			let config = config.clone();
			move |stopper| async move {
				if !config.capture.enabled {
					stopper.wait().await;
					return Ok(());
				}
				indexer
					.capture_task(
						&config.capture,
						config.updates.permissions.partitions.start,
						config.updates.permissions.partitions.end,
						&stopper,
					)
					.await
			}
		});

		// Spawn the database index queue task.
		let database_index_queue_task = Task::spawn({
			let config = config.clone();
			let indexer = indexer.clone();
			let queue = server.config.database.index_queue().clone();
			let region = server.config.region.clone().unwrap_or_default();
			move |stopper| async move {
				if !config.database_index_queue.enabled {
					stopper.wait().await;
					return Ok(());
				}
				indexer
					.database_index_queue_task(&queue, &region, &stopper)
					.await
			}
		});

		// Spawn the object cache task.
		let object_cache_task = Task::spawn({
			let cache = server.config.object.cache.clone();
			let config = config.clone();
			let indexer = indexer.clone();
			move |stopper| async move {
				indexer
					.object_cache_task(&config.object_cache.partitions, cache.as_ref(), &stopper)
					.await
			}
		});

		// Spawn the log cache cleanup task.
		let log_cache_task = Task::spawn({
			let config = config.log_cache.clone();
			let indexer = indexer.clone();
			move |stopper| async move { indexer.log_cache_task(&config, &stopper).await }
		});

		// Spawn the billing cleanup task.
		let billing_cleanup_task = Task::spawn({
			let indexer = indexer.clone();
			move |stopper| async move {
				if !indexer.server.is_primary_region() {
					stopper.wait().await;
					return Ok(());
				}
				indexer.billing_cleanup_task(&stopper).await
			}
		});

		// Spawn the permission update task.
		let permission_update_task = Task::spawn({
			let config = config.clone();
			let indexer = indexer.clone();
			move |stopper| async move {
				indexer
					.update_task(
						tangram_index::update::Kind::Permission,
						&config.updates.permissions,
						config.updates.permissions.partitions.start,
						config.updates.permissions.partitions.end,
						&stopper,
					)
					.await
			}
		});

		// Spawn the storage and metadata update task.
		let storage_and_metadata_update_task = Task::spawn({
			let config = config.clone();
			let indexer = indexer.clone();
			move |stopper| async move {
				indexer
					.update_task(
						tangram_index::update::Kind::StorageAndMetadata,
						&config.updates.storage_and_metadata,
						config.updates.storage_and_metadata.partitions.start,
						config.updates.storage_and_metadata.partitions.end,
						&stopper,
					)
					.await
			}
		});

		// Spawn the usage aggregation update task.
		let usage_aggregation_update_task = Task::spawn({
			let config = config.clone();
			let indexer = indexer.clone();
			move |stopper| async move {
				if !usage_enabled {
					stopper.wait().await;
					return Ok(());
				}
				indexer
					.update_task(
						tangram_index::update::Kind::UsageAggregation,
						&config.updates.usage_aggregation,
						config.updates.usage_aggregation.partitions.start,
						config.updates.usage_aggregation.partitions.end,
						&stopper,
					)
					.await
			}
		});

		// Spawn the usage propagation update task.
		let usage_propagation_update_task = Task::spawn({
			let config = config.clone();
			let indexer = indexer.clone();
			move |stopper| async move {
				indexer
					.update_task(
						tangram_index::update::Kind::UsagePropagation,
						&config.updates.usage_propagation,
						config.updates.usage_propagation.partitions.start,
						config.updates.usage_propagation.partitions.end,
						&stopper,
					)
					.await
			}
		});

		let (priority_wait_sender, priority_wait_receiver) =
			tokio::sync::mpsc::channel(config.request.wait_batch_size);
		let (wait_sender, wait_receiver) =
			tokio::sync::mpsc::channel(config.request.wait_batch_size);

		// Poll the two index queues independently so remote object puts never delay priority waits.
		let wait_task = SharedTask::spawn({
			let indexer = indexer.clone();
			let queue = queues.index.clone();
			let priority = queues.priority.clone();
			move |stopper| async move {
				tokio::select! {
					result = indexer.wait_task(&queue, wait_receiver) => result,
					result = indexer.wait_task(&priority, priority_wait_receiver) => result,
					() = stopper.wait() => Ok(()),
				}
			}
		});

		// Subscribe to the indexer's requests, and spawn the request task.
		let endpoint = tangram_server_service::discovery::Endpoint::<request::Kind>::subscribe(
			&self.indexers,
			server,
			&indexer.id,
			config.request.timeout,
			config.request.response_time_to_live,
			config.request.retry.clone().into(),
		)
		.await?;
		let request_task = tangram_futures::task::Shared::spawn({
			let handler = request::Handler {
				changed: changed.clone(),
				indexer: indexer.clone(),
				queues: queues.clone(),
				requests: tokio::task::JoinSet::new(),
				state: state.clone(),
				wait_sender: wait::Senders {
					default: wait_sender.clone(),
					priority: priority_wait_sender.clone(),
				},
			};
			let concurrency = config.request.concurrency;
			let server = server.clone();
			move |stopper| async move { endpoint.run(&server, handler, concurrency, stopper).await }
		});

		// Accept enqueues after the queues are restored and the requests are subscribed, and report to the start that the indexer accepts requests.
		state.lock().unwrap().available = true;
		changed.notify_waiters();
		if let Err(error) = self.indexers.refresh(server).await {
			tracing::error!(error = %error.trace(), "failed to refresh the indexer cache");
		}
		if let Some(ready) = ready.take() {
			ready.send(Ok(())).ok();
		}

		let tasks = Tasks {
			archive_queue: archive_queue_task,
			archive_sequence_reservations: archive_sequence_reservations_task,
			archive_write: archive_write_task,
			billing_cleanup: billing_cleanup_task,
			capture: capture_task,
			cleaning: cleaning_task,
			database_index_queue: database_index_queue_task,
			index_queue: index_queue_task,
			index_sequence_reservations: index_sequence_reservations_task,
			index_write: index_write_task,
			log_cache: log_cache_task,
			object_cache: object_cache_task,
			permission_update: permission_update_task,
			priority_queue: priority_queue_task,
			priority_sequence_reservations: priority_sequence_reservations_task,
			priority_write: priority_write_task,
			queue_checkpoints: queue_checkpoints_task,
			request: request_task,
			storage_and_metadata_update: storage_and_metadata_update_task,
			usage_aggregation_update: usage_aggregation_update_task,
			usage_propagation_update: usage_propagation_update_task,
			wait: wait_task,
		};

		// Monitor the request, queue, and write tasks at the indexer level.
		let mut monitored = [
			("archive queue", tasks.archive_queue.clone()),
			("archive write", tasks.archive_write.clone()),
			("capture", tasks.capture.clone()),
			("index queue", tasks.index_queue.clone()),
			("priority queue", tasks.priority_queue.clone()),
			("index write", tasks.index_write.clone()),
			("priority write", tasks.priority_write.clone()),
			("request", tasks.request.clone()),
			("wait", tasks.wait.clone()),
			(
				"archive sequence reservations",
				tasks.archive_sequence_reservations.clone(),
			),
			(
				"index sequence reservations",
				tasks.index_sequence_reservations.clone(),
			),
			(
				"priority sequence reservations",
				tasks.priority_sequence_reservations.clone(),
			),
			("queue checkpoints", tasks.queue_checkpoints.clone()),
		]
		.into_iter()
		.map(|(name, task)| async move { (name, task.wait().await) }.boxed())
		.collect::<FuturesUnordered<_>>();
		tokio::select! {
			() = stopper.wait() => {},
			completion = monitored.next() => {
				let (name, result) = completion.unwrap();
				let error = match result {
					Ok(Ok(())) => tg::error!(task = %name, "an indexer task stopped unexpectedly"),
					Ok(Err(error)) => tg::error!(!error, task = %name, "an indexer task failed"),
					Err(error) => tg::error!(!error, task = %name, "an indexer task panicked"),
				};
				return Err(error);
			},
		}
		let args = ShutdownArgs {
			changed: &changed,
			checkpoints: &checkpoint_sender,
			queues: &queues,
			state: &state,
			tasks,
		};
		let shutdown = indexer.shutdown(args);
		tokio::pin!(shutdown);
		let result = loop {
			tokio::select! {
				result = &mut shutdown => break result,
				Some((name, result)) = monitored.next() => match result {
					Ok(Ok(())) => {},
					Ok(Err(error)) => break Err(tg::error!(!error, task = %name, "an indexer task failed during shutdown")),
					Err(error) => break Err(tg::error!(!error, task = %name, "an indexer task panicked during shutdown")),
				},
			}
		};
		result?;

		Ok(())
	}

	pub(crate) async fn request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		match (method, path_components.as_slice()) {
			(http::Method::POST, ["index"]) => self.index_request(session, request).await,
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl Indexer {
	#[must_use]
	fn retry_options(&self) -> tangram_futures::retry::Options {
		self.server.config.indexer.retry.clone().into()
	}

	async fn shutdown(&self, args: ShutdownArgs<'_>) -> tg::Result<()> {
		let ShutdownArgs {
			changed,
			checkpoints,
			queues,
			state,
			tasks,
		} = args;
		let Tasks {
			archive_queue,
			archive_sequence_reservations,
			archive_write,
			billing_cleanup,
			capture,
			cleaning,
			database_index_queue,
			index_queue,
			index_sequence_reservations,
			index_write,
			log_cache,
			object_cache,
			permission_update,
			priority_queue,
			priority_sequence_reservations,
			priority_write,
			queue_checkpoints,
			request,
			storage_and_metadata_update,
			usage_aggregation_update,
			usage_propagation_update,
			wait,
		} = tasks;

		// Cancel capture before stopping the index requests it may be awaiting.
		capture.stop();
		capture
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the capture task panicked"))??;

		// Stop accepting enqueues, so that their callers fail over to another indexer.
		state.lock().unwrap().available = false;
		changed.notify_waiters();

		// Finish the current operations without exhausting the partitions.
		cleaning.stop();
		database_index_queue.stop();
		permission_update.stop();
		log_cache.stop();
		storage_and_metadata_update.stop();
		object_cache.stop();
		usage_propagation_update.stop();
		billing_cleanup.stop();
		usage_aggregation_update.stop();
		for (name, task) in [
			("cleaning", cleaning),
			("database index queue", database_index_queue),
			("permission update", permission_update),
			("log cache", log_cache),
			("storage and metadata update", storage_and_metadata_update),
			("object cache", object_cache),
			("usage propagation update", usage_propagation_update),
			("billing cleanup", billing_cleanup),
			("usage aggregation update", usage_aggregation_update),
		] {
			wait_for_stopped_task(name, task).await?;
		}

		// Finish the local producers before checkpointing the queues.
		self.server
			.components
			.object
			.wait_remote_object_put_tasks()
			.await;

		// Wait for the enqueues in flight, which finish while the queue and write tasks run.
		loop {
			let notified = changed.notified();
			if state.lock().unwrap().enqueues == 0 {
				break;
			}
			notified.await;
		}

		// Checkpoint the queues, which the indexer recovers from when it restarts with the same ID.
		if queues.archive.options.durable
			|| queues.index.options.durable
			|| queues.priority.options.durable
		{
			self.checkpoint_queues_with_retry(checkpoints).await?;
		}
		request.stop();
		request
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the indexer request task panicked"))??;
		wait.stop();
		wait.wait()
			.await
			.map_err(|error| tg::error!(!error, "the indexer wait task panicked"))??;
		// Stop the queue tasks and their support tasks before the write tasks.
		for (name, task) in [
			(
				"archive sequence reservations",
				archive_sequence_reservations,
			),
			("index sequence reservations", index_sequence_reservations),
			(
				"priority sequence reservations",
				priority_sequence_reservations,
			),
			("queue checkpoints", queue_checkpoints),
			("archive queue", archive_queue),
			("index queue", index_queue),
			("priority queue", priority_queue),
		] {
			task.stop();
			task.wait()
				.await
				.map_err(|error| tg::error!(!error, task = %name, "an indexer task panicked"))??;
		}
		for (name, task) in [
			("archive write", archive_write),
			("index write", index_write),
			("priority write", priority_write),
		] {
			task.stop();
			task.wait()
				.await
				.map_err(|error| tg::error!(!error, task = %name, "an indexer task panicked"))??;
		}

		Ok(())
	}
}

impl std::ops::Deref for Component {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl tangram_server_core::Component for Component {
	fn start<'a>(&'a self, server: &'a Server) -> BoxFuture<'a, tg::Result<()>> {
		async move {
			// Spawn the shared index wait task.
			let receiver = self
				.index_wait_receiver
				.lock()
				.unwrap()
				.take()
				.ok_or_else(|| tg::error!("the indexer component was already started"))?;
			let task = self.spawn_index_wait_task(server, receiver);
			self.index_wait_task.lock().unwrap().replace(task);

			// Spawn the indexer cache task.
			let task = self.spawn_indexer_cache_task(server);
			self.indexer_cache_task.lock().unwrap().replace(task);

			// Register the indexer before the server accepts requests, because a wait fails when no indexers are registered.
			let indexer = Self::register_indexer(server).await?;

			// Spawn the indexer task, and wait until the indexer accepts requests, which a durable indexer does after it recovers its queues, so that the components that start after the indexer can use it.
			if let Some(indexer) = indexer {
				let (ready_sender, ready_receiver) = tokio::sync::oneshot::channel();
				let task = self.spawn_indexer_task(server, indexer, ready_sender);
				*self.indexer_task.lock().unwrap() = Some(task);
				ready_receiver
					.await
					.map_err(|_| {
						tg::error!("the indexer task stopped before it accepted requests")
					})?
					.map_err(|error| tg::error!(!error, "failed to start the indexer"))?;
			}

			Ok(())
		}
		.boxed()
	}

	fn stop<'a>(&'a self, _server: &'a Server) -> BoxFuture<'a, ()> {
		async move {
			// Stop the index wait task after its callers have stopped.
			let task = self.index_wait_task.lock().unwrap().take();
			if let Some(task) = task {
				task.stop();
				let result = task.wait().await;
				if let Err(error) = result
					&& !error.is_cancelled()
				{
					tracing::error!(?error, "the index wait task panicked");
				}
			}

			// Stop the indexer task.
			let task = self.indexer_task.lock().unwrap().take();
			if let Some(task) = task {
				task.stop();
				let result = task.wait().await;
				if let Err(error) = result
					&& !error.is_cancelled()
				{
					tracing::error!(?error, "the index task panicked");
				}
				tracing::trace!("indexer task");
			}

			// Stop the indexer cache task.
			let task = self.indexer_cache_task.lock().unwrap().take();
			if let Some(task) = task {
				task.stop();
				let result = task.wait().await;
				if let Err(error) = result
					&& !error.is_cancelled()
				{
					tracing::error!(?error, "the indexer cache task panicked");
				}
			}
		}
		.boxed()
	}

	fn abort(&self) {
		let task = self.index_wait_task.lock().unwrap().take();
		if let Some(task) = task {
			task.abort();
		}
		let task = self.indexer_task.lock().unwrap().take();
		if let Some(task) = task {
			task.abort();
		}
		let task = self.indexer_cache_task.lock().unwrap().take();
		if let Some(task) = task {
			task.abort();
		}
	}
}

impl tangram_server_core::indexer::Component for Component {
	fn wait_for_writes(
		&self,
		writes: tangram_server_core::indexer::Writes,
		updates: std::collections::BTreeSet<tg::index::Update>,
	) -> BoxFuture<'_, tg::Result<()>> {
		self.wait_for_writes(writes, updates).boxed()
	}

	fn wait_for_snapshot(
		&self,
		writes: tangram_server_core::indexer::Writes,
	) -> BoxFuture<'_, tg::Result<tangram_index::update::Snapshot>> {
		self.wait_for_snapshot(writes).boxed()
	}

	fn wait_for_updates(
		&self,
		snapshot: tangram_index::update::Snapshot,
		updates: std::collections::BTreeSet<tg::index::Update>,
	) -> BoxFuture<'_, tg::Result<()>> {
		self.wait_for_updates(snapshot, updates).boxed()
	}

	fn index<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: tg::index::Arg,
	) -> BoxFuture<'a, tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<()>>>>> {
		self.index(session, arg).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}

	fn clean_batch<'a>(
		&'a self,
		server: &'a tangram_server_core::Server,
		arg: CleanBatchArg,
	) -> BoxFuture<'a, tg::Result<tangram_index::clean::Output>> {
		self.clean_batch(server, arg).boxed()
	}

	fn enqueue_database_index_queue_with_transaction<'a>(
		&'a self,
		server: &'a tangram_server_core::Server,
		transaction: &'a tangram_server_core::database::Transaction<'_>,
		arg: &'a tangram_index::write::Arg,
	) -> BoxFuture<'a, tg::Result<ControlFlow<(), tangram_server_core::database::Error>>> {
		Self::enqueue_database_index_queue_with_transaction(server, transaction, arg).boxed()
	}

	fn enqueue<'a>(
		&'a self,
		server: &'a tangram_server_core::Server,
		arg: tangram_server_core::indexer::EnqueueArg,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.enqueue(server, arg).boxed()
	}

	fn spawn_publish_database_index_queue_notification_task(
		&self,
		server: &tangram_server_core::Server,
	) {
		Self::spawn_publish_database_index_queue_notification_task(server);
	}
}

async fn wait_for_stopped_task(name: &'static str, task: Task<tg::Result<()>>) -> tg::Result<()> {
	task.wait()
		.await
		.map_err(|error| tg::error!(!error, task = %name, "an indexer task panicked"))?
		.map_err(|error| tg::error!(!error, task = %name, "an indexer task failed"))?;
	Ok(())
}
