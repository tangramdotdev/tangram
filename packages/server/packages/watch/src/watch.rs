use {
	crate::event::{Event, EventKind},
	futures::future::BoxFuture,
	std::{
		collections::HashSet,
		path::{Path, PathBuf},
		sync::{
			Arc,
			atomic::{AtomicBool, Ordering},
		},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tangram_server_checkin_common::path_unchanged,
	tangram_server_checkin_core::{Graph, Solutions, lockfile_path, try_read_lock},
	tangram_server_clock_core::Clock,
	tangram_server_core::watch::{Key, LockWrite, Snapshot, UpdateArg},
	tokio::sync::{Mutex, OwnedMutexGuard},
};

pub type Checkpoint = Arc<dyn Fn(PathBuf) -> BoxFuture<'static, ()> + Send + Sync>;

pub type Expire = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

pub type IndexReceiver = tokio::sync::watch::Receiver<Option<tg::Result<()>>>;

pub type IndexSender = tokio::sync::watch::Sender<Option<tg::Result<()>>>;

#[cfg(target_os = "macos")]
type PlatformWatcher = crate::darwin::Watcher;
#[cfg(target_os = "linux")]
type PlatformWatcher = crate::linux::Watcher;

const MAX_MESSAGES: usize = 256;

#[cfg(target_os = "macos")]
const SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Watch {
	#[cfg(target_os = "macos")]
	barrier: tangram_server_config::WatchBarrier,

	#[expect(dead_code)]
	checkpoint_task: Option<Task<()>>,

	clock: Clock,

	expire: Expire,

	pub id: tg::watch::Id,

	pub key: Key,

	sender: tokio::sync::mpsc::Sender<Message>,

	state: StateLock,

	#[expect(dead_code)]
	task: Task<()>,

	time_to_live: Duration,
}

pub struct NewArg {
	pub checkpoint: Option<Checkpoint>,

	pub clock: Clock,

	pub config: tangram_server_config::Watch,

	pub expire: Expire,

	pub graph: Graph,

	pub id: tg::watch::Id,

	pub lock: Option<Arc<tg::graph::data::Leaf>>,

	pub next: usize,

	#[cfg(target_os = "macos")]
	pub sentinel_dir: PathBuf,

	pub solutions: Solutions,
}

#[derive(Clone)]
struct StateLock {
	cancelled_lock_writes: Arc<std::sync::Mutex<Vec<u64>>>,
	state: Arc<Mutex<State>>,
}

pub struct State {
	pub base_version: u64,

	pub changed_paths: HashSet<PathBuf, fnv::FnvBuildHasher>,

	pub disk_lock: DiskLock,

	pub events: u64,

	pub graph: Graph,

	#[cfg(target_os = "macos")]
	pub id: tg::watch::Id,

	pub ignore: bool,

	/// The result of enqueueing the index writes of the checkin that created the current version, which is absent until an indexer accepts them, and which a snapshot waits for.
	pub index: IndexReceiver,

	pub lock: Option<Arc<tg::graph::data::Leaf>>,

	pub lock_write: Option<u64>,

	pub lockfile_path: Option<PathBuf>,

	pub overflowed: Arc<AtomicBool>,

	pub removed_paths: HashSet<PathBuf, fnv::FnvBuildHasher>,

	pub root: PathBuf,

	#[cfg(target_os = "macos")]
	pub scan: bool,

	#[cfg(target_os = "macos")]
	pub sender: tokio::sync::mpsc::Sender<Message>,

	#[cfg(target_os = "macos")]
	pub sentinel_dir: PathBuf,

	pub solutions: Solutions,

	pub timeout_task: Option<Task<()>>,

	pub version: u64,

	#[cfg(any(target_os = "linux", target_os = "macos"))]
	pub watcher: Option<PlatformWatcher>,
}

/// The lock that was last read from the lockfile or written to it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DiskLock {
	Known(Option<Arc<tg::graph::data::Leaf>>),

	Unknown,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Inode {
	pub device: u64,
	pub number: u64,
}

pub enum Message {
	Barrier(tokio::sync::oneshot::Sender<u64>),
	Event {
		event: Event,
		sender: Option<tokio::sync::oneshot::Sender<()>>,
	},
}

impl Watch {
	pub async fn new(key: Key, arg: NewArg) -> tg::Result<Self> {
		let NewArg {
			checkpoint,
			clock,
			config,
			expire,
			mut graph,
			id,
			lock,
			next,
			#[cfg(target_os = "macos")]
			sentinel_dir,
			solutions,
		} = arg;

		// Get the path of the lockfile, which a watch without a lock does not have, nor a file whose name is not a module's.
		let lockfile_path = key
			.options
			.lock
			.is_some()
			.then(|| lockfile_path(&key.path))
			.flatten();

		// Create the channel.
		let (sender, receiver) = tokio::sync::mpsc::channel::<Message>(config.channel_capacity);

		// Create the state.
		let time_to_live = config.time_to_live;
		let timeout_task = Self::spawn_timeout_task(&clock, time_to_live, &expire);
		let state = State {
			base_version: 0,

			changed_paths: HashSet::default(),

			disk_lock: DiskLock::Known(lock.clone()),

			events: 0,

			graph: Graph::default(),

			#[cfg(target_os = "macos")]
			id: id.clone(),

			ignore: key.options.ignore,

			index: tokio::sync::watch::channel(None).1,

			lock,

			lock_write: None,

			lockfile_path,

			overflowed: Arc::new(AtomicBool::new(false)),

			removed_paths: HashSet::default(),

			root: key.path.clone(),

			#[cfg(target_os = "macos")]
			scan: matches!(config.barrier, tangram_server_config::WatchBarrier::Scan),

			#[cfg(target_os = "macos")]
			sender: sender.clone(),

			#[cfg(target_os = "macos")]
			sentinel_dir,

			solutions,

			timeout_task: Some(timeout_task),

			version: 0,

			#[cfg(any(target_os = "linux", target_os = "macos"))]
			watcher: None,
		};
		let state = StateLock {
			cancelled_lock_writes: Arc::new(std::sync::Mutex::new(Vec::new())),
			state: Arc::new(Mutex::new(state)),
		};

		// Clean the graph and watch its paths.
		Self::with_state(&state, move |state| {
			graph.clean(&state.root, next);
			state.graph = graph;
			#[cfg(target_os = "linux")]
			state.create_watcher()?;
			state.watch_paths(next);
			Ok::<_, tg::Error>(())
		})
		.await?;

		// Spawn the checkpoint task so holding a `watch.event` checkpoint does not block event processing or barriers.
		let (checkpoint_sender, checkpoint_task) = if let Some(checkpoint) = checkpoint {
			let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<PathBuf>();
			let task = Task::spawn(move |_| async move {
				while let Some(path) = receiver.recv().await {
					checkpoint(path).await;
				}
			});
			(Some(sender), Some(task))
		} else {
			(None, None)
		};

		// Spawn the task that applies the events.
		let task = Task::spawn({
			let state = state.clone();
			move |_| Self::task(state, receiver, checkpoint_sender)
		});

		let watch = Self {
			#[cfg(target_os = "macos")]
			barrier: config.barrier,
			checkpoint_task,
			clock,
			expire,
			id,
			key,
			sender,
			state,
			task,
			time_to_live,
		};

		Ok(watch)
	}

	async fn task(
		state: StateLock,
		mut receiver: tokio::sync::mpsc::Receiver<Message>,
		checkpoint_sender: Option<tokio::sync::mpsc::UnboundedSender<PathBuf>>,
	) {
		// Get the inotify descriptor, which lives as long as the watch.
		#[cfg(target_os = "linux")]
		let mut fd = state
			.lock()
			.await
			.watcher
			.as_ref()
			.map(crate::linux::Watcher::fd);
		#[cfg(target_os = "linux")]
		let mut buffer = vec![0u8; 65536];

		loop {
			// Wait for a message, or on Linux for events to read.
			#[cfg(target_os = "linux")]
			let message = {
				let read = async {
					match &fd {
						Some(fd) => crate::linux::Watcher::read(fd, &mut buffer)
							.await
							.map(|size| buffer[..size].to_vec()),
						None => std::future::pending().await,
					}
				};
				let input = tokio::select! {
					message = receiver.recv() => futures::future::Either::Left(message),
					result = read => futures::future::Either::Right(result),
				};
				match input {
					futures::future::Either::Left(message) => message,
					futures::future::Either::Right(result) => {
						// Stop reading if the descriptor cannot be read.
						if !Self::read(&state, checkpoint_sender.clone(), result).await {
							fd.take();
						}
						continue;
					},
				}
			};
			#[cfg(not(target_os = "linux"))]
			let message = receiver.recv().await;
			let Some(message) = message else {
				break;
			};

			// Collect the messages that are ready, up to a limit, to apply them together.
			let mut messages = vec![message];
			while messages.len() < MAX_MESSAGES {
				let Ok(message) = receiver.try_recv() else {
					break;
				};
				messages.push(message);
			}

			// Apply the messages.
			let checkpoint_sender = checkpoint_sender.clone();
			Self::with_state(&state, move |state| {
				for message in messages {
					match message {
						Message::Barrier(sender) => {
							let paths = state.barrier();
							State::checkpoint(checkpoint_sender.as_ref(), paths);
							sender.send(state.events).ok();
						},
						Message::Event { event, sender } => {
							state.events += 1;
							let paths = state.apply_event(&event, sender.is_some());

							// Notify any tasks waiting that the message has been received.
							if let Some(sender) = sender {
								sender.send(()).ok();
							}

							// Pass the checkpoint for each changed path, after the watch has applied the event.
							State::checkpoint(checkpoint_sender.as_ref(), paths);
						},
					}
				}
			})
			.await;
		}
	}

	#[cfg(target_os = "linux")]
	async fn read(
		state: &StateLock,
		checkpoint_sender: Option<tokio::sync::mpsc::UnboundedSender<PathBuf>>,
		result: std::io::Result<Vec<u8>>,
	) -> bool {
		Self::with_state(state, move |state| {
			// Discard the graph and drop the watcher if the inotify descriptor cannot be read, so that every later checkin reads every path.
			let bytes = match result {
				Ok(bytes) if !bytes.is_empty() => bytes,
				Ok(_) => {
					tracing::error!("the inotify descriptor was closed");
					state.reset();
					state.watcher.take();
					return false;
				},
				Err(error) => {
					tracing::error!(%error, "failed to read from the inotify descriptor");
					state.reset();
					state.watcher.take();
					return false;
				},
			};

			// Apply the events.
			let Some(watcher) = state.watcher.as_mut() else {
				return true;
			};
			for event in watcher.events(&bytes) {
				let paths = state.apply_event(&event, false);
				State::checkpoint(checkpoint_sender.as_ref(), paths);
			}

			true
		})
		.await
	}

	pub async fn invalidate_objects(&self, objects: &[tg::object::Id]) {
		let state = self.state.lock().await;
		if !objects.iter().any(|id| state.graph.ids.contains_key(id)) {
			return;
		}
		Self::with_guard(state, State::reset).await;
	}

	#[must_use]
	pub fn data(&self) -> tg::watch::Data {
		tg::watch::Data {
			id: self.id.clone(),
			options: self.key.options.clone(),
			path: self.key.path.clone(),
		}
	}

	#[must_use]
	pub fn id(&self) -> &tg::watch::Id {
		&self.id
	}

	#[must_use]
	pub fn key(&self) -> &Key {
		&self.key
	}

	#[must_use]
	pub fn principal(&self) -> &tg::Principal {
		&self.key.principal
	}

	#[must_use]
	pub fn sender(&self) -> tokio::sync::mpsc::Sender<Message> {
		self.sender.clone()
	}

	pub async fn lock(&self) -> OwnedMutexGuard<State> {
		self.state.lock().await
	}

	pub async fn is_current(&self, graph: &Graph, version: u64) -> bool {
		// Answer without accessing the filesystem if a lock write is in progress or the watch has not changed.
		let state = self.state.lock().await;
		if state.lock_write.is_some() {
			return false;
		}
		if state.version == version {
			return true;
		}

		// Otherwise, determine if the changed paths are unchanged.
		let graph = graph.clone();
		let (_, current) =
			Self::with_guard(state, move |state| state.is_current(&graph, version)).await;
		current
	}

	pub async fn begin_lock_write(&self, graph: &Graph, version: u64) -> Option<LockWrite> {
		let cancelled_lock_writes = self.state.cancelled_lock_writes.clone();
		let graph = graph.clone();
		self.with(move |state| {
			if state.lock_write.is_some() || !state.is_current(&graph, version) {
				return None;
			}
			let version = state.version;
			state.lock_write = Some(version);

			// Create the guard here, so that the lock write is cancelled even if this call is cancelled. A dropped guard records its cancellation, which is applied when the state is next locked.
			let lock_write = LockWrite::new(version, move || {
				cancelled_lock_writes.lock().unwrap().push(version);
			});

			Some(lock_write)
		})
		.await
	}

	pub fn get(&self) -> impl Future<Output = tg::Result<Snapshot>> + Send + use<> {
		#[cfg(target_os = "macos")]
		let barrier = self.barrier.clone();
		let id = self.id.clone();
		let sender = self.sender.clone();
		let state = self.state.clone();
		async move {
			// Wait until every filesystem event from writes prior to this checkin has been applied.
			#[cfg(target_os = "macos")]
			Self::barrier_darwin(&barrier, &state, &sender).await;
			#[cfg(not(target_os = "macos"))]
			Self::apply_delivered_events(&sender).await;

			loop {
				// Get the result of enqueueing the index writes of the checkin that created the current version.
				let mut index = state.lock().await.index.clone();

				// Wait until an indexer accepts the index writes, without holding the state.
				let result = index
					.wait_for(Option::is_some)
					.await
					.map(|result| result.clone().unwrap())
					.map_err(|_| tg::error!("the watch's checkin was not indexed"))
					.and_then(|result| result);

				// Create the snapshot, and try again if a checkin updated the watch in the meantime.
				let state = state.lock().await;
				if !state.index.same_channel(&index) {
					continue;
				}
				result?;
				let snapshot = Snapshot {
					graph: state.graph.clone(),
					id: id.clone(),
					lock: state.lock.clone(),
					solutions: state.solutions.clone(),
					version: state.version,
				};

				return Ok(snapshot);
			}
		}
	}

	#[cfg(target_os = "macos")]
	async fn barrier_darwin(
		barrier: &tangram_server_config::WatchBarrier,
		state: &StateLock,
		sender: &tokio::sync::mpsc::Sender<Message>,
	) {
		// With the scan barrier, the task scans the watched paths when it applies the delivered events.
		let sentinel = match barrier {
			tangram_server_config::WatchBarrier::Scan => {
				Self::apply_delivered_events(sender).await;
				return;
			},
			tangram_server_config::WatchBarrier::Sentinel(sentinel) => sentinel,
		};

		// Wait until the watcher has delivered the event for a sentinel, and reset the watch if it cannot.
		let handle = state
			.lock()
			.await
			.watcher
			.as_ref()
			.map(crate::darwin::Watcher::barrier_handle);
		let Some(handle) = handle else {
			return;
		};
		if !handle.same_volume() {
			Self::with_state(state, State::reset).await;
			return;
		}
		if let Err(error) = handle.wait().await {
			tracing::warn!(%error, "watch barrier failed; resetting watch");
			Self::with_state(state, State::reset).await;
			return;
		}

		// Apply the delivered events, and then wait until no event is delivered for the settle period, because FSEvents may deliver the event for an earlier write after the event for the sentinel.
		let deadline = tokio::time::Instant::now() + SETTLE_TIMEOUT;
		let mut events = Self::apply_delivered_events(sender).await;
		while !sentinel.settle.is_zero() && tokio::time::Instant::now() < deadline {
			tokio::time::sleep(sentinel.settle).await;
			let settled = Self::apply_delivered_events(sender).await;
			if settled == events {
				break;
			}
			events = settled;
		}
	}

	async fn apply_delivered_events(sender: &tokio::sync::mpsc::Sender<Message>) -> Option<u64> {
		// Wait until the task has applied every event that was delivered, and get the number of events that it has applied.
		let (barrier_sender, barrier_receiver) = tokio::sync::oneshot::channel();
		sender.send(Message::Barrier(barrier_sender)).await.ok()?;
		barrier_receiver.await.ok()
	}

	pub async fn update(&self, arg: UpdateArg<'_>) -> tg::Result<bool> {
		let UpdateArg {
			graph,
			index,
			lock,
			lock_write,
			next,
			solutions,
			version,
		} = arg;
		let lock_write_version = lock_write.as_ref().map(LockWrite::version);
		let version = lock_write_version.unwrap_or(version);

		// Update the state, which begins the index of the new version, so that no snapshot is created before an indexer accepts the update's index writes.
		let state = self.state.lock().await;
		let (mut state, sender) = Self::with_guard(state, move |state| {
			state.update(graph, lock, lock_write_version, next, solutions, version)
		})
		.await;

		// If the watch was not updated, then cancel the lock write.
		let Some(sender) = sender else {
			if let Some(lock_write) = lock_write {
				state.cancel_lock_write(lock_write.version());
				lock_write.finish();
			}
			return Ok(false);
		};

		// Reset the timeout task, and release the state.
		state.timeout_task.replace(Self::spawn_timeout_task(
			&self.clock,
			self.time_to_live,
			&self.expire,
		));
		drop(state);

		// Enqueue the index writes without holding the state, and send the result to the snapshots that wait for it.
		let result = index.await;
		sender.send_replace(Some(result.clone()));
		if let Some(lock_write) = lock_write {
			lock_write.finish();
		}
		result?;

		Ok(true)
	}

	pub async fn reset_timeout(&self) {
		let timeout = Self::spawn_timeout_task(&self.clock, self.time_to_live, &self.expire);
		self.state.lock().await.timeout_task.replace(timeout);
	}

	fn spawn_timeout_task(clock: &Clock, time_to_live: Duration, expire: &Expire) -> Task<()> {
		Task::spawn({
			let clock = clock.clone();
			let expire = expire.clone();
			async move |_stop| {
				// Wait for the ttl to expire.
				clock.sleep(time_to_live).await;

				// Expire the watch.
				expire().await;
			}
		})
	}

	async fn with<T>(&self, f: impl FnOnce(&mut State) -> T + Send + 'static) -> T
	where
		T: Send + 'static,
	{
		Self::with_state(&self.state, f).await
	}

	async fn with_state<T>(state: &StateLock, f: impl FnOnce(&mut State) -> T + Send + 'static) -> T
	where
		T: Send + 'static,
	{
		let state = state.lock().await;
		let (_, output) = Self::with_guard(state, f).await;
		output
	}

	async fn with_guard<T>(
		mut state: OwnedMutexGuard<State>,
		f: impl FnOnce(&mut State) -> T + Send + 'static,
	) -> (OwnedMutexGuard<State>, T)
	where
		T: Send + 'static,
	{
		// Run the function with the locked state on a blocking thread, because it may access the filesystem.
		let result = tokio::task::spawn_blocking(move || {
			let output = f(&mut state);
			(state, output)
		})
		.await;
		match result {
			Ok(output) => output,
			Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
			Err(_) => std::future::pending().await,
		}
	}
}

impl StateLock {
	async fn lock(&self) -> OwnedMutexGuard<State> {
		let mut state = self.state.clone().lock_owned().await;

		// Apply the cancellations of the lock writes whose guards were dropped.
		let versions = std::mem::take(&mut *self.cancelled_lock_writes.lock().unwrap());
		for version in versions {
			state.cancel_lock_write(version);
		}

		state
	}
}

impl State {
	fn is_current(&self, graph: &Graph, version: u64) -> bool {
		if self.version == version {
			return true;
		}
		if version < self.base_version || version > self.version {
			return false;
		}

		self.changed_paths
			.iter()
			.all(|path| path_unchanged(graph, path))
	}

	fn cancel_lock_write(&mut self, version: u64) {
		if self.lock_write != Some(version) {
			return;
		}
		self.disk_lock = DiskLock::Unknown;
		self.lock.take();
		self.lock_write.take();
		self.version += 1;
		self.changed_paths.clear();
		self.base_version = self.version;
	}

	fn update(
		&mut self,
		mut graph: Graph,
		lock: Option<Arc<tg::graph::data::Leaf>>,
		lock_write: Option<u64>,
		next: usize,
		solutions: Solutions,
		version: u64,
	) -> Option<IndexSender> {
		// Verify that the checkin's snapshot is current.
		if self.lock_write != lock_write || !self.is_current(&graph, version) {
			return None;
		}
		let mut removed_paths = graph.clean(&self.root, next);

		// Update the state, and collect the paths that events removed from the graph. Begin the index, so that no snapshot is created until an indexer accepts this update's index writes.
		removed_paths.extend(self.removed_paths.drain());
		self.graph = graph;
		let sender = self.begin_index();
		self.changed_paths.clear();
		self.disk_lock = DiskLock::Known(lock.clone());
		self.lock = lock;
		self.lock_write.take();
		self.solutions = solutions;
		self.version += 1;
		self.base_version = self.version;

		// Update the watched paths.
		#[cfg(target_os = "linux")]
		self.unwatch_paths_linux(&removed_paths);
		#[cfg(not(target_os = "linux"))]
		let _ = removed_paths;
		self.watch_paths(next);

		Some(sender)
	}

	/// Begin the index of the current version, and return the sender for the result of enqueueing its index writes. A snapshot fails if the sender is dropped without a result.
	pub fn begin_index(&mut self) -> IndexSender {
		let (sender, receiver) = tokio::sync::watch::channel(None);
		self.index = receiver;
		sender
	}

	fn barrier(&mut self) -> Vec<PathBuf> {
		// Apply every event that the watcher has not yet delivered.
		#[cfg(target_os = "linux")]
		let paths = {
			let events = self
				.watcher
				.as_mut()
				.map_or_default(crate::linux::Watcher::drain);
			let mut paths = Vec::new();
			for event in &events {
				paths.extend(self.apply_event(event, false));
			}
			paths
		};
		#[cfg(target_os = "macos")]
		let paths = {
			let scan_pending = self
				.watcher
				.as_ref()
				.is_some_and(crate::darwin::Watcher::take_scan_pending);
			let events = if self.scan || scan_pending {
				self.scan()
			} else {
				Vec::new()
			};
			let mut paths = Vec::new();
			for event in &events {
				paths.extend(self.apply_event(event, true));
			}
			paths
		};
		#[cfg(not(any(target_os = "linux", target_os = "macos")))]
		let paths = Vec::new();

		// Discard the graph if the event channel overflowed, so that the next checkin reads every path.
		if self.overflowed.swap(false, Ordering::SeqCst) {
			self.reset();
		}

		paths
	}

	fn apply_event(&mut self, event: &Event, explicit: bool) -> Vec<PathBuf> {
		// Get the paths.
		let mut paths = Self::changes(event);
		let ignore_file_event = event.ignore_file
			|| (self.ignore
				&& event.paths.iter().any(|path| {
					path.file_name().is_some_and(|name| {
						name == std::ffi::OsStr::new(".gitignore")
							|| name == std::ffi::OsStr::new(".tangramignore")
					})
				}));
		let mut replaced_paths = Self::replacements(event).to_vec();
		if ignore_file_event {
			for path in &event.paths {
				if path.file_name().is_some_and(|name| {
					name == std::ffi::OsStr::new(".gitignore")
						|| name == std::ffi::OsStr::new(".tangramignore")
				}) && let Some(parent) = path.parent()
				{
					paths.insert(parent);
					replaced_paths.push(parent.to_owned());
				}
			}
		}
		let lockfile_path = self.lockfile_path.clone();
		let lockfile_changed = lockfile_path
			.as_ref()
			.is_some_and(|lockfile_path| paths.remove(lockfile_path.as_path()));
		let only_lockfile_changed = !event.paths.is_empty()
			&& event
				.paths
				.iter()
				.all(|path| lockfile_path.as_ref() == Some(path));
		if lockfile_changed
			&& only_lockfile_changed
			&& let Some(parent) = lockfile_path.as_ref().and_then(|path| path.parent())
		{
			paths.remove(parent);
		}
		let read_lock = lockfile_changed && self.lock_write.is_none();
		let lock = read_lock.then(|| try_read_lock(&self.root));

		// Discard the graph if the event channel overflowed or an event requires a full rescan.
		let overflowed = self.overflowed.swap(false, Ordering::SeqCst);
		let reset = overflowed || event.rescan;
		if reset {
			self.reset();
		}

		// Ignore APFS clonefile notifications on files whose on-disk metadata still matches the graph.
		let clone_noop = !reset
			&& !explicit
			&& event.cloned
			&& !event.paths.is_empty()
			&& event.paths.iter().all(|path| {
				self.graph
					.paths
					.get(path)
					.and_then(|index| self.graph.nodes.get(index))
					.is_some_and(|node| node.variant.is_file())
					&& path_unchanged(&self.graph, path)
			});
		if clone_noop {
			return Vec::new();
		}

		// With the scan barrier, ignore an event whose paths the graph already describes, because the scan applied the change before its event was delivered. A rename is never ignored, because no event reports a change made beneath a path while it is elsewhere.
		#[cfg(target_os = "macos")]
		let scanned = self.scan
			&& !reset
			&& !explicit
			&& !ignore_file_event
			&& !lockfile_changed
			&& event.kind != EventKind::Rename
			&& !event.paths.is_empty()
			&& Self::changes(event)
				.into_iter()
				.all(|path| path_unchanged(&self.graph, path));
		#[cfg(target_os = "macos")]
		if scanned {
			return Vec::new();
		}

		// Retain the graph's lock so the next checkin detects the change and rebuilds it.
		let mut lock_modified = false;
		let mut modified = false;
		if let Some(lock) = lock {
			match lock {
				Ok(lock) => {
					// Compare the lock with the lock that was last read, so that a second event for the same change is not another change.
					let lock = lock.map(Arc::new);
					let lock = DiskLock::Known(lock);
					if self.disk_lock != lock {
						self.disk_lock = lock;
						lock_modified = true;
						modified = true;
					}
				},
				Err(error) => {
					tracing::error!(%error, "failed to read the lock");
					lock_modified = true;
					modified = true;
				},
			}
		}

		// Update the nodes for the affected paths along with their ancestors.
		let only_root_event =
			event.paths.len() == 1 && event.paths[0].as_path() == self.root.as_path();
		let mut root_ignored = false;
		for path in paths {
			// Ignore delayed root notifications that match the metadata after the lock write.
			if !explicit
				&& !ignore_file_event
				&& (only_lockfile_changed || only_root_event)
				&& path == self.root.as_path()
				&& path_unchanged(&self.graph, path)
			{
				root_ignored = true;
				continue;
			}
			if self.removed_paths.contains(path) {
				modified = true;
			}
			if self.remove_path(path) {
				modified = true;
			}
		}

		// Remove the nodes beneath each created, renamed, or removed path, because no event reports a change made beneath a path while it is elsewhere, and the watcher stops watching the paths beneath it.
		for path in &replaced_paths {
			if root_ignored && path == &self.root {
				continue;
			}
			if self.remove_descendants(path) {
				modified = true;
			}
		}

		// Record the event and increment the version if the lock or any nodes changed.
		if modified {
			self.version += 1;
			if lock_modified {
				self.changed_paths.clear();
				self.base_version = self.version;
			} else {
				self.changed_paths.extend(
					event
						.paths
						.iter()
						.filter(|path| lockfile_path.as_ref() != Some(*path))
						.cloned(),
				);
			}
		}

		// Collect the paths that the event changed, including the root if the graph was discarded.
		let mut changed_paths = Vec::new();
		if reset {
			changed_paths.push(self.root.clone());
		}
		if modified {
			changed_paths.extend(event.paths.iter().cloned());
		}

		changed_paths
	}

	#[cfg(target_os = "macos")]
	fn scan(&self) -> Vec<Event> {
		// Create an event for each path whose metadata differs from the metadata that the graph recorded for it. A created or removed entry changes the metadata of its directory.
		let mut events = Vec::new();
		for node in self.graph.nodes.values() {
			let Some(path) = node.path.as_ref() else {
				continue;
			};
			let change = tangram_server_checkin_common::path_change(&self.graph, path);
			let kind = match change {
				tangram_server_checkin_common::PathChange::Modified => EventKind::Modify,
				tangram_server_checkin_common::PathChange::Removed => EventKind::Remove,
				tangram_server_checkin_common::PathChange::Replaced => EventKind::Rename,
				tangram_server_checkin_common::PathChange::Unchanged => continue,
			};
			tracing::trace!(path = %path.display(), ?kind, "scanned");
			events.push(Event::new(kind, vec![path.clone()]));

			// Create an event for an ignore file that was created in a directory, because it changes which paths beneath the directory are ignored.
			if !self.ignore || !node.variant.is_directory() {
				continue;
			}
			for name in [".gitignore", ".tangramignore"] {
				let path = path.join(name);
				if self.graph.paths.get(&path).is_none() && std::fs::symlink_metadata(&path).is_ok()
				{
					events.push(Event::new(EventKind::Create, vec![path]));
				}
			}
		}

		events
	}

	fn changes(event: &Event) -> HashSet<&Path, fnv::FnvBuildHasher> {
		let mut changes = HashSet::default();
		match event.kind {
			EventKind::Create | EventKind::Remove | EventKind::Rename => {
				for path in &event.paths {
					changes.insert(path.as_path());
					if let Some(parent) = path.parent() {
						changes.insert(parent);
					}
				}
			},
			EventKind::Any | EventKind::Modify => {
				changes.extend(event.paths.iter().map(PathBuf::as_path));
			},
		}
		changes
	}

	fn replacements(event: &Event) -> &[PathBuf] {
		match event.kind {
			EventKind::Create | EventKind::Remove | EventKind::Rename => &event.paths,
			EventKind::Any | EventKind::Modify => &[],
		}
	}

	fn checkpoint(
		sender: Option<&tokio::sync::mpsc::UnboundedSender<PathBuf>>,
		paths: Vec<PathBuf>,
	) {
		let Some(sender) = sender else {
			return;
		};
		for path in paths {
			sender.send(path).ok();
		}
	}

	fn watch_paths(&mut self, next: usize) {
		// Discard the graph if any of its paths is not watched, so that the next checkin reads every path.
		let next = match self.try_watch_paths(next) {
			Ok(next) => next,
			Err(error) => {
				tracing::warn!(%error, "failed to watch the paths");
				self.reset();
				return;
			},
		};

		// Remove the nodes for paths that changed after the checkin read them and before they were watched.
		self.remove_changed_paths(next);
	}

	fn try_watch_paths(&mut self, next: usize) -> tg::Result<usize> {
		#[cfg(target_os = "linux")]
		{
			let watcher = self
				.watcher
				.as_ref()
				.ok_or_else(|| tg::error!("the inotify descriptor was closed"))?;
			let next = if watcher.is_empty() { 0 } else { next };
			self.update_paths_linux(next)?;
			Ok(next)
		}
		#[cfg(target_os = "macos")]
		{
			let rebuilt = self.update_paths_darwin()?;
			let next = if rebuilt { 0 } else { next };
			Ok(next)
		}
		#[cfg(not(any(target_os = "linux", target_os = "macos")))]
		{
			Ok(next)
		}
	}

	fn remove_changed_paths(&mut self, next: usize) {
		#[cfg(target_os = "linux")]
		let store_path = {
			let store_path = self.root.join(".tangram/store");
			store_path.exists().then_some(store_path)
		};
		#[cfg(target_os = "linux")]
		let mut ignorer = self
			.ignore
			.then(tangram_server_checkin_common::create_ignorer);

		// Find the paths read by the checkin whose metadata (or directory entries on Linux) no longer matches the graph, because no event reports a change made before a path was watched.
		let paths = self
			.graph
			.nodes
			.range(next..)
			.filter_map(|(_, node)| {
				let path = node.path.as_ref()?;
				let unchanged = path_unchanged(&self.graph, path);
				#[cfg(target_os = "linux")]
				let unchanged = unchanged
					&& (!node.variant.is_directory()
						|| match &mut ignorer {
							Some(Ok(ignorer)) => {
								tangram_server_checkin_common::directory_unchanged_with_ignorer(
									&self.graph,
									path,
									&self.root,
									Some(ignorer),
									store_path.as_deref(),
								)
							},
							Some(Err(_)) => false,
							None => {
								tangram_server_checkin_common::directory_unchanged_with_ignorer(
									&self.graph,
									path,
									&self.root,
									None,
									store_path.as_deref(),
								)
							},
						});
				(!unchanged).then(|| path.clone())
			})
			.collect::<Vec<_>>();
		if paths.is_empty() {
			return;
		}

		// Remove the nodes and invalidate any checkins that read the paths before the change.
		for path in &paths {
			tracing::trace!(path = %path.display(), "changed before it was watched");
			self.remove_path(path);
		}
		self.version += 1;
		self.changed_paths.extend(paths);
	}

	fn remove_descendants(&mut self, path: &Path) -> bool {
		let mut removed = false;
		for path in self.graph.paths.descendants(path) {
			removed |= self.remove_path(&path);
		}
		removed
	}

	fn remove_path(&mut self, path: &Path) -> bool {
		// Get the path's node.
		let Some(index) = self.graph.paths.get(path).copied() else {
			return false;
		};

		// Remove the node along with its referrers and its children with no more referrers and no path.
		let mut queue = vec![index];
		let mut visited = HashSet::<usize, fnv::FnvBuildHasher>::default();
		while let Some(index) = queue.pop() {
			if !visited.insert(index) {
				continue;
			}

			// Remove the node.
			let node = *self.graph.nodes.remove(&index).unwrap();
			tracing::trace!(path = ?node.path, edge = ?node.edge, "removed");
			if let Some(artifact) = &node.artifact {
				self.graph.artifacts.remove(artifact).unwrap();
			}
			if let Some(id) = &node.id {
				self.graph.remove_id(index, id, node.permissions);
			}
			if let Some(path) = &node.path {
				self.graph.paths.remove(path).unwrap();
				self.removed_paths.insert(path.clone());
			}

			// Remove solutions that reference this node.
			self.solutions.remove_by_node(index);

			// Remove the node from its children's referrers and enqueue its children with no more referrers and no path.
			for child_index in node
				.children()
				.into_iter()
				.chain(node.object_children.iter().copied())
			{
				if let Some(child) = self.graph.nodes.get_mut(&child_index) {
					child.referrers.remove(&index);
					if child.referrers.is_empty() && child.path.is_none() {
						queue.push(child_index);
					}
				}
			}

			// Enqueue the node's referrers.
			for referrer in node.referrers {
				queue.push(referrer);
			}
		}

		true
	}

	#[cfg(any(target_os = "macos", test))]
	pub(crate) fn resend_after_overflow(
		overflowed: &AtomicBool,
		sender: &tokio::sync::mpsc::Sender<Message>,
		message: Message,
	) {
		// Retry after setting the flag so that either this message or a queued message makes the task observe the overflow.
		overflowed.store(true, Ordering::SeqCst);
		sender.try_send(message).ok();
	}

	fn reset(&mut self) {
		// Discard the graph and invalidate any checkins that are still using its previous version.
		self.removed_paths.clear();
		self.graph = Graph::default();
		self.changed_paths.clear();
		self.solutions = Solutions::default();
		self.version += 1;
		self.base_version = self.version;

		// Unwatch every path. On macOS, drop the watcher, which releases its resources, and replace its overflow flag, so that events it drops while it stops do not reset the watch again.
		#[cfg(target_os = "linux")]
		if let Some(watcher) = self.watcher.as_mut() {
			watcher.clear();
		}
		#[cfg(target_os = "macos")]
		self.watcher.take();
		self.overflowed = Arc::new(AtomicBool::new(false));
	}

	#[cfg(target_os = "linux")]
	fn create_watcher(&mut self) -> tg::Result<()> {
		// Create the inotify instance, which lives as long as the watch so that its task can wait on it.
		let watcher = crate::linux::Watcher::new()?;
		self.watcher.replace(watcher);
		Ok(())
	}

	#[cfg(target_os = "macos")]
	fn update_paths_darwin(&mut self) -> tg::Result<bool> {
		let roots = self
			.graph
			.paths
			.roots()
			.into_iter()
			.collect::<std::collections::BTreeSet<_>>();
		if roots.is_empty() {
			self.watcher.take();
			return Ok(false);
		}
		if self
			.watcher
			.as_ref()
			.is_some_and(|watcher| watcher.roots() == &roots)
		{
			return Ok(false);
		}

		// Rebuild only this watch's stream with the updated root set.
		self.watcher.take();
		let arg = crate::darwin::WatcherArg {
			id: self.id.clone(),
			ignore: self.ignore,
			lockfile_path: self.lockfile_path.clone(),
			overflowed: self.overflowed.clone(),
			root: self.root.clone(),
			roots,
			sender: self.sender.clone(),
			sentinel_dir: self.sentinel_dir.clone(),
		};
		let watcher = crate::darwin::Watcher::new(arg)?;
		self.watcher.replace(watcher);

		Ok(true)
	}

	#[cfg(target_os = "linux")]
	fn unwatch_paths_linux(&mut self, removed_paths: &HashSet<PathBuf, fnv::FnvBuildHasher>) {
		// Unwatch the removed paths that are no longer in the graph, including paths removed by invalidation.
		let Some(watcher) = self.watcher.as_mut() else {
			return;
		};
		for path in removed_paths {
			if self.graph.paths.get(path).is_some() {
				continue;
			}
			tracing::trace!(path = %path.display(), "unwatched");
			watcher.unwatch_path(path);
		}
	}

	#[cfg(target_os = "linux")]
	fn update_paths_linux(&mut self, next: usize) -> tg::Result<()> {
		let watcher = self.watcher.as_mut().unwrap();
		for (_, node) in self.graph.nodes.range(next..) {
			let Some(path) = &node.path else {
				continue;
			};
			let is_symlink = node
				.path_metadata
				.as_ref()
				.is_some_and(|metadata| metadata.file_type().is_symlink());
			let has_watched_parent = path
				.parent()
				.is_some_and(|parent| self.graph.paths.get(parent).is_some());
			if is_symlink && has_watched_parent {
				continue;
			}
			tracing::trace!(path = %path.display(), "watched");
			watcher.watch_path(path, is_symlink).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to watch the path"),
			)?;
		}

		Ok(())
	}
}
