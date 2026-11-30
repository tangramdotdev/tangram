use {
	crate::event::{Event, EventKind},
	futures::future::BoxFuture,
	std::{
		collections::{BTreeSet, HashSet},
		os::unix::fs::MetadataExt as _,
		path::{Path, PathBuf},
		sync::{
			Arc, Mutex,
			atomic::{AtomicBool, Ordering},
		},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_futures::{task::Shared, task::Task},
	tangram_server_checkin_core::{Graph, Solutions, Variant, lockfile_path, try_read_lock},
	tangram_server_clock_core::Clock,
	tangram_server_core::watch::{Key, LockWriteGuard, Snapshot, UpdateArg},
};

pub type Checkpoint = Arc<dyn Fn(PathBuf) -> BoxFuture<'static, ()> + Send + Sync>;

pub type Expire = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

#[cfg(target_os = "macos")]
type PlatformWatcher = crate::darwin::Watcher;
#[cfg(target_os = "linux")]
type PlatformWatcher = crate::linux::Watcher;

pub struct Watch {
	#[expect(dead_code)]
	checkpoint_task: Option<Task<()>>,

	clock: Clock,

	expire: Expire,

	pub id: tg::watch::Id,

	pub key: Key,

	pub state: Arc<Mutex<State>>,

	#[expect(dead_code)]
	task: Task<()>,

	time_to_live: Duration,
}

pub struct NewArg<F> {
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

	pub spawn_index_task: F,
}

pub struct State {
	pub affected_paths: HashSet<PathBuf, fnv::FnvBuildHasher>,

	pub graph: Graph,

	#[cfg(target_os = "macos")]
	pub id: tg::watch::Id,

	pub ignore: bool,

	pub index_task: Shared<tg::Result<()>>,

	pub invalidated_paths: HashSet<PathBuf, fnv::FnvBuildHasher>,

	pub lock: Option<Arc<tg::graph::data::Leaf>>,

	#[cfg(target_os = "macos")]
	pub lockfile_path: Option<PathBuf>,

	pub overflowed: Arc<AtomicBool>,

	pub pending_lock_write_version: Option<u64>,

	pub revalidation_version: u64,

	pub root: PathBuf,

	pub sender: tokio::sync::mpsc::Sender<Message>,

	#[cfg(target_os = "macos")]
	pub sentinel_dir: PathBuf,

	pub solutions: Solutions,

	pub timeout_task: Option<Task<()>>,

	pub version: u64,

	#[cfg(any(target_os = "linux", target_os = "macos"))]
	pub watcher: Option<PlatformWatcher>,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Inode {
	pub device: u64,
	pub number: u64,
}

pub enum Message {
	Barrier(tokio::sync::oneshot::Sender<()>),
	Event {
		event: Event,
		sender: Option<tokio::sync::oneshot::Sender<()>>,
	},
}

#[must_use]
pub fn metadata_matches_disk(graph: &Graph, path: &Path) -> bool {
	State::graph_matches_path(graph, path)
}

#[must_use]
pub fn directory_matches_disk(
	graph: &Graph,
	path: &Path,
	root: &Path,
	ignore: bool,
	store_path: Option<&Path>,
) -> bool {
	let mut ignorer = if ignore {
		let Ok(ignorer) = tangram_server_checkin_common::create_ignorer() else {
			return false;
		};
		Some(ignorer)
	} else {
		None
	};
	directory_matches_disk_with_ignorer(graph, path, root, ignorer.as_mut(), store_path)
}

fn directory_matches_disk_with_ignorer(
	graph: &Graph,
	path: &Path,
	root: &Path,
	mut ignorer: Option<&mut tangram_ignore::Ignorer>,
	store_path: Option<&Path>,
) -> bool {
	let Some(index) = graph.paths.get(path) else {
		return false;
	};
	let Some(node) = graph.nodes.get(index) else {
		return false;
	};
	let Variant::Directory(directory) = &node.variant else {
		return false;
	};
	let Ok(read_dir) = std::fs::read_dir(path) else {
		return false;
	};
	let mut disk_entries = BTreeSet::new();
	for entry in read_dir {
		let Ok(entry) = entry else {
			return false;
		};
		let entry_path = entry.path();
		let is_store = store_path.is_some_and(|store_path| entry_path.starts_with(store_path));
		if !is_store && let Some(ignorer) = ignorer.as_deref_mut() {
			let Ok(metadata) = std::fs::symlink_metadata(&entry_path) else {
				return false;
			};
			let ignore_root = entry_path.starts_with(root).then_some(root);
			let Ok(ignored) = ignorer.matches(ignore_root, &entry_path, Some(metadata.is_dir()))
			else {
				return false;
			};
			if ignored {
				continue;
			}
		}
		let Ok(name) = entry.file_name().into_string() else {
			return false;
		};
		disk_entries.insert(name);
	}
	if disk_entries.len() != directory.entries.len() {
		return false;
	}
	disk_entries
		.iter()
		.all(|name| directory.entries.contains_key(name))
}

impl Watch {
	pub fn new<F>(key: Key, arg: NewArg<F>) -> Self
	where
		F: FnOnce() -> Shared<tg::Result<()>>,
	{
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
			spawn_index_task,
		} = arg;

		// Clean the graph.
		graph.clean(&key.path, next);

		// Get the path of the lockfile, which a watch without a lock does not have, nor a root whose lockfile path is the root itself.
		let lockfile_path = key
			.options
			.lock
			.is_some()
			.then(|| lockfile_path(&key.path))
			.filter(|lockfile_path| lockfile_path != &key.path);

		// Create the channel.
		let (sender, mut receiver) = tokio::sync::mpsc::channel::<Message>(config.channel_capacity);

		// Create the state.
		let index_task = spawn_index_task();
		let state = State {
			affected_paths: HashSet::default(),

			graph,

			#[cfg(target_os = "macos")]
			id: id.clone(),

			ignore: key.options.ignore,

			index_task,

			invalidated_paths: HashSet::default(),

			lock,

			#[cfg(target_os = "macos")]
			lockfile_path: lockfile_path.clone(),

			overflowed: Arc::new(AtomicBool::new(false)),

			pending_lock_write_version: None,

			revalidation_version: 0,

			root: key.path.clone(),

			sender,

			#[cfg(target_os = "macos")]
			sentinel_dir,

			solutions,

			timeout_task: None,

			version: 0,

			#[cfg(any(target_os = "linux", target_os = "macos"))]
			watcher: None,
		};
		let state = Arc::new(Mutex::new(state));

		// Watch the paths.
		state.lock().unwrap().watch_paths(next);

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

		// Spawn the task.
		let task = Task::spawn({
			let ignore = key.options.ignore;
			let lockfile_path = lockfile_path.clone();
			let state = state.clone();
			let root = key.path.clone();
			move |_| async move {
				while let Some(message) = receiver.recv().await {
					let (event, message_sender) = match message {
						Message::Barrier(sender) => {
							let mut state = state.lock().unwrap();
							if state.overflowed.swap(false, Ordering::SeqCst) {
								state.reset();
							}
							drop(state);
							sender.send(()).ok();
							continue;
						},
						Message::Event { event, sender } => (event, sender),
					};

					// Get the paths.
					let event_paths = event.paths.clone();
					let mut paths = Self::changes(&event);
					let ignore_file_event = event.ignore_file
						|| (ignore
							&& event.paths.iter().any(|path| {
								path.file_name().is_some_and(|name| {
									name == std::ffi::OsStr::new(".gitignore")
										|| name == std::ffi::OsStr::new(".tangramignore")
								})
							}));
					let mut replaced_paths = Self::replacements(&event).to_vec();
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
					let read_lock = lockfile_changed
						&& state.lock().unwrap().pending_lock_write_version.is_none();
					let lock = read_lock.then(|| try_read_lock(&root));

					// Apply the event to the state.
					let changed_paths = {
						// Lock the state.
						let mut state = state.lock().unwrap();

						// Discard the graph if the channel or the watcher dropped events, so that the next checkin reads every path.
						let overflowed = state.overflowed.swap(false, Ordering::SeqCst);
						let reset = overflowed || event.rescan;
						if reset {
							state.reset();
						}

						// Ignore APFS clonefile notifications on files whose on-disk metadata still matches the graph.
						let clone_noop = !reset
							&& message_sender.is_none()
							&& event.cloned
							&& !event.paths.is_empty()
							&& event.paths.iter().all(|path| {
								state
									.graph
									.paths
									.get(path)
									.and_then(|index| state.graph.nodes.get(index))
									.is_some_and(|node| node.variant.is_file())
									&& State::graph_matches_path(&state.graph, path)
							});

						if clone_noop {
							Vec::new()
						} else {
							// Retain the graph's lock so the next checkin detects the change and rebuilds it.
							let mut lock_modified = false;
							let mut modified = false;
							if state.pending_lock_write_version.is_none()
								&& let Some(lock) = lock
							{
								match lock {
									Ok(lock) => {
										let lock = lock.map(Arc::new);
										if state.lock != lock {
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
							let only_root_event = event.paths.len() == 1
								&& event.paths[0].as_path() == root.as_path();
							let mut root_ignored = false;
							for path in paths {
								// Ignore delayed root notifications that match the metadata after the lock write.
								if message_sender.is_none()
									&& !ignore_file_event
									&& (only_lockfile_changed || only_root_event)
									&& path == root.as_path()
									&& State::graph_matches_path(&state.graph, path)
								{
									root_ignored = true;
									continue;
								}
								if state.affected_paths.contains(path) {
									modified = true;
								}
								if state.remove_path(path) {
									modified = true;
								}
							}

							// Remove the nodes beneath each created, renamed, or removed path, because no event reports a change made beneath a path while it is elsewhere, and the watcher stops watching the paths beneath it.
							for path in &replaced_paths {
								if root_ignored && path == root.as_path() {
									continue;
								}
								if state.remove_descendants(path) {
									modified = true;
								}
							}

							// Record the event and increment the version if the lock or any nodes changed.
							if modified {
								state.version += 1;
								if lock_modified {
									state.invalidated_paths.clear();
									state.revalidation_version = state.version;
								} else {
									state.invalidated_paths.extend(
										event_paths
											.iter()
											.filter(|path| lockfile_path.as_ref() != Some(*path))
											.cloned(),
									);
								}
							}

							// Collect the paths that the event changed, including the root if the graph was discarded.
							let mut changed_paths = Vec::new();
							if reset {
								changed_paths.push(root.clone());
							}
							if modified {
								changed_paths.extend(event_paths);
							}

							changed_paths
						}
					};

					// Notify any tasks waiting that the message has been received.
					if let Some(sender) = message_sender {
						sender.send(()).ok();
					}

					// Pass the checkpoint for each changed path, after the watch has applied the event.
					if let Some(checkpoint_sender) = &checkpoint_sender {
						for path in changed_paths {
							checkpoint_sender.send(path).ok();
						}
					}
				}
			}
		});

		// Spawn the timeout task.
		let time_to_live = config.time_to_live;
		let timeout = Self::spawn_timeout_task(&clock, time_to_live, &expire);
		state.lock().unwrap().timeout_task.replace(timeout);

		Self {
			checkpoint_task,
			clock,
			expire,
			id,
			key,
			state,
			task,
			time_to_live,
		}
	}

	pub fn invalidate_objects(&self, objects: &[tg::object::Id]) {
		let mut state = self.state.lock().unwrap();
		if !objects.iter().any(|id| state.graph.ids.contains_key(id)) {
			return;
		}

		state.reset();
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
	pub fn can_reuse(&self, graph: &Graph, version: u64) -> bool {
		let state = self.state.lock().unwrap();
		state.pending_lock_write_version.is_none() && state.can_publish(graph, version)
	}

	#[must_use]
	pub fn try_reserve_lock_write(&self, graph: &Graph, version: u64) -> Option<LockWriteGuard> {
		let mut state = self.state.lock().unwrap();
		if state.pending_lock_write_version.is_some() || !state.can_publish(graph, version) {
			return None;
		}
		let version = state.version;
		state.pending_lock_write_version = Some(version);
		let state_arc = self.state.clone();
		let lock_write_guard = LockWriteGuard::new(version, move || {
			let mut state = state_arc.lock().unwrap();
			if state.pending_lock_write_version == Some(version) {
				state.lock.take();
				state.pending_lock_write_version.take();
				state.version += 1;
				state.invalidated_paths.clear();
				state.revalidation_version = state.version;
			}
		});

		Some(lock_write_guard)
	}

	pub fn get(&self) -> impl Future<Output = tg::Result<Snapshot>> + Send + use<> {
		let id = self.id.clone();
		let state = self.state.clone();
		async move {
			// Wait until every filesystem event from writes prior to this checkin has been applied.
			Self::barrier_inner(&state).await;

			loop {
				let (index_task, version) = {
					let state = state.lock().unwrap();
					(state.index_task.clone(), state.version)
				};
				let result = index_task
					.wait()
					.await
					.map_err(|error| tg::error!(!error, "the indexing task panicked"))
					.and_then(|result| result);
				let state = state.lock().unwrap();
				if state.version != version {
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

	async fn barrier_inner(state: &Arc<Mutex<State>>) {
		#[cfg(target_os = "macos")]
		{
			let (handle, sender) = {
				let state = state.lock().unwrap();
				(
					state
						.watcher
						.as_ref()
						.map(crate::darwin::Watcher::barrier_handle),
					state.sender.clone(),
				)
			};
			let Some(handle) = handle else {
				return;
			};
			if !handle.same_volume() {
				state.lock().unwrap().reset();
				return;
			}
			if let Err(error) = handle.wait().await {
				tracing::warn!(%error, "watch barrier failed; resetting watch");
				state.lock().unwrap().reset();
				return;
			}
			let (tx, rx) = tokio::sync::oneshot::channel();
			if sender.send(Message::Barrier(tx)).await.is_ok() {
				rx.await.ok();
			}
		}

		#[cfg(target_os = "linux")]
		{
			let (handle, sender) = {
				let state = state.lock().unwrap();
				(
					state
						.watcher
						.as_ref()
						.map(crate::linux::Watcher::drain_handle),
					state.sender.clone(),
				)
			};
			let Some(handle) = handle else {
				return;
			};
			handle.drain();
			let (tx, rx) = tokio::sync::oneshot::channel();
			if sender.send(Message::Barrier(tx)).await.is_ok() {
				rx.await.ok();
			}
		}

		#[cfg(not(any(target_os = "linux", target_os = "macos")))]
		{
			let _ = state;
		}
	}

	pub fn update(&self, arg: UpdateArg<'_>) -> bool {
		let UpdateArg {
			mut graph,
			lock,
			lock_write_guard,
			next,
			solutions,
			spawn_index_task,
			version,
		} = arg;
		let mut state = self.state.lock().unwrap();

		let version = lock_write_guard
			.as_ref()
			.map_or(version, LockWriteGuard::version);
		if !state.lock_write_guard_matches(lock_write_guard.as_ref())
			|| !state.can_publish(&graph, version)
		{
			drop(state);
			return false;
		}
		let mut removed_paths = graph.clean(&self.key.path, next);

		// Update the state, and collect the paths that invalidation removed from the graph.
		let index_task = spawn_index_task();
		removed_paths.extend(state.affected_paths.drain());
		state.graph = graph;
		state.index_task = index_task;
		state.invalidated_paths.clear();
		state.lock = lock;
		state.pending_lock_write_version.take();
		state.solutions = solutions;
		state.version += 1;
		state.revalidation_version = state.version;

		// Reset the timeout task.
		state.timeout_task.replace(Self::spawn_timeout_task(
			&self.clock,
			self.time_to_live,
			&self.expire,
		));

		// Update the watched paths.
		#[cfg(target_os = "linux")]
		state.unwatch_paths_linux(&removed_paths);
		state.watch_paths(next);
		if let Some(lock_write_guard) = lock_write_guard {
			lock_write_guard.commit();
		}

		true
	}

	pub fn reset_timeout(&self) {
		let timeout = Self::spawn_timeout_task(&self.clock, self.time_to_live, &self.expire);
		self.state.lock().unwrap().timeout_task.replace(timeout);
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
}

impl State {
	fn can_publish(&self, graph: &Graph, version: u64) -> bool {
		if self.version == version {
			return true;
		}
		if version < self.revalidation_version || version > self.version {
			return false;
		}

		self.invalidated_paths
			.iter()
			.all(|path| Self::graph_matches_path(graph, path))
	}

	fn graph_matches_path(graph: &Graph, path: &Path) -> bool {
		let graph_index = graph.paths.get(path);
		let graph_metadata = graph_index.and_then(|index| {
			graph
				.nodes
				.get(index)
				.and_then(|node| node.path_metadata.as_ref())
		});
		let path_metadata = std::fs::symlink_metadata(path);
		match (graph_metadata, path_metadata) {
			(Some(graph_metadata), Ok(path_metadata)) => {
				Self::metadata_matches(graph_metadata, &path_metadata)
			},
			(None, Err(error))
				if graph_index.is_none()
					&& matches!(
						error.kind(),
						std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
					) =>
			{
				true
			},
			_ => false,
		}
	}

	fn metadata_matches(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
		left.ctime() == right.ctime()
			&& left.ctime_nsec() == right.ctime_nsec()
			&& left.dev() == right.dev()
			&& left.gid() == right.gid()
			&& left.ino() == right.ino()
			&& left.len() == right.len()
			&& left.mode() == right.mode()
			&& left.mtime() == right.mtime()
			&& left.mtime_nsec() == right.mtime_nsec()
			&& left.nlink() == right.nlink()
			&& left.rdev() == right.rdev()
			&& left.uid() == right.uid()
	}

	fn lock_write_guard_matches(&self, lock_write_guard: Option<&LockWriteGuard>) -> bool {
		match (self.pending_lock_write_version, lock_write_guard) {
			(Some(version), Some(lock_write_guard)) => version == lock_write_guard.version(),
			(None, None) => true,
			_ => false,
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
			let next = if self.watcher.is_some() {
				next
			} else {
				let watcher = crate::linux::Watcher::new(
					self.root.clone(),
					self.sender.clone(),
					self.overflowed.clone(),
				)?;
				self.watcher.replace(watcher);
				0
			};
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
				let unchanged = Self::graph_matches_path(&self.graph, path);
				#[cfg(target_os = "linux")]
				let unchanged = unchanged
					&& (!node.variant.is_directory()
						|| match &mut ignorer {
							Some(Ok(ignorer)) => directory_matches_disk_with_ignorer(
								&self.graph,
								path,
								&self.root,
								Some(ignorer),
								store_path.as_deref(),
							),
							Some(Err(_)) => false,
							None => directory_matches_disk_with_ignorer(
								&self.graph,
								path,
								&self.root,
								None,
								store_path.as_deref(),
							),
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
		self.invalidated_paths.extend(paths);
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
				self.affected_paths.insert(path.clone());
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
		self.affected_paths.clear();
		self.graph = Graph::default();
		self.invalidated_paths.clear();
		self.solutions = Solutions::default();
		self.version += 1;
		self.revalidation_version = self.version;

		// Drop the watcher, which unwatches every path and releases its resources, and replace its overflow flag, so that events it drops while it stops do not reset the watch again.
		#[cfg(any(target_os = "linux", target_os = "macos"))]
		self.watcher.take();
		self.overflowed = Arc::new(AtomicBool::new(false));
	}

	#[cfg(target_os = "macos")]
	fn update_paths_darwin(&mut self) -> tg::Result<bool> {
		let roots = self
			.graph
			.paths
			.roots()
			.into_iter()
			.collect::<BTreeSet<_>>();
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
		let Some(watcher) = &self.watcher else {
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
		let watcher = self.watcher.as_ref().unwrap();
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
