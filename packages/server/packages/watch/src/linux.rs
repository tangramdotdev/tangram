use {
	crate::{
		event::{Event, EventKind},
		watch::{Inode, Message, State},
	},
	std::{
		collections::{BTreeMap, HashMap, HashSet},
		ffi::{CStr, CString, OsStr},
		os::{
			fd::{AsRawFd as _, FromRawFd as _, OwnedFd},
			unix::{ffi::OsStrExt as _, fs::MetadataExt as _},
		},
		path::{Path, PathBuf},
		sync::{Arc, Mutex, atomic::AtomicBool},
	},
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tokio::io::unix::AsyncFd,
};

const WATCH_MASK: u32 = libc::IN_MODIFY
	| libc::IN_ATTRIB
	| libc::IN_CLOSE_WRITE
	| libc::IN_MOVED_FROM
	| libc::IN_MOVED_TO
	| libc::IN_CREATE
	| libc::IN_DELETE
	| libc::IN_DELETE_SELF
	| libc::IN_MOVE_SELF
	| libc::IN_DONT_FOLLOW;

const SYMLINK_MASK: u32 =
	libc::IN_ATTRIB | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_DONT_FOLLOW;

pub struct Watcher {
	fd: Arc<AsyncFd<OwnedFd>>,

	map: Arc<Mutex<WatchMap>>,

	overflowed: Arc<AtomicBool>,

	read_lock: Arc<Mutex<()>>,

	root: PathBuf,

	sender: tokio::sync::mpsc::Sender<Message>,

	#[expect(dead_code)]
	task: Task<()>,
}

#[derive(Clone)]
pub struct DrainHandle {
	fd: Arc<AsyncFd<OwnedFd>>,
	map: Arc<Mutex<WatchMap>>,
	overflowed: Arc<AtomicBool>,
	read_lock: Arc<Mutex<()>>,
	root: PathBuf,
	sender: tokio::sync::mpsc::Sender<Message>,
}

#[derive(Default)]
struct WatchMap {
	descriptors: HashMap<i32, HashSet<PathBuf, fnv::FnvBuildHasher>, fnv::FnvBuildHasher>,
	paths: BTreeMap<PathBuf, WatchEntry>,
}

struct WatchEntry {
	inode: Inode,
	wd: i32,
}

impl Watcher {
	pub fn new(
		root: PathBuf,
		sender: tokio::sync::mpsc::Sender<Message>,
		overflowed: Arc<AtomicBool>,
	) -> tg::Result<Self> {
		// SAFETY: `inotify_init1` returns a new file descriptor or -1 on error.
		let raw_fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
		if raw_fd < 0 {
			let error = std::io::Error::last_os_error();
			return Err(tg::error!(!error, "failed to create the inotify instance"));
		}
		// SAFETY: `raw_fd` is a newly created valid owned file descriptor.
		let owned_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
		// SAFETY: `owned_fd` is an owned non-blocking inotify file descriptor that remains valid until the `AsyncFd` is dropped.
		let fd =
			unsafe { AsyncFd::register_with_interest(owned_fd, tokio::io::Interest::READABLE) }
				.map_err(|error| tg::error!(!error, "failed to register the inotify fd"))?;
		let fd = Arc::new(fd);
		let map = Arc::new(Mutex::new(WatchMap::default()));
		let read_lock = Arc::new(Mutex::new(()));

		// Spawn the background reader task.
		let task = Task::spawn({
			let fd = fd.clone();
			let map = map.clone();
			let overflowed = overflowed.clone();
			let read_lock = read_lock.clone();
			let root = root.clone();
			let sender = sender.clone();
			move |_stop| async move {
				Self::read_task(fd, map, read_lock, root, sender, overflowed).await;
			}
		});

		Ok(Self {
			fd,
			map,
			overflowed,
			read_lock,
			root,
			sender,
			task,
		})
	}

	#[must_use]
	pub fn drain_handle(&self) -> DrainHandle {
		DrainHandle {
			fd: self.fd.clone(),
			map: self.map.clone(),
			overflowed: self.overflowed.clone(),
			read_lock: self.read_lock.clone(),
			root: self.root.clone(),
			sender: self.sender.clone(),
		}
	}

	pub fn watch_path(&self, path: &Path, is_symlink: bool) -> tg::Result<()> {
		// Stat the path without following symlinks to identify the inode.
		let metadata = std::fs::symlink_metadata(path)
			.map_err(|error| tg::error!(!error, "failed to get the metadata"))?;
		let inode = Inode {
			device: metadata.dev(),
			number: metadata.ino(),
		};

		let mut map = self.map.lock().unwrap();
		if let Some(existing) = map.paths.get(path) {
			if existing.inode == inode {
				return Ok(());
			}
			let old_wd = existing.wd;
			map.remove_path_entry(path, old_wd, self.fd.as_raw_fd());
		}

		let c_path = CString::new(path.as_os_str().as_bytes())
			.map_err(|error| tg::error!(!error, "the path contains an interior nul byte"))?;
		let mask = if is_symlink { SYMLINK_MASK } else { WATCH_MASK };
		// SAFETY: `self.fd` is a valid inotify fd and `c_path` is nul-terminated.
		let wd = unsafe { libc::inotify_add_watch(self.fd.as_raw_fd(), c_path.as_ptr(), mask) };
		if wd < 0 {
			let error = std::io::Error::last_os_error();
			return Err(tg::error!(!error, "failed to watch the path"));
		}

		let entry = WatchEntry { inode, wd };
		map.paths.insert(path.to_owned(), entry);
		map.descriptors
			.entry(wd)
			.or_default()
			.insert(path.to_owned());

		Ok(())
	}

	pub fn unwatch_path(&self, path: &Path) {
		let mut map = self.map.lock().unwrap();
		let Some(entry) = map.paths.get(path) else {
			return;
		};
		let wd = entry.wd;
		map.remove_path_entry(path, wd, self.fd.as_raw_fd());
	}

	async fn read_task(
		fd: Arc<AsyncFd<OwnedFd>>,
		map: Arc<Mutex<WatchMap>>,
		read_lock: Arc<Mutex<()>>,
		root: PathBuf,
		sender: tokio::sync::mpsc::Sender<Message>,
		overflowed: Arc<AtomicBool>,
	) {
		loop {
			let Ok(mut guard) = fd.readable().await else {
				return;
			};
			let result = guard.try_io(|inner| {
				let _lock = read_lock.lock().unwrap();
				Self::drain_nonblocking(inner.as_raw_fd(), &map, &root, &sender, &overflowed)
			});
			match result {
				Ok(Ok(())) => return,
				Ok(Err(error)) => {
					tracing::error!(%error, "failed to read from the inotify descriptor");
					return;
				},
				Err(_would_block) => {},
			}
		}
	}

	fn drain_nonblocking(
		raw_fd: i32,
		map: &Mutex<WatchMap>,
		root: &Path,
		sender: &tokio::sync::mpsc::Sender<Message>,
		overflowed: &AtomicBool,
	) -> std::io::Result<()> {
		let mut buffer = [0u8; 4096];
		loop {
			// SAFETY: `raw_fd` is a valid non-blocking inotify fd and `buffer` is writable for `buffer.len()` bytes.
			let n = unsafe {
				libc::read(
					raw_fd,
					buffer.as_mut_ptr().cast::<libc::c_void>(),
					buffer.len(),
				)
			};
			if n < 0 {
				let error = std::io::Error::last_os_error();
				if error.kind() == std::io::ErrorKind::Interrupted {
					continue;
				}
				return Err(error);
			}
			if n == 0 {
				return Ok(());
			}
			let bytes = &buffer[..usize::try_from(n).unwrap()];
			Self::process_buffer(bytes, map, root, sender, overflowed);
		}
	}

	fn process_buffer(
		bytes: &[u8],
		map: &Mutex<WatchMap>,
		root: &Path,
		sender: &tokio::sync::mpsc::Sender<Message>,
		overflowed: &AtomicBool,
	) {
		let header_size = std::mem::size_of::<libc::inotify_event>();
		let mut offset = 0;
		while offset + header_size <= bytes.len() {
			// SAFETY: `offset + header_size <= bytes.len()` and `read_unaligned` handles arbitrary alignment.
			let raw = unsafe {
				bytes
					.as_ptr()
					.add(offset)
					.cast::<libc::inotify_event>()
					.read_unaligned()
			};
			let name_len = usize::try_from(raw.len).unwrap();
			let name_start = offset + header_size;
			let name_end = (name_start + name_len).min(bytes.len());
			offset = name_end;

			let mask = raw.mask;
			if mask & (libc::IN_Q_OVERFLOW | libc::IN_UNMOUNT) != 0 {
				let event = Event::rescan(vec![root.to_owned()]);
				Self::send_event(sender, overflowed, event);
				continue;
			}
			if mask & libc::IN_IGNORED != 0 {
				let mut map = map.lock().unwrap();
				if let Some(paths) = map.descriptors.remove(&raw.wd) {
					for path in paths {
						if map.paths.get(&path).is_some_and(|entry| entry.wd == raw.wd) {
							map.paths.remove(&path);
						}
					}
				}
				continue;
			}

			let name = if name_len > 0 && name_start < name_end {
				let name_slice = &bytes[name_start..name_end];
				CStr::from_bytes_until_nul(name_slice)
					.ok()
					.map(|c_str| OsStr::from_bytes(c_str.to_bytes()).to_owned())
			} else {
				None
			};

			let event_paths = {
				let map = map.lock().unwrap();
				let Some(base_paths) = map.descriptors.get(&raw.wd) else {
					continue;
				};
				base_paths
					.iter()
					.map(|base| match &name {
						Some(name) if !name.is_empty() => base.join(name),
						_ => base.clone(),
					})
					.collect::<Vec<_>>()
			};
			if event_paths.is_empty() {
				continue;
			}

			let kind = if mask & (libc::IN_MOVED_FROM | libc::IN_MOVED_TO | libc::IN_MOVE_SELF) != 0
			{
				EventKind::Rename
			} else if mask & (libc::IN_DELETE | libc::IN_DELETE_SELF) != 0 {
				EventKind::Remove
			} else if mask & libc::IN_CREATE != 0 {
				EventKind::Create
			} else if mask & (libc::IN_MODIFY | libc::IN_ATTRIB | libc::IN_CLOSE_WRITE) != 0 {
				EventKind::Modify
			} else {
				continue;
			};

			let event = Event::new(kind, event_paths);
			Self::send_event(sender, overflowed, event);
		}
	}

	fn send_event(
		sender: &tokio::sync::mpsc::Sender<Message>,
		overflowed: &AtomicBool,
		event: Event,
	) {
		let message = Message::Event {
			event,
			sender: None,
		};
		let result = sender.try_send(message);
		if let Err(tokio::sync::mpsc::error::TrySendError::Full(message)) = result {
			State::resend_after_overflow(overflowed, sender, message);
		}
	}
}

impl DrainHandle {
	pub fn drain(&self) {
		let _lock = self.read_lock.lock().unwrap();
		if let Err(error) = Watcher::drain_nonblocking(
			self.fd.as_raw_fd(),
			&self.map,
			&self.root,
			&self.sender,
			&self.overflowed,
		) && error.kind() != std::io::ErrorKind::WouldBlock
		{
			tracing::error!(%error, "failed to read from the inotify descriptor");
		}
	}
}

impl WatchMap {
	fn remove_path_entry(&mut self, path: &Path, wd: i32, fd: i32) {
		self.paths.remove(path);
		let should_rm = if let Some(paths) = self.descriptors.get_mut(&wd) {
			paths.remove(path);
			if paths.is_empty() {
				self.descriptors.remove(&wd);
				true
			} else {
				false
			}
		} else {
			false
		};
		if should_rm {
			// SAFETY: `fd` is a valid inotify fd and `wd` was returned by `inotify_add_watch`.
			unsafe {
				libc::inotify_rm_watch(fd, wd);
			}
		}
	}
}
