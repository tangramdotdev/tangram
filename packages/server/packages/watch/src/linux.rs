use {
	crate::{
		event::{Event, EventKind},
		watch::Inode,
	},
	std::{
		collections::{BTreeMap, HashMap, HashSet},
		ffi::{CStr, CString, OsStr},
		os::{
			fd::{AsRawFd as _, FromRawFd as _, OwnedFd},
			unix::{ffi::OsStrExt as _, fs::MetadataExt as _},
		},
		path::{Path, PathBuf},
		sync::Arc,
	},
	tangram_client::prelude::*,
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
	map: WatchMap,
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
	pub fn new() -> tg::Result<Self> {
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
		let map = WatchMap::default();

		Ok(Self { fd, map })
	}

	#[must_use]
	pub fn fd(&self) -> Arc<AsyncFd<OwnedFd>> {
		self.fd.clone()
	}

	#[must_use]
	pub fn is_empty(&self) -> bool {
		self.map.paths.is_empty()
	}

	pub fn watch_path(&mut self, path: &Path, is_symlink: bool) -> tg::Result<()> {
		// Stat the path without following symlinks to identify the inode.
		let metadata = std::fs::symlink_metadata(path)
			.map_err(|error| tg::error!(!error, "failed to get the metadata"))?;
		let inode = Inode {
			device: metadata.dev(),
			number: metadata.ino(),
		};

		// Keep the watch if the path is still the same inode, and otherwise remove it.
		if let Some(existing) = self.map.paths.get(path) {
			if existing.inode == inode {
				return Ok(());
			}
			let old_wd = existing.wd;
			self.map
				.remove_path_entry(path, old_wd, self.fd.as_raw_fd());
		}

		// Watch the path.
		let c_path = CString::new(path.as_os_str().as_bytes())
			.map_err(|error| tg::error!(!error, "the path contains an interior nul byte"))?;
		let mask = if is_symlink { SYMLINK_MASK } else { WATCH_MASK };
		// SAFETY: `self.fd` is a valid inotify fd and `c_path` is nul-terminated.
		let wd = unsafe { libc::inotify_add_watch(self.fd.as_raw_fd(), c_path.as_ptr(), mask) };
		if wd < 0 {
			let error = std::io::Error::last_os_error();
			return Err(tg::error!(!error, "failed to watch the path"));
		}

		// Record the watch.
		let entry = WatchEntry { inode, wd };
		self.map.paths.insert(path.to_owned(), entry);
		self.map
			.descriptors
			.entry(wd)
			.or_default()
			.insert(path.to_owned());

		Ok(())
	}

	pub fn unwatch_path(&mut self, path: &Path) {
		let Some(entry) = self.map.paths.get(path) else {
			return;
		};
		let wd = entry.wd;
		self.map.remove_path_entry(path, wd, self.fd.as_raw_fd());
	}

	pub fn clear(&mut self) {
		// Unwatch every path. Events that are already queued for them are ignored, because their descriptors are no longer known.
		for wd in std::mem::take(&mut self.map.descriptors).into_keys() {
			// SAFETY: `self.fd` is a valid inotify fd and `wd` was returned by `inotify_add_watch`.
			unsafe {
				libc::inotify_rm_watch(self.fd.as_raw_fd(), wd);
			}
		}
		self.map.paths.clear();
	}

	pub async fn read(fd: &AsyncFd<OwnedFd>, buffer: &mut [u8]) -> std::io::Result<usize> {
		loop {
			let mut guard = fd.readable().await?;
			let result = guard.try_io(|fd| Self::read_nonblocking(fd.as_raw_fd(), buffer));
			if let Ok(result) = result {
				return result;
			}
		}
	}

	pub fn drain(&mut self) -> Vec<Event> {
		// Get the size of the events that are queued now, so that events that arrive later do not prolong the drain.
		let raw_fd = self.fd.as_raw_fd();
		let mut size: libc::c_int = 0;
		// SAFETY: `raw_fd` is a valid inotify fd and `size` is writable.
		let result = unsafe { libc::ioctl(raw_fd, libc::FIONREAD, &raw mut size) };
		if result < 0 {
			let error = std::io::Error::last_os_error();
			tracing::error!(%error, "failed to get the size of the queued inotify events");
			return vec![Event::rescan(Vec::new())];
		}
		let mut remaining = usize::try_from(size).unwrap();

		// Read the events.
		let mut events = Vec::new();
		let mut buffer = [0u8; 4096];
		while remaining > 0 {
			match Self::read_nonblocking(raw_fd, &mut buffer) {
				Ok(0) => break,
				Ok(size) => {
					events.extend(self.events(&buffer[..size]));
					remaining = remaining.saturating_sub(size);
				},
				Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
				Err(error) => {
					tracing::error!(%error, "failed to read from the inotify descriptor");
					events.push(Event::rescan(Vec::new()));
					break;
				},
			}
		}

		events
	}

	pub fn events(&mut self, bytes: &[u8]) -> Vec<Event> {
		let mut events = Vec::new();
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
				events.push(Event::rescan(Vec::new()));
				continue;
			}
			if mask & libc::IN_IGNORED != 0 {
				if let Some(paths) = self.map.descriptors.remove(&raw.wd) {
					for path in paths {
						if self
							.map
							.paths
							.get(&path)
							.is_some_and(|entry| entry.wd == raw.wd)
						{
							self.map.paths.remove(&path);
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

			let Some(base_paths) = self.map.descriptors.get(&raw.wd) else {
				continue;
			};
			let event_paths = base_paths
				.iter()
				.map(|base| match &name {
					Some(name) if !name.is_empty() => base.join(name),
					_ => base.clone(),
				})
				.collect::<Vec<_>>();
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

			events.push(Event::new(kind, event_paths));
		}

		events
	}

	fn read_nonblocking(raw_fd: i32, buffer: &mut [u8]) -> std::io::Result<usize> {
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
			return Ok(usize::try_from(n).unwrap());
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
