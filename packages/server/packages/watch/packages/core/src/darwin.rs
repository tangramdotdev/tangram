use {
	crate::{Event, EventKind, Message, State},
	std::{
		collections::BTreeSet,
		ffi::{CStr, CString, OsStr, c_char, c_void},
		path::{Path, PathBuf},
		sync::{Arc, atomic::AtomicBool},
	},
	tangram_client::prelude::*,
	tangram_ignore::Ignorer,
};

type CFAllocatorRef = *const c_void;
type CFArrayRef = *const c_void;
type CFStringRef = *const c_void;
type DispatchQueue = *mut c_void;
type FSEventStreamRef = *mut c_void;

type Callback =
	extern "C" fn(FSEventStreamRef, *mut c_void, usize, *mut c_void, *const u32, *const u64);

const CF_STRING_ENCODING_UTF8: u32 = 0x0800_0100;
const SINCE_NOW: u64 = u64::MAX;
const CREATE_FILE_EVENTS: u32 = 0x0000_0010;

const FLAG_MUST_SCAN_SUB_DIRS: u32 = 0x0000_0001;
const FLAG_USER_DROPPED: u32 = 0x0000_0002;
const FLAG_KERNEL_DROPPED: u32 = 0x0000_0004;
const FLAG_ROOT_CHANGED: u32 = 0x0000_0020;
const FLAG_MOUNT: u32 = 0x0000_0040;
const FLAG_UNMOUNT: u32 = 0x0000_0080;
const FLAG_ITEM_CREATED: u32 = 0x0000_0100;
const FLAG_ITEM_REMOVED: u32 = 0x0000_0200;
const FLAG_ITEM_INODE_META_MOD: u32 = 0x0000_0400;
const FLAG_ITEM_RENAMED: u32 = 0x0000_0800;
const FLAG_ITEM_MODIFIED: u32 = 0x0000_1000;
const FLAG_ITEM_FINDER_INFO_MOD: u32 = 0x0000_2000;
const FLAG_ITEM_CHANGE_OWNER: u32 = 0x0000_4000;
const FLAG_ITEM_XATTR_MOD: u32 = 0x0000_8000;
const FLAG_ITEM_IS_FILE: u32 = 0x0001_0000;
const FLAG_ITEM_IS_DIR: u32 = 0x0002_0000;
const FLAG_ITEM_CLONED: u32 = 0x0040_0000;

const RESCAN_MASK: u32 = FLAG_MUST_SCAN_SUB_DIRS
	| FLAG_USER_DROPPED
	| FLAG_KERNEL_DROPPED
	| FLAG_ROOT_CHANGED
	| FLAG_MOUNT
	| FLAG_UNMOUNT;

const MODIFY_MASK: u32 = FLAG_ITEM_MODIFIED
	| FLAG_ITEM_INODE_META_MOD
	| FLAG_ITEM_CHANGE_OWNER
	| FLAG_ITEM_XATTR_MOD
	| FLAG_ITEM_FINDER_INFO_MOD;

#[repr(C)]
struct FSEventStreamContext {
	version: isize,
	info: *mut c_void,
	retain: Option<extern "C" fn(*const c_void) -> *const c_void>,
	release: Option<extern "C" fn(*const c_void)>,
	copy_description: *const c_void,
}

#[repr(C)]
struct CFArrayCallBacks {
	_private: [u8; 0],
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
	static kCFTypeArrayCallBacks: CFArrayCallBacks;
	fn CFArrayCreate(
		allocator: CFAllocatorRef,
		values: *const *const c_void,
		num_values: isize,
		callbacks: *const CFArrayCallBacks,
	) -> CFArrayRef;
	fn CFRelease(cf: *const c_void);
	fn CFStringCreateWithCString(
		allocator: CFAllocatorRef,
		c_str: *const c_char,
		encoding: u32,
	) -> CFStringRef;
}

#[link(name = "CoreServices", kind = "framework")]
unsafe extern "C" {
	fn FSEventStreamCreate(
		allocator: CFAllocatorRef,
		callback: Callback,
		context: *const FSEventStreamContext,
		paths_to_watch: CFArrayRef,
		since_when: u64,
		latency: f64,
		flags: u32,
	) -> FSEventStreamRef;
	fn FSEventStreamInvalidate(stream: FSEventStreamRef);
	fn FSEventStreamRelease(stream: FSEventStreamRef);
	fn FSEventStreamSetDispatchQueue(stream: FSEventStreamRef, queue: DispatchQueue);
	fn FSEventStreamStart(stream: FSEventStreamRef) -> bool;
	fn FSEventStreamStop(stream: FSEventStreamRef);
}

unsafe extern "C" {
	fn dispatch_queue_create(label: *const c_char, attr: *const c_void) -> DispatchQueue;
	fn dispatch_release(object: *mut c_void);
}

pub struct Watcher {
	queue: DispatchQueue,
	roots: BTreeSet<PathBuf>,
	stream: FSEventStreamRef,
}

// SAFETY: `FSEventStreamRef` and `DispatchQueue` are thread-safe to stop, invalidate, and release from any thread.
unsafe impl Send for Watcher {}
unsafe impl Sync for Watcher {}

pub struct WatcherArg {
	pub ignore: bool,
	pub lockfile_path: Option<PathBuf>,
	pub overflowed: Arc<AtomicBool>,
	pub root: PathBuf,
	pub roots: BTreeSet<PathBuf>,
	pub sender: tokio::sync::mpsc::Sender<Message>,
}

struct CallbackState {
	ignorer: std::sync::Mutex<Option<Ignorer>>,
	lockfile_path: Option<PathBuf>,
	overflowed: Arc<AtomicBool>,
	root: PathBuf,
	sender: tokio::sync::mpsc::Sender<Message>,
	store_path: PathBuf,
}

impl Watcher {
	pub fn new(arg: WatcherArg) -> tg::Result<Self> {
		let WatcherArg {
			ignore,
			lockfile_path,
			overflowed,
			root,
			roots,
			sender,
		} = arg;

		if roots.is_empty() {
			return Err(tg::error!("cannot watch an empty path set"));
		}

		let ignorer = ignore
			.then(tangram_server_checkin_common::create_ignorer)
			.transpose()?;
		let store_path = root.join(".tangram/store");
		let callback_state = Arc::new(CallbackState {
			ignorer: std::sync::Mutex::new(ignorer),
			lockfile_path,
			overflowed,
			root,
			sender,
			store_path,
		});

		// Build the CoreFoundation array of paths to watch.
		let mut cf_strings = Vec::with_capacity(roots.len());
		for path in &roots {
			let c_str = CString::new(path.as_os_str().as_encoded_bytes()).map_err(
				|error| tg::error!(!error, path = %path.display(), "the path contains an interior nul byte"),
			)?;
			// SAFETY: `c_str` is a valid nul-terminated C string; CFStringCreateWithCString returns an owned CFStringRef or null.
			let cf_string = unsafe {
				CFStringCreateWithCString(std::ptr::null(), c_str.as_ptr(), CF_STRING_ENCODING_UTF8)
			};
			if cf_string.is_null() {
				for string in cf_strings {
					// SAFETY: Each pointer in `cf_strings` is a non-null owned CFStringRef.
					unsafe { CFRelease(string) };
				}
				return Err(
					tg::error!(path = %path.display(), "failed to create the CoreFoundation string"),
				);
			}
			cf_strings.push(cf_string);
		}
		// SAFETY: `cf_strings` holds valid CFStringRef pointers and `kCFTypeArrayCallBacks` retains them.
		let cf_array = unsafe {
			CFArrayCreate(
				std::ptr::null(),
				cf_strings.as_ptr(),
				isize::try_from(cf_strings.len()).unwrap(),
				&raw const kCFTypeArrayCallBacks,
			)
		};
		for string in cf_strings {
			// SAFETY: Each string is owned by us and now retained by `cf_array` (if non-null).
			unsafe { CFRelease(string) };
		}
		if cf_array.is_null() {
			return Err(tg::error!("failed to create the CoreFoundation array"));
		}

		// Create the FSEvent stream.
		let info = Arc::into_raw(callback_state).cast_mut().cast::<c_void>();
		let context = FSEventStreamContext {
			version: 0,
			info,
			retain: None,
			release: Some(release_context),
			copy_description: std::ptr::null(),
		};
		// SAFETY: `cf_array` is a valid CFArrayRef of CFStringRef; `context` transfers ownership of the `Arc` to the stream via `release_context`.
		let stream = unsafe {
			FSEventStreamCreate(
				std::ptr::null(),
				callback,
				&raw const context,
				cf_array,
				SINCE_NOW,
				0.0,
				CREATE_FILE_EVENTS,
			)
		};
		// SAFETY: `FSEventStreamCreate` retains `cf_array` internally if it succeeded.
		unsafe { CFRelease(cf_array) };
		if stream.is_null() {
			// SAFETY: `FSEventStreamCreate` failed so it will not call `release_context`; reclaim the `Arc`.
			unsafe { drop(Arc::from_raw(info.cast::<CallbackState>())) };
			return Err(tg::error!("failed to create the FSEvents stream"));
		}

		// Create a dedicated serial dispatch queue for this watch.
		let label = CString::new("tangram.watch").unwrap();
		// SAFETY: `label` is a valid nul-terminated C string; passing null attr creates a serial queue.
		let queue = unsafe { dispatch_queue_create(label.as_ptr(), std::ptr::null()) };
		if queue.is_null() {
			// SAFETY: `stream` is valid and has not been scheduled yet.
			unsafe { FSEventStreamRelease(stream) };
			return Err(tg::error!("failed to create the dispatch queue"));
		}

		// Schedule and start the stream.
		// SAFETY: `stream` and `queue` are both valid and non-null.
		unsafe {
			FSEventStreamSetDispatchQueue(stream, queue);
			if !FSEventStreamStart(stream) {
				FSEventStreamInvalidate(stream);
				FSEventStreamRelease(stream);
				dispatch_release(queue);
				return Err(tg::error!("failed to start watching the paths"));
			}
		}

		Ok(Self {
			queue,
			roots,
			stream,
		})
	}

	#[must_use]
	pub fn roots(&self) -> &BTreeSet<PathBuf> {
		&self.roots
	}
}

impl Drop for Watcher {
	fn drop(&mut self) {
		// SAFETY: `self.stream` and `self.queue` are valid and owned by `self`. Stopping and invalidating ensures no callbacks execute after `FSEventStreamInvalidate` returns.
		unsafe {
			FSEventStreamStop(self.stream);
			FSEventStreamInvalidate(self.stream);
			FSEventStreamRelease(self.stream);
			dispatch_release(self.queue);
		}
	}
}

extern "C" fn release_context(info: *const c_void) {
	// SAFETY: `info` was created with `Arc::into_raw` in `Watcher::new` and is released exactly once when the FSEvents stream is deallocated.
	unsafe {
		drop(Arc::from_raw(info.cast::<CallbackState>()));
	}
}

extern "C" fn callback(
	_stream: FSEventStreamRef,
	info: *mut c_void,
	num_events: usize,
	event_paths: *mut c_void,
	event_flags: *const u32,
	_event_ids: *const u64,
) {
	// SAFETY: `info` is valid for the lifetime of the stream, and `event_paths`/`event_flags` have `num_events` entries provided by CoreServices.
	let state = unsafe { &*info.cast::<CallbackState>() };
	let paths = event_paths.cast::<*const c_char>();
	for index in 0..num_events {
		// SAFETY: `index < num_events`.
		let path_ptr = unsafe { *paths.add(index) };
		let flags = unsafe { *event_flags.add(index) };
		if path_ptr.is_null() {
			continue;
		}
		// SAFETY: CoreServices guarantees each element is a nul-terminated UTF-8 path string.
		let path_bytes = unsafe { CStr::from_ptr(path_ptr) }.to_bytes();
		let Ok(path_str) = std::str::from_utf8(path_bytes) else {
			continue;
		};
		let path = PathBuf::from(path_str);
		handle_event(state, path, flags);
	}
}

fn handle_event(state: &CallbackState, path: PathBuf, flags: u32) {
	tracing::trace!(path = %path.display(), flags = format_args!("{flags:#x}"), "fsevent");

	// Handle dropped events or root/mount changes by requesting a rescan.
	if flags & RESCAN_MASK != 0 {
		let event = Event::rescan(vec![path]);
		send_event(state, event);
		return;
	}

	// Filter ignored paths and reload ignore rules when an ignore file changes.
	let mut ignorer = state.ignorer.lock().unwrap();
	if let Some(ignorer) = ignorer.as_mut() {
		let is_lockfile = state.lockfile_path.as_ref() == Some(&path);
		let is_store = path.starts_with(&state.store_path);
		let is_root = path == state.root;
		let is_ignore_file = path.file_name().is_some_and(|name| {
			name == OsStr::new(".gitignore") || name == OsStr::new(".tangramignore")
		});

		if is_ignore_file {
			let parent = path.parent().unwrap_or(Path::new("/"));
			let parent_ignored = if parent == state.root || !parent.starts_with(&state.root) {
				false
			} else {
				ignorer
					.matches_within(Some(&state.root), parent, Some(true))
					.unwrap_or(false)
			};
			if parent_ignored {
				return;
			}
			if let Err(error) = ignorer.invalidate(parent) {
				tracing::warn!(%error, path = %parent.display(), "failed to invalidate the ignorer");
				let event = Event::rescan(vec![state.root.clone()]);
				send_event(state, event);
				return;
			}
			let event = Event {
				cloned: false,
				ignore_file: true,
				kind: EventKind::Rename,
				paths: vec![parent.to_owned(), path],
				rescan: false,
			};
			send_event(state, event);
			return;
		}

		if !is_root && !is_lockfile && !is_store {
			let ignore_root = path
				.starts_with(&state.root)
				.then_some(state.root.as_path());
			let is_dir = Some(flags & FLAG_ITEM_IS_DIR != 0);
			if ignorer
				.matches_within(ignore_root, &path, is_dir)
				.unwrap_or(false)
			{
				return;
			}
		}
	}
	drop(ignorer);

	// Translate the FSEvents flags to an event kind.
	let kind = if flags & FLAG_ITEM_RENAMED != 0 {
		EventKind::Rename
	} else if flags & FLAG_ITEM_REMOVED != 0 {
		EventKind::Remove
	} else if flags & FLAG_ITEM_CREATED != 0 {
		EventKind::Create
	} else if flags & MODIFY_MASK != 0 {
		EventKind::Modify
	} else {
		// Ignore events that carry only `ITEM_CLONED` or non-content flags.
		return;
	};

	let cloned = (flags & FLAG_ITEM_CLONED != 0) && (flags & FLAG_ITEM_IS_FILE != 0);
	let event = Event {
		cloned,
		ignore_file: false,
		kind,
		paths: vec![path],
		rescan: false,
	};
	send_event(state, event);
}

fn send_event(state: &CallbackState, event: Event) {
	let message = Message {
		event,
		sender: None,
	};
	let result = state.sender.try_send(message);
	if let Err(tokio::sync::mpsc::error::TrySendError::Full(message)) = result {
		State::resend_after_overflow(&state.overflowed, &state.sender, message);
	}
}
