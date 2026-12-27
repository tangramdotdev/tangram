use {
	self::sys::{
		fuse_attr, fuse_attr_out, fuse_entry_out, fuse_getxattr_out, fuse_in_header, fuse_init_out,
		fuse_open_in, fuse_open_out, fuse_out_header, fuse_read_in,
	},
	crate::{
		AttrsInner, Provider, Request as ProviderRequest, Response as ProviderResponse, Result,
	},
	bytes::Bytes,
	io_uring::{IoUring, opcode, types},
	num::ToPrimitive as _,
	rustix::{
		event::EventfdFlags,
		io::{Errno, FdFlags, IoSlice, IoSliceMut},
		ioctl,
		net::{
			AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags,
			SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketFlags, SocketType,
		},
	},
	std::{
		collections::{BTreeSet, HashMap, VecDeque},
		ffi::{CString, OsString},
		io::Error,
		mem::{MaybeUninit, size_of},
		ops::Deref,
		os::fd::{AsFd as _, AsRawFd as _, OwnedFd},
		os::unix::ffi::OsStringExt as _,
		os::unix::process::CommandExt as _,
		path::Path,
		sync::{
			Arc, Mutex,
			atomic::{AtomicBool, Ordering},
		},
		time::Duration,
	},
	sys::{FUSE_KERNEL_MINOR_VERSION, FUSE_KERNEL_VERSION, fuse_interrupt_in},
	tokio_util::sync::CancellationToken,
	zerocopy::{FromBytes as _, FromZeros as _, IntoBytes as _},
};

mod connection;
mod detach;
mod protocol;
mod read_write;
mod request;
mod ring;
mod session;
mod startup;
#[cfg(test)]
mod tests;

pub use detach::{BUFFER_RANGES, Detached};

pub mod sys;

const EXTERNAL_MOUNT_COMMIT: u8 = 2;
const EXTERNAL_MOUNT_PROBE: u8 = 0;
const EXTERNAL_MOUNT_PROBE_ERROR: u8 = 1;
const EXTERNAL_MOUNT_PROBE_READY: u8 = 0;
const EXTERNAL_MOUNT_REMOUNT: u8 = 1;
const FUSE_DEV_IOC_MAGIC: u8 = 229;
const FUSE_DEV_IOC_CLONE: rustix::ioctl::Opcode =
	rustix::ioctl::opcode::read::<u32>(FUSE_DEV_IOC_MAGIC, 0);
const FUSE_DEV_IOC_BACKING_OPEN: rustix::ioctl::Opcode =
	rustix::ioctl::opcode::write::<sys::fuse_backing_map>(FUSE_DEV_IOC_MAGIC, 1);
const FUSE_DEV_IOC_BACKING_CLOSE: rustix::ioctl::Opcode =
	rustix::ioctl::opcode::write::<u32>(FUSE_DEV_IOC_MAGIC, 2);
const S_IFDIR: u32 = 0o040_000;
const S_IFREG: u32 = 0o100_000;
const S_IFLNK: u32 = 0o120_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Options {
	pub allow_other: bool,

	pub io: Io,

	/// The maximum number of `io_uring` completions a worker processes in one batch.
	pub io_uring_completion_batch_size: usize,

	/// The maximum number of retired `io_uring` slots a worker retains before it fails.
	pub io_uring_max_retired_slots_per_worker: usize,

	/// The maximum number of `io_uring` slots per kernel queue.
	pub io_uring_max_slots_per_queue: usize,

	/// The maximum number of `io_uring` worker threads.
	pub io_uring_max_worker_count: usize,

	/// The total payload memory shared by the `io_uring` kernel queues.
	pub io_uring_payload_memory_budget: usize,

	/// The time to wait for the `io_uring` transport to start.
	pub io_uring_startup_timeout: Duration,

	/// The maximum size of a FUSE write and read payload.
	pub max_write: usize,

	/// The time to wait for a sandbox mount to answer the readiness probe.
	pub mount_ready_timeout: Duration,

	pub passthrough: Passthrough,

	/// The maximum number of concurrent asynchronous requests for the `ReadWrite` transport.
	pub read_write_async_concurrency: usize,

	/// The capacity of the asynchronous request queue for the `ReadWrite` transport.
	pub read_write_async_queue_depth: usize,

	/// The maximum number of reader threads for the `ReadWrite` transport.
	pub read_write_max_reader_count: usize,

	pub sqpoll: bool,

	/// The number of submission queue entries in the SQPOLL ring.
	pub sqpoll_entries: u32,

	/// The time the SQPOLL kernel thread waits idle before it sleeps.
	pub sqpoll_idle: Duration,
}

impl Options {
	pub fn validate(&self) -> Result<()> {
		let sizes = [
			(
				self.io_uring_completion_batch_size,
				"the io_uring completion batch size",
			),
			(
				self.io_uring_max_retired_slots_per_worker,
				"the maximum number of retired io_uring slots per worker",
			),
			(
				self.io_uring_max_slots_per_queue,
				"the maximum number of io_uring slots per queue",
			),
			(
				self.io_uring_max_worker_count,
				"the maximum number of io_uring workers",
			),
			(
				self.io_uring_payload_memory_budget,
				"the io_uring payload memory budget",
			),
			(self.max_write, "the maximum write size"),
			(
				self.read_write_async_concurrency,
				"the ReadWrite async concurrency",
			),
			(
				self.read_write_async_queue_depth,
				"the ReadWrite async queue depth",
			),
			(
				self.read_write_max_reader_count,
				"the maximum number of ReadWrite readers",
			),
		];
		for (value, name) in sizes {
			if value == 0 {
				return Err(Error::other(format!("{name} must be greater than zero")));
			}
		}
		let durations = [
			(
				self.io_uring_startup_timeout,
				"the io_uring startup timeout",
			),
			(self.mount_ready_timeout, "the mount ready timeout"),
		];
		for (value, name) in durations {
			if value.is_zero() {
				return Err(Error::other(format!("{name} must be greater than zero")));
			}
		}
		if self.sqpoll_entries == 0 {
			return Err(Error::other(
				"the number of SQPOLL entries must be greater than zero",
			));
		}
		Ok(())
	}
}

impl Default for Options {
	fn default() -> Self {
		Self {
			allow_other: false,
			io: Io::default(),
			io_uring_completion_batch_size: 64,
			io_uring_max_retired_slots_per_worker: 8,
			io_uring_max_slots_per_queue: 4,
			io_uring_max_worker_count: 8,
			io_uring_payload_memory_budget: 256 * 1024 * 1024,
			io_uring_startup_timeout: Duration::from_secs(5),
			max_write: 1024 * 1024,
			mount_ready_timeout: Duration::from_secs(5),
			passthrough: Passthrough::default(),
			read_write_async_concurrency: 64,
			read_write_async_queue_depth: 64,
			read_write_max_reader_count: 8,
			sqpoll: true,
			sqpoll_entries: 256,
			sqpoll_idle: Duration::from_secs(2),
		}
	}
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Io {
	#[default]
	Auto,
	IoUring,
	ReadWrite,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Passthrough {
	#[default]
	Auto,
	Disabled,
	Required,
}

pub struct Server<P>(Arc<State<P>>);

pub struct State<P> {
	active_requests: Mutex<HashMap<u64, CancellationToken>>,
	auto_unmount: bool,
	handoff: Option<detach::Handoff>,
	no_opendir_support: bool,
	options: Options,
	owner: Option<Owner>,
	passthrough_backings: Mutex<PassthroughBackings>,
	passthrough_enabled: bool,
	passthrough_permission_warning_emitted: AtomicBool,
	passthrough_required: bool,
	pending_response_resources: Mutex<HashMap<u64, ResponseResources>>,
	provider: P,
	task: Mutex<Option<tangram_futures::task::Shared<()>>>,
}

/// The workload's UID and GID in the sandbox's user namespace.
#[derive(Clone, Copy, Debug, Eq, PartialEq, deser::Deserialize, deser::Serialize)]
pub struct Owner {
	pub gid: u32,
	pub uid: u32,
}

#[derive(Default, deser::Deserialize, deser::Serialize)]
struct PassthroughBackings {
	handles: HashMap<u64, u64>,
	nodes: HashMap<u64, PassthroughBacking>,
}

#[derive(deser::Deserialize, deser::Serialize)]
struct PassthroughBacking {
	id: u32,
	references: u64,
}

#[derive(Clone, Debug)]
struct Request {
	data: RequestData,
	header: sys::fuse_in_header,
}

#[derive(Clone, Debug)]
struct PendingRequest {
	request: Request,
	slot: usize,
}

enum WorkerEvent {
	Failed { error: Error, worker: String },
	Ready,
}

enum Dispatch {
	Deferred,
	Ready(Result<Response>),
}

#[derive(Clone, Debug)]
enum RequestData {
	BatchForget(sys::fuse_batch_forget_in, Vec<sys::fuse_forget_one>),
	Destroy,
	Flush,
	Forget(sys::fuse_forget_in),
	GetAttr,
	GetXattr(sys::fuse_getxattr_in, CString),
	Init(sys::fuse_init_in),
	Interrupt(sys::fuse_interrupt_in),
	ListXattr(sys::fuse_getxattr_in),
	Lookup(CString),
	Open(sys::fuse_open_in),
	OpenDir(sys::fuse_open_in),
	Read(sys::fuse_read_in),
	ReadDir(sys::fuse_read_in),
	ReadDirPlus(sys::fuse_read_in),
	ReadLink,
	Release(sys::fuse_release_in),
	ReleaseDir(sys::fuse_release_in),
	Statfs,
	Statx(sys::fuse_statx_in),
	Unsupported(u32),
}

#[derive(Clone, Debug)]
enum Response {
	BatchForget,
	Destroy,
	Flush,
	Forget,
	GetAttr(sys::fuse_attr_out),
	GetXattr(Vec<u8>),
	Interrupt,
	ListXattr(Vec<u8>),
	Lookup(sys::fuse_entry_out),
	Open(sys::fuse_open_out),
	OpenDir(sys::fuse_open_out),
	Read(Bytes),
	ReadDir(Vec<u8>),
	ReadDirPlus { data: Vec<u8>, nodes: Vec<u64> },
	ReadLink(Bytes),
	Release,
	ReleaseDir,
	Statfs(sys::fuse_statfs_out),
	Statx(sys::fuse_statx_out),
}

#[derive(Debug)]
struct AsyncResponse {
	opcode: sys::fuse_opcode,
	result: Result<Response>,
	slot: usize,
	unique: u64,
}

#[derive(Default)]
struct ResponseResources {
	handle: Option<u64>,
	nodes: Vec<u64>,
}

struct AsyncRequestContext {
	async_notification_pending: Arc<AtomicBool>,
	eventfd: Arc<OwnedFd>,
	fd: Arc<OwnedFd>,
	request: Request,
	sender: crossbeam_channel::Sender<AsyncResponse>,
	slot: usize,
	token: CancellationToken,
	worker_event_sender: tokio::sync::mpsc::UnboundedSender<WorkerEvent>,
	worker_id: usize,
}

#[derive(Clone, Copy, Debug, deser::Deserialize, deser::Serialize)]
struct Features {
	no_opendir_support: bool,
	over_io_uring: bool,
	passthrough: bool,
}

#[derive(Clone, Copy, Debug)]
struct RequestLimits {
	max_pages: u16,
	max_write: u32,
	payload_size: usize,
	request_buffer_size: usize,
}

// The field order matches the FUSE protocol ABI.
#[repr(C)]
#[derive(Clone, Copy, Debug, zerocopy::FromBytes, zerocopy::Immutable, zerocopy::IntoBytes)]
struct FuseInitInV7p1 {
	major: u32,
	minor: u32,
}

// The field order matches the FUSE protocol ABI.
#[repr(C)]
#[derive(Clone, Copy, Debug, zerocopy::FromBytes, zerocopy::Immutable, zerocopy::IntoBytes)]
struct FuseInitInV7p6 {
	major: u32,
	minor: u32,
	max_readahead: u32,
	flags: u32,
}

// The field order matches the FUSE protocol ABI.
#[repr(C)]
#[derive(Clone, Copy, Debug, zerocopy::FromBytes, zerocopy::Immutable, zerocopy::IntoBytes)]
struct FuseDirentHeader {
	ino: u64,
	off: u64,
	namelen: u32,
	type_: u32,
}

// The field order matches the FUSE protocol ABI.
#[repr(C)]
#[derive(Clone, Copy, Debug, zerocopy::FromBytes, zerocopy::Immutable, zerocopy::IntoBytes)]
struct FuseDirentPlusHeader {
	entry_out: fuse_entry_out,
	dirent: FuseDirentHeader,
}

struct IoctlPointerInt<'a, const OPCODE: rustix::ioctl::Opcode, T> {
	value: &'a mut T,
}

pub fn mount_dev_fuse(sendfd: &OwnedFd, path: &Path, owner: Owner) -> std::io::Result<()> {
	loop {
		mount_dev_fuse_once(sendfd, path, owner)?;
		loop {
			match receive_mount_command(sendfd)? {
				EXTERNAL_MOUNT_COMMIT => return Ok(()),
				EXTERNAL_MOUNT_PROBE => {
					// Confirm that the server can service a request through the mounted filesystem.
					let result = std::fs::read_dir(path)
						.and_then(|mut entries| entries.next().transpose().map(|_| ()));
					let response = match result {
						Err(error) => {
							tracing::debug!(%error, "the FUSE mount readiness probe failed");
							EXTERNAL_MOUNT_PROBE_ERROR
						},
						Ok(()) => EXTERNAL_MOUNT_PROBE_READY,
					};

					// Report the result while retaining the control channel for a possible remount.
					let size = rustix::net::send(sendfd, &[response], SendFlags::NOSIGNAL)
						.map_err(Error::from)?;
					if size != 1 {
						return Err(Error::other(
							"failed to report the FUSE mount readiness probe result",
						));
					}
				},
				EXTERNAL_MOUNT_REMOUNT => {
					rustix::mount::unmount(path, rustix::mount::UnmountFlags::DETACH)?;
					break;
				},
				_ => return Err(Error::other("received an invalid FUSE mount command")),
			}
		}
	}
}

fn mount_dev_fuse_once(sendfd: &OwnedFd, path: &Path, owner: Owner) -> std::io::Result<()> {
	// Open the FUSE device.
	let fd: OwnedFd = std::fs::File::options()
		.read(true)
		.write(true)
		.open("/dev/fuse")?
		.into();

	// Mount the filesystem for every process in the mounting user namespace, which is the sandbox's, so that a workload can read it under any of the sandbox's identities, which the kernel confines to the namespace.
	let uid = rustix::process::getuid().as_raw();
	let gid = rustix::process::getgid().as_raw();
	let options = format!(
		"fd={},rootmode=40755,user_id={uid},group_id={gid},default_permissions,allow_other",
		fd.as_raw_fd(),
	);
	let options = CString::new(options).map_err(|_| Error::other("invalid mount options"))?;
	rustix::mount::mount(
		"/dev/fuse",
		path,
		"fuse",
		rustix::mount::MountFlags::RDONLY
			| rustix::mount::MountFlags::NOSUID
			| rustix::mount::MountFlags::NODEV,
		options.as_c_str(),
	)
	.map_err(Error::from)?;

	// Find the connection ID in the mount table. Statting the mountpoint instead would block until the server answers the init request, which it cannot do before it receives the descriptor.
	let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
	let connection_id = connection::parse_connection_id(&mountinfo, path)?;

	// Send the workload's IDs with the descriptor so the server reports store ownership in the mount's user namespace.
	let mut payload = [0u8; 16];
	payload[..8].copy_from_slice(&connection_id.to_le_bytes());
	payload[8..12].copy_from_slice(&owner.uid.to_le_bytes());
	payload[12..].copy_from_slice(&owner.gid.to_le_bytes());
	let iovecs = [IoSlice::new(&payload)];
	let fds = [fd.as_fd()];
	let mut cmsg_space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(1))];
	let mut cmsg_buffer = SendAncillaryBuffer::new(&mut cmsg_space);
	cmsg_buffer.push(SendAncillaryMessage::ScmRights(&fds));
	rustix::net::sendmsg(sendfd, &iovecs, &mut cmsg_buffer, SendFlags::NOSIGNAL)
		.map_err(Error::from)?;
	Ok(())
}

fn receive_mount_command(sendfd: &OwnedFd) -> std::io::Result<u8> {
	// Wait for a command from the server.
	let mut command = [0u8; 1];
	let size = loop {
		match rustix::io::read(sendfd, &mut command) {
			Err(Errno::INTR) => {},
			Err(error) => return Err(Error::from(error)),
			Ok(size) => break size,
		}
	};
	if size != 1 {
		return Err(Error::other(
			"the FUSE server stopped before committing the mount",
		));
	}

	Ok(command[0])
}

pub fn fusermount3(path: &Path, allow_other: bool) -> std::io::Result<OwnedFd> {
	// Create the helper control socket.
	let (fuse_commfd, recvfd) = rustix::net::socketpair(
		AddressFamily::UNIX,
		SocketType::STREAM,
		SocketFlags::CLOEXEC,
		None,
	)
	.map_err(Error::from)?;

	// Start the mount helper.
	let commfd_raw = fuse_commfd.as_raw_fd();
	let uid = rustix::process::getuid().as_raw();
	let gid = rustix::process::getgid().as_raw();
	let mut options = format!("rootmode=40755,user_id={uid},group_id={gid},default_permissions,ro");
	if allow_other {
		options.push_str(",allow_other");
	}
	// SAFETY: The pre_exec closure only calls async-signal-safe operations.
	let child = unsafe {
		std::process::Command::new("fusermount3")
			.args(["-o", &options, "--"])
			.arg(path)
			.env("_FUSE_COMMFD", commfd_raw.to_string())
			.stdin(std::process::Stdio::null())
			.stdout(std::process::Stdio::null())
			.stderr(std::process::Stdio::piped())
			.pre_exec(move || {
				// Clear CLOEXEC on the communication FD so fusermount3 inherits it.
				rustix::io::fcntl_setfd(&fuse_commfd, FdFlags::empty()).map_err(Error::from)?;
				Ok(())
			})
			.spawn()?
	};

	// Reap the mount helper and log its error output if it fails.
	std::thread::spawn(move || {
		if let Ok(output) = child.wait_with_output()
			&& !output.status.success()
		{
			let stderr = String::from_utf8_lossy(&output.stderr);
			tracing::error!(status = %output.status, stderr = %stderr.trim(), "the FUSE mount helper failed");
		}
	});

	Ok(recvfd)
}

impl<'a, const OPCODE: rustix::ioctl::Opcode, T> IoctlPointerInt<'a, OPCODE, T> {
	#[must_use]
	const fn new(value: &'a mut T) -> Self {
		Self { value }
	}
}

impl<P> Clone for Server<P> {
	fn clone(&self) -> Self {
		Self(self.0.clone())
	}
}

impl<P> Deref for Server<P> {
	type Target = State<P>;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

// SAFETY: The wrapper exposes a valid mutable pointer for the duration of each ioctl call. Its
// constructor is private so each call site must pair the pointer type with the kernel opcode.
unsafe impl<const OPCODE: rustix::ioctl::Opcode, T> ioctl::Ioctl
	for IoctlPointerInt<'_, OPCODE, T>
{
	type Output = i32;

	const IS_MUTATING: bool = true;

	fn opcode(&self) -> ioctl::Opcode {
		OPCODE
	}

	fn as_ptr(&mut self) -> *mut core::ffi::c_void {
		std::ptr::from_mut(self.value).cast()
	}

	unsafe fn output_from_ptr(
		out: ioctl::IoctlOutput,
		_ptr: *mut core::ffi::c_void,
	) -> rustix::io::Result<Self::Output> {
		Ok(out)
	}
}
