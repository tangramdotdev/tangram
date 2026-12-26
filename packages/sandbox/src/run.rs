use {
	rustix::net::{
		RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
		SendAncillaryMessage, SendFlags,
	},
	std::{
		io::{IoSlice, IoSliceMut, Read as _, Write as _},
		mem::{ManuallyDrop, MaybeUninit},
		os::{
			fd::{AsFd as _, AsRawFd as _, BorrowedFd, FromRawFd as _, IntoRawFd as _, OwnedFd},
			unix::{fs::OpenOptionsExt as _, net::UnixStream},
		},
		path::Path,
		process::ExitCode,
		time::Duration,
	},
	tangram_client::prelude::*,
	tokio::time::Instant,
};

#[cfg(target_os = "linux")]
mod spawn;

#[cfg(target_os = "linux")]
pub(crate) use self::spawn::{inherit_fd, resolv_conf, spawn, try_user_name};
pub use crate::command::Command;

#[cfg(target_os = "linux")]
pub type Bind = crate::mount::Bind;
#[cfg(target_os = "linux")]
pub type Mounts = crate::mount::Arg;
#[cfg(target_os = "linux")]
pub type Overlay = crate::mount::Overlay;

/// The maximum number of descriptors that a launch configuration sends.
const MAX_DESCRIPTORS: usize = 8;

/// Give a launcher that closes its configuration socket time to report its error and exit.
const EXIT_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Arg {
	pub backend: Backend,

	pub command: Command,

	#[deser(default)]
	#[serde(default)]
	pub options: Options,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "kebab-case", tag = "kind", deny_unknown_fields)]
#[serde(rename_all = "kebab-case", tag = "kind", deny_unknown_fields)]
pub enum Backend {
	#[cfg(target_os = "linux")]
	Builtin(crate::builtin::run::Arg),

	#[cfg(target_os = "linux")]
	Bubblewrap(crate::bubblewrap::run::Arg),

	#[cfg(target_os = "linux")]
	CloudHypervisor(crate::cloud_hypervisor::run::Arg),

	#[cfg(target_os = "linux")]
	Gvisor(crate::gvisor::run::Arg),

	#[cfg(target_os = "macos")]
	Seatbelt(crate::seatbelt::run::Arg),
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(default, deny_unknown_fields)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
	#[cfg(target_os = "linux")]
	pub affinity: Option<Vec<usize>>,

	#[cfg(target_os = "linux")]
	pub cgroup: Option<Cgroup>,

	#[cfg(target_os = "linux")]
	pub cgroup_delegate: bool,

	#[cfg(target_os = "linux")]
	pub cgroup_fd: Option<i32>,

	#[cfg(target_os = "linux")]
	pub cgroup_readonly: bool,

	#[cfg(target_os = "linux")]
	pub filesystem_fd: Option<i32>,

	#[cfg(target_os = "linux")]
	pub filesystem_path: Option<std::path::PathBuf>,

	#[cfg(target_os = "linux")]
	pub fuse_fd: Option<i32>,

	#[cfg(target_os = "linux")]
	pub fuse_path: Option<std::path::PathBuf>,

	#[cfg(target_os = "linux")]
	pub index: u64,

	#[cfg(target_os = "linux")]
	pub isolate_root: bool,

	#[cfg(target_os = "linux")]
	pub mount_mapping: Option<crate::MountMapping>,

	#[cfg(target_os = "linux")]
	pub mounts: Mounts,

	#[cfg(target_os = "linux")]
	pub network: Option<Network>,

	#[cfg(target_os = "linux")]
	pub nice: u8,

	#[cfg(target_os = "linux")]
	pub rlimit_nofile: Option<u64>,

	#[cfg(target_os = "linux")]
	pub user_namespace_fd: Option<i32>,
}

#[cfg(target_os = "linux")]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(default, deny_unknown_fields)]
#[serde(default, deny_unknown_fields)]
pub struct Cgroup {
	pub cpu: Option<u64>,
	pub memory: Option<u64>,
	pub memory_oom_group: bool,
	pub name: String,
	pub pids: Option<u64>,
}

#[cfg(target_os = "linux")]
#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Network {
	Host,
	Pasta {
		fd: i32,
	},
	Veth {
		fd: i32,
		gateway: std::net::Ipv4Addr,
		guest: std::net::Ipv4Addr,
		name: String,
	},
}

pub struct Config {
	task: std::thread::JoinHandle<std::io::Result<UnixStream>>,
}

pub struct Launcher {
	pub process: tokio::process::Child,
	pub(crate) stderr: Option<crate::stderr::Stderr>,
	pub(crate) stdin: UnixStream,
}

#[cfg(target_os = "linux")]
struct Prepared {
	_filesystem: Option<OwnedFd>,
	cgroup: Option<crate::cgroup::Cgroup>,
	cgroup_handle: Option<crate::cgroup::Handle>,
	root: Option<tangram_util::fs::Temp>,
	root_path: Option<std::path::PathBuf>,
	sources: crate::mount::Sources,
}

pub fn run(arg: Arg) -> tg::Result<ExitCode> {
	#[cfg(target_os = "linux")]
	{
		run_inner(arg, None)
	}

	#[cfg(target_os = "macos")]
	{
		// Validate the command before preparing the sandbox.
		arg.command.validate()?;

		let Backend::Seatbelt(backend) = arg.backend;
		let output = crate::seatbelt::run::run(&arg.command, &backend)?;

		Ok(ExitCode::from(output))
	}
}

/// Run the sandbox, continuing into the sandbox init in the sandbox's process instead of executing the init command, which requires the builtin backend and init.
#[cfg(target_os = "linux")]
pub fn run_in_process(arg: Arg, init: &crate::init::Arg) -> tg::Result<ExitCode> {
	let crate::init::Arg::Builtin(init) = init else {
		return Err(tg::error!(
			"running the sandbox init in process requires the builtin init"
		));
	};
	if !matches!(arg.backend, Backend::Builtin(_)) {
		return Err(tg::error!(
			"running the sandbox init in process requires the builtin backend"
		));
	}
	run_inner(arg, Some(init))
}

/// Configure a command to launch a sandbox with the configuration, which the command receives on its standard input, a socket over which the configuration's descriptors are sent, so that the command does not inherit them and can be spawned without forking. The descriptors must be open until this function returns. Spawn the command and send the configuration with `spawn_launcher`.
pub fn configure_command(command: &mut tokio::process::Command, arg: &Arg) -> tg::Result<Config> {
	// Serialize the configuration.
	let contents = deser_json::to_string(arg)
		.map(String::into_bytes)
		.map_err(|error| {
			tg::error!(
				!error,
				"failed to serialize the sandbox launch configuration"
			)
		})?;

	// Duplicate the descriptors, so that the configuration owns them until it sends them.
	let descriptors = arg
		.clone()
		.descriptors_mut()
		.into_iter()
		.map(|fd| {
			// SAFETY: The caller keeps the descriptor open until this function returns.
			let fd = unsafe { BorrowedFd::borrow_raw(*fd) };
			rustix::io::fcntl_dupfd_cloexec(fd, 3).map_err(|error| {
				tg::error!(
					!error,
					"failed to duplicate a sandbox launch configuration descriptor"
				)
			})
		})
		.collect::<tg::Result<Vec<_>>>()?;

	// Create the socket pair and pass one end as the command's standard input.
	let (host, guest) = UnixStream::pair()
		.map_err(|error| tg::error!(!error, "failed to create the sandbox configuration socket"))?;
	command
		.arg("sandbox")
		.arg("run")
		.stdin(std::process::Stdio::from(OwnedFd::from(guest)));

	// Start the configuration writer.
	let task = std::thread::Builder::new()
		.spawn(move || {
			send_config(&host, &contents, &descriptors)?;
			Ok(host)
		})
		.map_err(|error| tg::error!(!error, "failed to start the sandbox configuration writer"))?;
	let config = Config { task };

	Ok(config)
}

/// Spawn a configured launcher and send its configuration. On failure, collect its exit status and piped stderr within the remaining spawn deadline.
pub async fn spawn_launcher(
	mut command: tokio::process::Command,
	config: Config,
	deadline: Option<Instant>,
) -> tg::Result<Launcher> {
	// Spawn the launcher and drop the command, so that the command's copy of the configuration socket does not outlive the spawn.
	let mut process = command
		.spawn()
		.map_err(|error| tg::error!(!error, "failed to spawn the sandbox launcher"))?;
	drop(command);

	// Drain piped stderr while the launcher receives the configuration.
	let stderr = process.stderr.take().map(crate::stderr::Stderr::new);
	let error = match config.finish().await {
		Ok(stdin) => {
			return Ok(Launcher {
				process,
				stderr,
				stdin,
			});
		},
		Err(error) => error,
	};

	// Let the launcher finish reporting its failure before stopping it.
	let exit_deadline = Instant::now() + EXIT_TIMEOUT;
	let exit_deadline = deadline.map_or(exit_deadline, |deadline| deadline.min(exit_deadline));
	let status = match tokio::time::timeout_at(exit_deadline, process.wait()).await {
		Ok(Ok(status)) => status.to_string(),
		Ok(Err(error)) => format!("failed to wait for the launcher: {error}"),
		Err(_) => {
			process.start_kill().ok();
			"timed out waiting for the launcher to exit".to_owned()
		},
	};
	let error = if let Some(stderr) = stderr {
		let stderr = stderr.tail(deadline).await;
		tg::error!(
			!error,
			%status,
			%stderr,
			"the sandbox launcher failed to receive its configuration"
		)
	} else {
		tg::error!(
			!error,
			%status,
			"the sandbox launcher failed to receive its configuration"
		)
	};

	Err(error)
}

/// Receive a launch configuration and its descriptors on the standard input, which remains open for the sandbox server.
pub fn receive_config() -> tg::Result<Arg> {
	// SAFETY: The standard input is open for the life of the process.
	let socket = unsafe { BorrowedFd::borrow_raw(libc::STDIN_FILENO) };
	receive_config_from(socket)
}

pub fn write_config<T: serde::Serialize>(path: &Path, arg: &T) -> tg::Result<()> {
	// Serialize the configuration.
	let contents = serde_json::to_vec(arg).map_err(|error| {
		tg::error!(
			!error,
			"failed to serialize the sandbox launch configuration"
		)
	})?;

	// Create the file.
	let mut file = std::fs::OpenOptions::new()
		.create_new(true)
		.mode(0o600)
		.write(true)
		.open(path)
		.map_err(|error| {
			tg::error!(!error, path = %path.display(), "failed to create the sandbox launch configuration")
		})?;

	// Write the configuration.
	file.write_all(&contents).map_err(|error| {
		tg::error!(!error, path = %path.display(), "failed to write the sandbox launch configuration")
	})?;

	Ok(())
}

impl Arg {
	/// Get the descriptors that the configuration refers to, in the order in which they are sent.
	fn descriptors_mut(&mut self) -> Vec<&mut i32> {
		let mut descriptors = Vec::new();
		#[cfg(target_os = "linux")]
		{
			let options = &mut self.options;
			descriptors.extend(options.cgroup_fd.as_mut());
			descriptors.extend(options.filesystem_fd.as_mut());
			descriptors.extend(options.fuse_fd.as_mut());
			descriptors.extend(options.user_namespace_fd.as_mut());
			for bind in options
				.mounts
				.binds
				.iter_mut()
				.chain(&mut options.mounts.ro_binds)
			{
				descriptors.extend(bind.fd.as_mut());
			}
			if let Some(Network::Pasta { fd } | Network::Veth { fd, .. }) = &mut options.network {
				descriptors.push(fd);
			}
		}
		match &mut self.backend {
			#[cfg(target_os = "linux")]
			Backend::Builtin(_)
			| Backend::Bubblewrap(_)
			| Backend::CloudHypervisor(_)
			| Backend::Gvisor(_) => {},

			#[cfg(target_os = "macos")]
			Backend::Seatbelt(arg) => {
				descriptors.extend(arg.cleanup_fd.as_mut());
			},
		}
		descriptors
	}
}

impl Config {
	/// Wait for the configuration to be sent, and return the other end of the command's standard input.
	async fn finish(self) -> tg::Result<UnixStream> {
		let stream = tokio::task::spawn_blocking(move || self.task.join())
			.await
			.map_err(|error| tg::error!(!error, "the configuration task panicked"))?
			.map_err(|_| tg::error!("the sandbox configuration writer panicked"))?
			.map_err(|error| {
				tg::error!(!error, "failed to write the sandbox launch configuration")
			})?;
		Ok(stream)
	}
}

fn send_config(
	socket: &UnixStream,
	contents: &[u8],
	descriptors: &[OwnedFd],
) -> std::io::Result<()> {
	// Send the length of the configuration with the descriptors.
	let length = u64::try_from(contents.len()).unwrap().to_le_bytes();
	let iovecs = [IoSlice::new(&length)];
	let fds = descriptors.iter().map(|fd| fd.as_fd()).collect::<Vec<_>>();
	let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(MAX_DESCRIPTORS))];
	let mut control = SendAncillaryBuffer::new(&mut space);
	if !fds.is_empty() && !control.push(SendAncillaryMessage::ScmRights(&fds)) {
		return Err(std::io::Error::other(
			"too many sandbox launch configuration descriptors",
		));
	}
	let sent = rustix::net::sendmsg(socket, &iovecs, &mut control, SendFlags::empty())?;
	let mut writer = socket;
	writer.write_all(&length[sent..])?;

	// Send the configuration.
	writer.write_all(contents)?;

	// Wait for the receiver to acknowledge the configuration, keeping the descriptors open while they are in flight, because macOS may discard a socket whose only references are in flight.
	let mut acknowledgment = [0];
	let mut reader = socket;
	reader.read_exact(&mut acknowledgment)?;

	Ok(())
}

fn receive_config_from(socket: BorrowedFd<'_>) -> tg::Result<Arg> {
	// Receive the length of the configuration with the descriptors.
	let mut length = [0u8; 8];
	let mut iovecs = [IoSliceMut::new(&mut length)];
	let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(MAX_DESCRIPTORS))];
	let mut control = RecvAncillaryBuffer::new(&mut space);
	let message = rustix::net::recvmsg(socket, &mut iovecs, &mut control, RecvFlags::empty())
		.map_err(|error| {
			tg::error!(!error, "failed to receive the sandbox launch configuration")
		})?;
	let received = message.bytes;
	if received == 0 {
		return Err(tg::error!("the sandbox launch configuration was not sent"));
	}
	if message.flags.contains(rustix::net::ReturnFlags::CTRUNC) {
		return Err(tg::error!(
			"the sandbox launch configuration has too many descriptors"
		));
	}
	let mut descriptors = Vec::new();
	for message in control.drain() {
		if let RecvAncillaryMessage::ScmRights(fds) = message {
			descriptors.extend(fds);
		}
	}

	// Receive the configuration without buffering, so that the standard input keeps the bytes that follow it.
	// SAFETY: The descriptor is borrowed for the duration of the reads and is not closed.
	let mut file = ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(socket.as_raw_fd()) });
	file.read_exact(&mut length[received..]).map_err(|error| {
		tg::error!(!error, "failed to receive the sandbox launch configuration")
	})?;
	let length = usize::try_from(u64::from_le_bytes(length))
		.map_err(|error| tg::error!(!error, "the sandbox launch configuration is too large"))?;
	let mut contents = vec![0; length];
	file.read_exact(&mut contents).map_err(|error| {
		tg::error!(!error, "failed to receive the sandbox launch configuration")
	})?;
	let mut arg = deser_json::from_slice::<Arg>(&contents)
		.map_err(|error| tg::error!(!error, "failed to parse the sandbox launch configuration"))?;

	// Acknowledge the configuration.
	file.write_all(&[0]).map_err(|error| {
		tg::error!(
			!error,
			"failed to acknowledge the sandbox launch configuration"
		)
	})?;

	// Give the configuration's fields the numbers of the received descriptors.
	let fields = arg.descriptors_mut();
	if fields.len() != descriptors.len() {
		return Err(tg::error!(
			expected = %fields.len(),
			received = %descriptors.len(),
			"the sandbox launch configuration has the wrong number of descriptors"
		));
	}
	for (field, fd) in fields.into_iter().zip(descriptors) {
		*field = fd.into_raw_fd();
	}

	Ok(arg)
}

#[cfg(target_os = "linux")]
fn run_inner(arg: Arg, init: Option<&crate::builtin::init::Arg>) -> tg::Result<ExitCode> {
	let Arg {
		backend,
		command,
		mut options,
	} = arg;

	// Set the CPU affinity and then enter the cgroup before creating any child, so that a later change to the affinity of the cgroup's processes applies to this process.
	if let Some(cpus) = &options.affinity {
		crate::cgroup::set_process_affinity(cpus)?;
	}
	if let Some(fd) = options.cgroup_fd.take() {
		if fd < 3 {
			return Err(tg::error!(%fd, "control descriptors must be greater than two"));
		}
		crate::linux::validate_descriptor(fd)?;

		// SAFETY: The validated descriptor is transferred to this process.
		let fd = unsafe { OwnedFd::from_raw_fd(fd) };
		crate::cgroup::enter(&fd)?;
	}

	// Validate the command before preparing the sandbox.
	command.validate()?;

	// Prepare the common sandbox resources.
	let command = &command;
	let mut prepared = prepare(
		&mut options,
		&backend,
		init.is_some_and(|init| init.serve.url.scheme() == Some("http+fd")),
	)?;

	// Fork the backend while retaining ownership of its resources.
	let child = crate::linux::fork()?;
	if child == 0 {
		if let Err(error) = child_main(command, &options, backend, init, &mut prepared) {
			eprintln!("{}", error.trace());
			std::process::exit(105);
		}
		std::process::exit(0);
	}

	drop(prepared.sources);

	// Wait for the backend and detach the root.
	let status = crate::linux::wait_for_child(child);
	// The guest has exited. Only a pasta pidfd may remain queued on the launch socket.
	if init.is_some_and(|init| init.serve.url.scheme() == Some("http+fd")) {
		let stdin = std::io::stdin();
		if rustix::io::ioctl_fionread(&stdin).unwrap_or_default() > 0
			&& let Ok(fd) = crate::filesystem::receive_fd(&stdin)
		{
			rustix::process::pidfd_send_signal(&fd, rustix::process::Signal::TERM).ok();
		}
	}

	if prepared.root.is_some()
		&& let Some(root) = &prepared.root_path
	{
		let root = std::ffi::CString::new(root.as_os_str().as_encoded_bytes())
			.map_err(|error| tg::error!(!error, "failed to encode the prepared root"))?;

		// SAFETY: The root is a live, terminated path in the preparation mount namespace.
		if unsafe { libc::umount2(root.as_ptr(), libc::MNT_DETACH) } != 0 {
			let error = std::io::Error::last_os_error();
			if !matches!(error.raw_os_error(), Some(libc::EINVAL | libc::ENOENT)) {
				return Err(tg::error!(!error, "failed to detach the prepared root"));
			}
		}
	}

	// Clean up the cgroup after the backend exits.
	drop(prepared.cgroup_handle);
	let cleanup = prepared
		.cgroup
		.map(crate::cgroup::Cgroup::cleanup)
		.transpose();
	let status = status?;
	cleanup?;

	Ok(ExitCode::from(status))
}

#[cfg(target_os = "linux")]
fn prepare(arg: &mut Options, backend: &Backend, detachable: bool) -> tg::Result<Prepared> {
	// Validate the launch configuration.
	if arg.nice > 19 {
		return Err(tg::error!("the CPU priority must be between zero and 19"));
	}
	if arg.rlimit_nofile == Some(0) {
		return Err(tg::error!("the open file limit must be greater than zero"));
	}
	if arg.filesystem_fd.is_some() != arg.filesystem_path.is_some() {
		return Err(tg::error!(
			"the filesystem descriptor and path must be provided together"
		));
	}
	if arg.fuse_fd.is_some() != arg.fuse_path.is_some() {
		return Err(tg::error!(
			"the FUSE descriptor and path must be provided together"
		));
	}

	// Validate the common resource limits.
	if let Some(cgroup) = &arg.cgroup {
		if cgroup.name.is_empty() {
			return Err(tg::error!("a nonempty cgroup name is required"));
		}
		if cgroup.cpu == Some(0) || cgroup.memory == Some(0) || cgroup.pids == Some(0) {
			return Err(tg::error!(
				"the cgroup CPU, memory, and process limits must be greater than zero"
			));
		}
	}
	if arg.cgroup_delegate && (arg.cgroup.is_some() || arg.cgroup_readonly) {
		return Err(tg::error!(
			"cgroup delegation cannot be combined with a cgroup or a read-only cgroup mount"
		));
	}

	// Validate the transferred descriptors before taking ownership of them.
	let network_fd = match &arg.network {
		Some(Network::Pasta { fd } | Network::Veth { fd, .. }) => Some(*fd),
		None | Some(Network::Host) => None,
	};
	let mut descriptors = std::collections::BTreeSet::new();
	for fd in [
		arg.filesystem_fd,
		arg.fuse_fd,
		arg.user_namespace_fd,
		network_fd,
	]
	.into_iter()
	.flatten()
	{
		if fd < 3 {
			return Err(tg::error!(%fd, "control descriptors must be greater than two"));
		}
		crate::linux::validate_descriptor(fd)?;
		if !descriptors.insert(fd) {
			return Err(tg::error!(%fd, "control descriptors must be distinct"));
		}
	}

	// Validate the filesystem paths and mount configuration.
	for path in [arg.filesystem_path.as_ref(), arg.fuse_path.as_ref()]
		.into_iter()
		.flatten()
	{
		if !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0) {
			return Err(
				tg::error!(path = %path.display(), "filesystem paths must be absolute and contain no null bytes"),
			);
		}
	}
	crate::mount::validate(&arg.mounts)?;

	// Validate the namespace preparation options.
	if matches!(backend, Backend::CloudHypervisor(_))
		&& (arg.filesystem_fd.is_some()
			|| arg.fuse_fd.is_some()
			|| arg.user_namespace_fd.is_some()
			|| arg.isolate_root
			|| arg.cgroup_delegate
			|| arg.cgroup_readonly
			|| arg.network.is_some()
			|| !arg.mounts.binds.is_empty()
			|| !arg.mounts.ro_binds.is_empty()
			|| !arg.mounts.overlays.is_empty()
			|| !arg.mounts.overlay_sources.is_empty()
			|| !arg.mounts.devs.is_empty()
			|| !arg.mounts.procs.is_empty()
			|| !arg.mounts.tmpfs.is_empty()
			|| arg.mounts.filesystem_mount_fd.is_some()
			|| arg.mounts.nodev
			|| arg.mounts.nosuid)
	{
		return Err(tg::error!(
			"cloud-hypervisor does not support namespace preparation options"
		));
	}
	if arg.fuse_fd.is_some() && !matches!(backend, Backend::Builtin(_)) {
		return Err(tg::error!(
			"direct FUSE mounting requires the builtin backend"
		));
	}

	// Let the sandbox server enforce the lifetime of a detachable sandbox.
	if !detachable {
		crate::util::set_parent_death_signal(libc::SIGKILL)?;
	}

	// Create the cgroup.
	let cgroup = arg
		.cgroup
		.as_ref()
		.map(|options| {
			let entry = crate::cgroup::Options {
				cpu: options.cpu,
				memory: options.memory.map(Into::into),
				memory_oom_group: options.memory_oom_group,
				pids: options.pids,
				..Default::default()
			};
			crate::cgroup::Cgroup::new(&options.name, &entry)
		})
		.transpose()?;
	let cgroup_handle = cgroup
		.as_ref()
		.map(crate::cgroup::Cgroup::handle)
		.transpose()?;

	// Resolve the identity used to prepare the filesystem.
	let (uid, gid) = match backend {
		Backend::Builtin(arg) => (arg.uid, arg.gid),
		Backend::Bubblewrap(arg) => (arg.uid, arg.gid),
		Backend::CloudHypervisor(_) => {
			return Ok(Prepared {
				_filesystem: None,
				cgroup,
				cgroup_handle,
				root: None,
				root_path: None,
				sources: crate::mount::Sources::new(),
			});
		},
		Backend::Gvisor(arg) => (arg.uid, arg.gid),
	};

	// Create the prepared root before entering the user namespace, so that the runner owns it.
	let root = if arg.isolate_root
		|| arg
			.mounts
			.binds
			.iter()
			.chain(&arg.mounts.ro_binds)
			.any(|bind| bind.target == Path::new("/"))
		|| arg
			.mounts
			.overlays
			.iter()
			.any(|overlay| overlay.target == Path::new("/"))
	{
		let temp = tangram_util::fs::Temp::new()
			.map_err(|error| tg::error!(!error, "failed to create the prepared root"))?;
		std::fs::create_dir_all(temp.path().join("root"))
			.map_err(|error| tg::error!(!error, "failed to create the prepared root"))?;
		Some(temp)
	} else {
		None
	};
	let root_path = root
		.as_ref()
		.map(|root| root.path().join("root"))
		.or_else(|| match backend {
			Backend::Builtin(arg) => arg.root.clone(),
			Backend::Bubblewrap(arg) => arg.root.clone(),
			Backend::Gvisor(arg) => arg.root.clone(),
			Backend::CloudHypervisor(_) => None,
		});

	// Prepare the pinned mount sources before entering the sandbox namespaces.
	let writable = arg
		.mounts
		.binds
		.iter()
		.filter_map(|bind| bind.fd)
		.map(|fd| (fd, false));
	let readonly = arg
		.mounts
		.ro_binds
		.iter()
		.filter_map(|bind| bind.fd)
		.map(|fd| (fd, true));
	let sources = crate::mount::prepare_sources(writable.chain(readonly), arg.mount_mapping)?;

	// Enter the user namespace.
	let filesystems = if let Some(fd) = arg.user_namespace_fd {
		let count = if arg.filesystem_fd.is_some() {
			1 + arg.mounts.overlay_sources.len()
		} else {
			0
		};
		crate::linux::enter_user_namespace_with_parent(fd, count)?
	} else {
		crate::linux::enter_user_namespace(uid, gid)?;
		Vec::new()
	};

	// Make the current cgroup the cgroup namespace root and delegate its controllers.
	if arg.cgroup_delegate {
		let cgroup = crate::cgroup::Handle::current()?;
		crate::linux::unshare(
			libc::CLONE_NEWCGROUP,
			"failed to create the resource cgroup namespace",
		)?;
		cgroup.delegate()?;
	}

	// Prepare the network and mount namespaces.
	setup_network(arg)?;
	crate::linux::unshare(
		libc::CLONE_NEWNS | libc::CLONE_NEWPID,
		"failed to create the resource setup namespaces",
	)?;

	// Prepare the sandbox filesystem.
	let filesystem = prepare_filesystem(arg, filesystems, uid, gid)?;
	if let (Some(fd), Some(path)) = (arg.fuse_fd, &arg.fuse_path) {
		crate::builtin::run::mount_fuse(fd, path, uid, gid)?;
	}

	let output = Prepared {
		_filesystem: filesystem,
		cgroup,
		cgroup_handle,
		root,
		root_path,
		sources,
	};

	Ok(output)
}

#[cfg(target_os = "linux")]
fn child_main(
	command: &Command,
	arg: &Options,
	backend: Backend,
	init: Option<&crate::builtin::init::Arg>,
	prepared: &mut Prepared,
) -> tg::Result<()> {
	// Resolve the prepared resources.
	let root = prepared.root_path.as_deref();
	let cgroup = prepared.cgroup_handle.as_ref();

	// Configure the process lifetime and priority.
	crate::util::set_parent_death_signal(libc::SIGKILL)?;

	// SAFETY: nice takes a scalar priority adjustment and errno is thread local.
	unsafe {
		*libc::__errno_location() = 0;
	}

	// SAFETY: nice takes a scalar priority adjustment.
	if unsafe { libc::nice(i32::from(arg.nice)) } == -1
		&& std::io::Error::last_os_error().raw_os_error() != Some(0)
	{
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			"failed to lower the sandbox CPU priority"
		));
	}

	// Enter the cgroup and configure the resource limits.
	if let Some(cgroup) = cgroup {
		cgroup.move_self()?;
	}
	if !matches!(backend, Backend::CloudHypervisor(_)) && !arg.cgroup_delegate {
		crate::linux::unshare(
			libc::CLONE_NEWCGROUP,
			"failed to create the resource cgroup namespace",
		)?;
	}
	crate::linux::set_rlimit_nofile(arg.rlimit_nofile)?;

	// Run the VM with the common resource settings applied.
	let backend = match backend {
		Backend::CloudHypervisor(arg) => {
			let status = crate::cloud_hypervisor::run::run(command, &arg)?;
			std::process::exit(i32::from(status));
		},
		backend => backend,
	};

	// Prepare the root filesystem.
	if prepared.root.is_some()
		&& let Some(root) = root
		&& !arg
			.mounts
			.binds
			.iter()
			.chain(&arg.mounts.ro_binds)
			.any(|bind| bind.target == Path::new("/"))
		&& !arg
			.mounts
			.overlays
			.iter()
			.any(|overlay| overlay.target == Path::new("/"))
	{
		crate::mount::mount_tmpfs(root)?;
	}
	crate::mount::apply_with_sources(&arg.mounts, root, &mut prepared.sources)?;

	// Mount the sysfs filesystem for the backends that do not provide their own.
	if matches!(backend, Backend::Builtin(_) | Backend::Bubblewrap(_)) {
		let sys_path =
			root.map_or_else(|| std::path::PathBuf::from("/sys"), |root| root.join("sys"));
		crate::mount::mount_sys(&sys_path)?;
	}

	// Mount the cgroup filesystem.
	let cgroup_path = root.map_or_else(
		|| std::path::PathBuf::from("/sys/fs/cgroup"),
		|root| root.join("sys/fs/cgroup"),
	);
	crate::mount::mount_cgroup(&cgroup_path, arg.cgroup_readonly)?;

	// Close preparation descriptors before invoking the backend.
	crate::linux::close_non_std_fds()?;

	// Pass only the prepared isolation inputs to the backend.
	match backend {
		Backend::Builtin(mut arg) => {
			if let Some(root) = root {
				arg.root = Some(root.to_owned());
			}
			let status = crate::builtin::run::run(command, &arg, init)?;
			std::process::exit(i32::from(status));
		},
		Backend::Bubblewrap(mut arg) => {
			if let Some(root) = root {
				arg.root = Some(root.to_owned());
			}
			let status = crate::bubblewrap::run::run(command, &arg)?;
			std::process::exit(i32::from(status));
		},
		Backend::Gvisor(backend_arg) => {
			// Resolve the prepared root and mounts.
			let root = root
				.or(backend_arg.root.as_deref())
				.ok_or_else(|| tg::error!("gvisor requires a prepared root"))?;
			let mut mounts = backend_arg.mounts.clone();
			for (bind, readonly) in arg
				.mounts
				.binds
				.iter()
				.map(|bind| (bind, false))
				.chain(arg.mounts.ro_binds.iter().map(|bind| (bind, true)))
			{
				if bind.target == Path::new("/") {
					continue;
				}
				let target = bind
					.target
					.strip_prefix("/")
					.map_err(|error| tg::error!(!error, "invalid gvisor mount target"))?;
				let mount = tg::sandbox::Mount {
					readonly,
					source: root.join(target),
					target: bind.target.clone(),
				};
				mounts.push(mount);
			}

			// Describe the prepared execution inputs.
			let network = match arg.network {
				None => None,
				Some(Network::Host) => Some(crate::gvisor::run::Network::Host),
				Some(Network::Pasta { .. } | Network::Veth { .. }) => {
					Some(crate::gvisor::run::Network::Sandbox)
				},
			};
			let prepared = crate::gvisor::run::Prepared {
				mounts,
				network,
				rlimit_nofile: arg.rlimit_nofile,
				root: root.to_owned(),
			};

			// Invoke the backend with its configuration and prepared inputs.
			let status = crate::gvisor::run::run(command, &backend_arg, &prepared)?;
			std::process::exit(i32::from(status));
		},
		Backend::CloudHypervisor(_) => unreachable!(),
	}
}

#[cfg(target_os = "linux")]
fn setup_network(arg: &Options) -> tg::Result<()> {
	match &arg.network {
		Some(Network::Host) => {},
		Some(Network::Pasta { fd } | Network::Veth { fd, .. }) => {
			crate::linux::unshare(
				libc::CLONE_NEWNET,
				"failed to create the resource network namespace",
			)?;
			if *fd < 0 {
				return Err(tg::error!(
					"the network requires a valid synchronization descriptor"
				));
			}

			// SAFETY: The inherited synchronization descriptor is exclusively owned here.
			let fd = unsafe { OwnedFd::from_raw_fd(*fd) };
			use std::io::{Read as _, Write as _};
			let mut socket = std::os::unix::net::UnixStream::from(fd);
			socket
				.write_all(&[0])
				.map_err(|error| tg::error!(!error, "failed to signal network readiness"))?;
			socket
				.read_exact(&mut [0])
				.map_err(|error| tg::error!(!error, "failed to wait for network setup"))?;

			if let Some(Network::Veth {
				gateway,
				guest,
				name,
				..
			}) = &arg.network
			{
				configure_guest_interface(name, *guest, *gateway)?;
			}
		},
		None => {
			crate::linux::unshare(
				libc::CLONE_NEWNET,
				"failed to create the resource network namespace",
			)?;

			// Bring up the loopback interface, so that the sandbox can reach services it starts locally.
			let mut nl = crate::network::netlink::Netlink::new()?;
			nl.link_set_up("lo")?;
		},
	}

	Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn configure_guest_interface(
	name: &str,
	guest: std::net::Ipv4Addr,
	gateway: std::net::Ipv4Addr,
) -> tg::Result<()> {
	let mut netlink = crate::network::netlink::Netlink::new()?;
	netlink.link_rename(name, "eth0")?;
	crate::network::host::disable_ipv6("eth0")?;
	netlink.addr_add_v4("eth0", guest, 16)?;
	netlink.link_set_up("eth0")?;
	netlink.link_set_up("lo")?;
	netlink.route_add_default_v4(gateway)?;
	Ok(())
}

#[cfg(target_os = "linux")]
fn prepare_filesystem(
	arg: &mut Options,
	filesystems: Vec<OwnedFd>,
	uid: u32,
	gid: u32,
) -> tg::Result<Option<OwnedFd>> {
	// Open and prepare the sandbox filesystem.
	let (Some(path), Some(socket)) = (arg.filesystem_path.clone(), arg.filesystem_fd) else {
		return Ok(None);
	};
	let mut filesystems = filesystems.into_iter();
	let filesystem = if let Some(filesystem) = filesystems.next() {
		// Attach the ID-mapped mounts only in the private sandbox mount namespace, so that overlayfs can clone its layers.
		crate::mount::make_mounts_private()?;
		crate::filesystem::attach(&filesystem, &path)?;
		for (filesystem, path) in filesystems.zip(&arg.mounts.overlay_sources) {
			crate::filesystem::attach(&filesystem, path)?;
		}

		// Create files as the workload, so that the mapped mounts preserve the runner's on-disk ownership.
		crate::linux::set_filesystem_ids(uid, gid)?;

		filesystem
	} else {
		crate::filesystem::open(&path)?
	};
	crate::filesystem::prepare(&filesystem, uid, gid)?;

	// Rewrite the mounts to use the prepared filesystem.
	arg.mounts.filesystem_mount_fd = Some(filesystem.as_raw_fd());
	let target = crate::filesystem::path(&filesystem);
	for bind in arg.mounts.binds.iter_mut().chain(&mut arg.mounts.ro_binds) {
		crate::filesystem::relocate(&mut bind.source, &path, &target);
	}
	for overlay in &mut arg.mounts.overlays {
		crate::filesystem::relocate(&mut overlay.upperdir, &path, &target);
		crate::filesystem::relocate(&mut overlay.workdir, &path, &target);
	}

	// Send the filesystem descriptor to the parent.
	// SAFETY: The inherited filesystem control descriptor is exclusively owned here.
	let socket = unsafe { OwnedFd::from_raw_fd(socket) };
	crate::filesystem::send(&socket, &filesystem)?;

	Ok(Some(filesystem))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[cfg(target_os = "linux")]
	#[test]
	fn configuration_round_trip() {
		for backend in [
			Backend::Builtin(crate::builtin::run::Arg::default()),
			Backend::Bubblewrap(crate::bubblewrap::run::Arg {
				path: "bwrap".into(),
				..Default::default()
			}),
			Backend::Gvisor(crate::gvisor::run::Arg {
				path: "runsc".into(),
				platform: crate::Platform::Kvm,
				..Default::default()
			}),
		] {
			let arg = Arg {
				backend,
				command: Command::default(),
				options: Options::default(),
			};
			let value = serde_json::to_value(&arg).unwrap();
			let decoded: Arg = serde_json::from_value(value.clone()).unwrap();
			assert_eq!(serde_json::to_value(decoded).unwrap(), value);
		}
	}

	#[test]
	fn large_configuration_with_descriptors() {
		// Create a configuration larger than the socket buffer that refers to a descriptor.
		let mut command = Command::default();
		for index in 0..64 {
			command.env.insert(format!("KEY_{index}"), "x".repeat(4096));
		}
		let (reader, writer) = UnixStream::pair().unwrap();
		#[cfg(target_os = "linux")]
		let backend = Backend::Builtin(crate::builtin::run::Arg::default());
		#[cfg(target_os = "macos")]
		let backend = Backend::Seatbelt(crate::seatbelt::run::Arg {
			cleanup_fd: Some(writer.as_raw_fd()),
			profile: "profile".into(),
		});
		#[cfg(target_os = "linux")]
		let options = Options {
			user_namespace_fd: Some(writer.as_raw_fd()),
			..Default::default()
		};
		#[cfg(target_os = "macos")]
		let options = Options::default();
		let mut arg = Arg {
			backend,
			command,
			options,
		};

		// Send the configuration followed by other bytes while receiving it.
		let (host, guest) = UnixStream::pair().unwrap();
		let contents = serde_json::to_vec(&arg).unwrap();
		let descriptors = vec![OwnedFd::from(writer.try_clone().unwrap())];
		let task = std::thread::spawn(move || {
			send_config(&host, &contents, &descriptors)?;
			(&host).write_all(b"after")
		});
		let mut received = receive_config_from(guest.as_fd()).unwrap();
		task.join().unwrap().unwrap();

		// Verify that the configuration arrived with a descriptor for the same socket.
		assert_eq!(received.command.env, arg.command.env);
		let fd = *received.descriptors_mut()[0];
		assert_ne!(fd, *arg.descriptors_mut()[0]);

		// SAFETY: The received descriptor is owned by the configuration.
		let mut stream = unsafe { UnixStream::from_raw_fd(fd) };
		stream.write_all(b"x").unwrap();
		let mut byte = [0];
		(&reader).read_exact(&mut byte).unwrap();
		assert_eq!(&byte, b"x");

		// Verify that the bytes after the configuration remain on the socket.
		let mut after = [0; 5];
		(&guest).read_exact(&mut after).unwrap();
		assert_eq!(&after, b"after");
	}
}
