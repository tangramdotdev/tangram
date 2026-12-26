use {
	crate::client::Client,
	futures::{FutureExt as _, Stream},
	std::{
		collections::{BTreeMap, BTreeSet},
		net::Ipv4Addr,
		path::{Path, PathBuf},
		sync::{
			Arc,
			atomic::{AtomicBool, AtomicU64, Ordering},
		},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_uri::Uri,
};

mod backend;
#[cfg(target_os = "linux")]
mod cgroup;
mod client;
mod command;
#[cfg(target_os = "linux")]
mod configuration;
#[cfg(target_os = "linux")]
mod detach;
#[cfg(target_os = "linux")]
mod filesystem;
#[cfg(target_os = "linux")]
mod ids;
mod libraries;
#[cfg(target_os = "linux")]
mod mount;
mod paths;
mod pty;
#[cfg(target_os = "linux")]
mod seccomp;
mod server;
mod stderr;
#[cfg(target_os = "linux")]
mod usage;
mod util;

#[cfg(target_os = "linux")]
pub use self::detach::Detached;
#[cfg(target_os = "linux")]
pub use self::mount::MountMapping;
pub use {
	self::backend::{Backend, Kind, Platform},
	tangram_sandbox_network as network,
};

#[cfg(target_os = "linux")]
pub mod bubblewrap;
#[cfg(target_os = "linux")]
pub mod budget;
#[cfg(target_os = "linux")]
pub mod builtin;
#[cfg(target_os = "linux")]
pub mod capacity;
#[cfg(target_os = "linux")]
pub mod cloud_hypervisor;
#[cfg(target_os = "linux")]
pub mod configure;
#[cfg(target_os = "linux")]
pub mod cpu;
#[cfg(target_os = "linux")]
pub mod guest;
#[cfg(target_os = "linux")]
pub mod gvisor;
#[cfg(target_os = "linux")]
pub mod host;
pub mod init;
pub mod ip;
#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(target_os = "linux")]
pub mod root;
pub mod run;
#[cfg(target_os = "macos")]
pub mod seatbelt;
pub mod serve;
pub mod stdio;
#[cfg(target_os = "linux")]
pub mod unshare;

#[derive(Clone)]
pub struct Sandbox(Arc<State>);

pub struct State {
	#[cfg(target_os = "linux")]
	accounting: tokio::sync::Mutex<Option<usage::Accounting>>,

	#[cfg(target_os = "linux")]
	accounting_checkpoint: std::sync::Mutex<Option<usage::Checkpoint>>,

	activated: AtomicBool,

	arg: Arg,

	#[cfg(target_os = "linux")]
	cgroup: tokio::sync::Mutex<Option<crate::cgroup::Cgroup>>,

	#[cfg(target_os = "macos")]
	cleanup: seatbelt::Cleanup,

	client: Client,

	#[cfg(target_os = "linux")]
	deadline: std::sync::OnceLock<std::time::SystemTime>,

	destroy: tokio::sync::Mutex<()>,

	exit: tokio::sync::watch::Receiver<Option<tg::Result<Option<std::process::ExitStatus>>>>,

	#[cfg(target_os = "linux")]
	filesystem: Option<crate::filesystem::Filesystem>,

	/// Drop the sender to kill the launcher or send a message to leave it running.
	kill: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,

	#[cfg(target_os = "linux")]
	launch_socket: std::sync::Mutex<Option<std::os::fd::OwnedFd>>,

	#[cfg(target_os = "linux")]
	namespaces: std::sync::Mutex<Option<configuration::Namespaces>>,

	#[cfg(target_os = "linux")]
	network: std::sync::Mutex<Option<crate::network::Network>>,

	next_process_index: AtomicU64,

	pid: u32,

	/// The sandbox's root directory, which its init sent, for a sandbox in Linux namespaces, until the sandbox stops.
	#[cfg(target_os = "linux")]
	root: std::sync::Mutex<Option<Arc<std::os::fd::OwnedFd>>>,

	stderr: Option<self::stderr::Stderr>,

	stopped: AtomicBool,

	/// The sandbox's share of the runner's storage budget, which a stop releases, because a stopped sandbox does not write to its storage.
	#[cfg(target_os = "linux")]
	storage: std::sync::Mutex<Option<budget::Allocation>>,
}

#[derive(Clone, Debug)]
pub struct Process {
	index: u64,
	stdin: (u64, bool),
}

#[derive(Clone, derive_more::Debug)]
pub struct SpawnArg {
	pub command: Command,

	#[debug(skip)]
	pub token: String,

	pub tty: Option<tg::process::Tty>,

	pub url: tangram_uri::Uri,
}

#[derive(Clone, Debug)]
pub struct Arg {
	pub backend: Backend,

	#[cfg(target_os = "linux")]
	pub cgroup_cleanup_interval: Duration,

	#[cfg(target_os = "linux")]
	pub cgroup_cleanup_timeout: Duration,

	pub connect_timeout: Duration,

	pub cpu: Option<tg::sandbox::Cpu>,

	#[cfg(target_os = "linux")]
	pub cpu_affinity: bool,

	#[cfg(target_os = "linux")]
	pub cpu_shares: Option<cpu::Shares>,

	#[cfg(target_os = "linux")]
	pub cpu_threads: Option<cpu::Threads>,

	pub dns: Vec<Ipv4Addr>,

	#[cfg(target_os = "linux")]
	pub firewall: network::Firewall,

	#[cfg(target_os = "linux")]
	pub fuse_fd: Option<Arc<std::os::fd::OwnedFd>>,

	pub hostname: Option<String>,

	pub http2: tangram_http::http2::Config,

	pub identity: PathBuf,

	pub index: u64,

	#[cfg(target_os = "linux")]
	pub ip_pool: crate::network::ip::Pool,

	pub memory: Option<tg::sandbox::Resource<u64>>,

	pub memory_sampling_interval: Duration,

	#[cfg(target_os = "linux")]
	pub mount_sources: MountSources,

	pub mounts: Vec<tg::sandbox::Mount>,

	pub network: Option<Network>,

	#[cfg(target_os = "linux")]
	pub network_startup_timeout: Duration,

	pub nice: u8,

	pub path: PathBuf,

	pub prepare: bool,

	pub request_timeout: Duration,

	pub resources: Resources,

	pub rootfs_path: PathBuf,

	pub shutdown_timeout: Duration,

	pub storage: Option<tg::sandbox::Resource<u64>>,

	#[cfg(target_os = "linux")]
	pub storage_pool: Option<budget::Pool>,

	pub store_path: PathBuf,

	pub tangram_image_path: PathBuf,

	pub tangram_path: PathBuf,

	#[cfg(target_os = "linux")]
	pub tangram_socket: Option<Arc<std::os::fd::OwnedFd>>,

	pub tangram_socket_path: Option<PathBuf>,
}

/// The host mount descriptors validated for one boot and the identity mapping for its writable mounts.
#[derive(Clone, Debug, Default)]
pub struct MountSources {
	pub fds: Vec<Arc<std::os::fd::OwnedFd>>,

	#[cfg(target_os = "linux")]
	pub mapping: Option<MountMapping>,
}

#[derive(Clone, Debug)]
pub struct Output {
	pub usage: Option<tg::sandbox::Usage>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Command {
	pub args: Vec<String>,
	pub cwd: PathBuf,
	pub env: BTreeMap<String, String>,
	pub executable: PathBuf,
	pub stderr: Stdio,
	pub stdin: Stdio,
	pub stdout: Stdio,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Resources {
	pub cgroup_readonly: bool,
	pub filesystem_project_id: Option<u32>,
	pub ids: Ids,
	pub max_duration: Option<Duration>,
	pub max_filesystem_inodes: Option<u64>,
	pub max_filesystem_size: Option<u64>,
	pub max_open_files: Option<u64>,
	pub max_pids: Option<u64>,
	pub seccomp: Option<SeccompPolicy>,
}

/// The identities that a sandbox maps into its user namespace.
#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(rename_all = "snake_case", tag = "kind")]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Ids {
	/// Map the ranges to the sandbox identities from zero and the runner's identities after them, and show the runner's files to the workload through ID-mapped mounts, which requires `CAP_SYS_ADMIN` in the filesystem's user namespace. The workload runs as root for a runner that is root and as the runner's user otherwise.
	Mapped(IdMaps),

	/// Map the sandbox's root, which the workload runs as, to the runner's identities and the sandbox identities from one through the count of a range to that range, which a runner without privileges installs with `newuidmap` and `newgidmap`.
	Rootless(IdMaps),

	/// Map only the runner's identities, at the sandbox's root, which the workload runs as.
	#[default]
	Single,
}

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct IdMaps {
	pub gid: IdMap,
	pub uid: IdMap,
}

/// A range of `count` host identities from `host`, and the helper that installs it for a runner that is not root.
#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct IdMap {
	pub count: u32,
	pub helper: PathBuf,
	pub host: u32,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum SeccompPolicy {
	Default,
}

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct CloudHypervisor {
	pub cloud_hypervisor_path: Option<PathBuf>,
	pub dax: Option<u64>,
	pub image_path: PathBuf,
	pub kernel_path: PathBuf,
	pub max_cpu: u64,
	pub max_memory: u64,
	pub network_interface_timeout: Duration,
	pub ready_timeout: Duration,
	pub serial_connect_interval: Duration,
	pub serial_connect_timeout: Duration,
	pub snapshot: Option<PathBuf>,
	pub snapshot_cpu: u64,
	pub snapshot_memory: u64,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	derive_more::IsVariant,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(rename_all = "snake_case", tag = "kind")]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Network {
	Bridge(Bridge),

	#[default]
	Default,

	Host,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Bridge {
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub ports: Vec<tg::sandbox::Port>,
}

impl Network {
	#[must_use]
	pub fn ports(&self) -> &[tg::sandbox::Port] {
		match self {
			Self::Bridge(bridge) => &bridge.ports,
			Self::Default | Self::Host => &[],
		}
	}
}

#[derive(
	Clone,
	Copy,
	Debug,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum Stdio {
	Null,
	Pipe,
	Tty,
}

#[cfg(target_os = "linux")]
pub fn filesystem_project_usage(path: &Path, project: u32) -> tg::Result<u64> {
	let directory = std::fs::File::open(path)
		.map_err(|error| tg::error!(!error, "failed to open the filesystem project meter"))?;
	filesystem::usage(&directory, project)
}

/// Count the storage of a stopped sandbox's directory at a root path in a storage budget, so that the budget does not grant its space to other sandboxes, and a sandbox that starts again on the directory reuses the count.
#[cfg(target_os = "linux")]
pub fn adopt_stopped_storage(
	pool: &budget::Pool,
	root_path: &Path,
	resource: tg::sandbox::Resource<u64>,
	project: u32,
) -> tg::Result<()> {
	let path = Sandbox::host_filesystem_path_from_root(root_path);
	let control = filesystem::control(&path, project)?;
	pool.adopt(resource, project, control)
}

/// Stop counting a stopped sandbox's directory in a storage budget once its data is removed.
#[cfg(target_os = "linux")]
pub fn forget_stopped_storage(pool: &budget::Pool, project: u32) {
	pool.forget(project);
}

/// Read the filesystem project ID of the sandbox directory at a root path, or `None` when the directory has no project.
#[cfg(target_os = "linux")]
pub fn filesystem_project_id(root_path: &Path) -> tg::Result<Option<u32>> {
	let path = Sandbox::host_filesystem_path_from_root(root_path);
	if !path.exists() {
		return Ok(None);
	}
	let project = filesystem::project_id(&path)?;
	let project = (project != 0).then_some(project);
	Ok(project)
}

impl Sandbox {
	#[tracing::instrument(name = "sandbox.start_physical", level = "debug", skip_all, fields(sandbox_index = arg.index), err(level = "debug"))]
	pub async fn start(arg: Arg) -> tg::Result<Self> {
		validate(&arg)?;

		// Get the library paths.
		let library_paths = {
			#[cfg(target_os = "macos")]
			{
				let path = arg.rootfs_path.join("lib");
				path.exists().then_some(path).into_iter().collect()
			}
			#[cfg(target_os = "linux")]
			{
				Vec::new()
			}
		};

		let (listener, url) = match arg.backend {
			#[cfg(target_os = "linux")]
			Backend::Builtin => (
				None,
				Uri::builder()
					.scheme("http+fd")
					.path("")
					.build()
					.map_err(|error| tg::error!(!error, "failed to build the control URL"))?,
			),
			#[cfg(target_os = "macos")]
			Backend::Builtin => unreachable!(),
			Backend::Bubblewrap { .. } | Backend::Gvisor { .. } | Backend::Seatbelt => {
				let uri = Uri::builder()
					.scheme("http+stdio")
					.path("")
					.build()
					.map_err(|error| tg::error!(source = error, "failed to build the URL"))?;
				(None, uri)
			},
			Backend::CloudHypervisor(_) => {
				let (listener, uri) = Self::listen(&arg.backend, &arg.path).await?;
				(Some(listener), uri)
			},
		};

		// Prepare the namespace handoff through a directory descriptor so that deep sandbox paths fit in a Unix socket address. A sandbox in Linux namespaces always sends its root, and a pooled sandbox sends its namespaces too.
		let handoff = arg.backend.sends_root() || arg.prepare;
		#[cfg(target_os = "linux")]
		let namespace_listener = if handoff {
			use std::os::{fd::AsRawFd as _, unix::fs::PermissionsExt as _};
			let directory = std::fs::File::open(&arg.path)
				.map_err(|error| tg::error!(!error, "failed to open the sandbox directory"))?;
			let address = format!("/proc/self/fd/{}/namespaces.sock", directory.as_raw_fd());

			// Remove the socket of an earlier boot of the sandbox.
			match std::fs::remove_file(&address) {
				Ok(()) => (),
				Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
				Err(error) => {
					return Err(tg::error!(
						!error,
						"failed to remove the sandbox namespace socket"
					));
				},
			}

			let listener = tokio::net::UnixListener::bind(&address).map_err(|error| {
				tg::error!(!error, "failed to bind the sandbox namespace socket")
			})?;
			std::fs::set_permissions(
				arg.path.join("namespaces.sock"),
				std::fs::Permissions::from_mode(0o666),
			)
			.map_err(|error| {
				tg::error!(!error, "failed to set the namespace socket permissions")
			})?;
			Some(listener)
		} else {
			None
		};

		// Create the sandbox server configuration.
		let serve_arg = self::serve::Arg {
			http2: arg.http2,
			library_paths,
			listen: false,
			namespaces: handoff.then(configuration_socket_path),
			output_path: Self::guest_output_path_from_root(&arg.path),
			tangram_path: Self::guest_tangram_path_from_host_tangram_path(&arg.tangram_path),
			url,
		};
		let deadline = tokio::time::Instant::now() + arg.connect_timeout;
		#[cfg(target_os = "linux")]
		let (launcher, network, filesystem, cgroup, storage, mounts) = match &arg.backend {
			Backend::Builtin | Backend::Bubblewrap { .. } | Backend::Gvisor { .. } => {
				let mut network = create_network(&arg)?;
				let cgroup = self::cgroup::try_create(&arg)?;
				let output = tokio::time::timeout_at(
					deadline,
					self::run::spawn(
						&arg,
						&serve_arg,
						network.as_mut(),
						cgroup.as_ref(),
						deadline,
					),
				)
				.await
				.map_err(|error| {
					tg::error!(
						!error,
						phase = %"spawn",
						timeout = ?arg.connect_timeout,
						"timed out spawning the sandbox"
					)
				})??;
				(
					output.launcher,
					network,
					output.filesystem,
					cgroup,
					output.storage,
					output.mounts,
				)
			},
			Backend::Seatbelt => {
				return Err(tg::error!("seatbelt isolation is not supported on linux"));
			},
			Backend::CloudHypervisor(_) => {
				let ports = arg.network.as_ref().map_or_default(Network::ports);
				let network = crate::cloud_hypervisor::network::create(
					arg.index,
					&arg.identity,
					arg.firewall,
					arg.network.as_ref(),
					&arg.ip_pool,
					ports,
				)?;
				let cgroup = self::cgroup::create(&arg)?;
				let (command, config) = self::cloud_hypervisor::run::command(
					&arg,
					&serve_arg,
					network.as_ref(),
					&cgroup.handle()?,
				)?;
				let launcher = tokio::time::timeout_at(
					deadline,
					self::run::spawn_launcher(command, config, Some(deadline)),
				)
				.await
				.map_err(|error| {
					tg::error!(
						!error,
						phase = %"spawn",
						timeout = ?arg.connect_timeout,
						"timed out spawning the sandbox"
					)
				})??;
				(launcher, network, None, Some(cgroup), None, Vec::new())
			},
		};

		// Release the inherited FUSE socket and mount descriptors.
		#[cfg(target_os = "linux")]
		let arg = Arg {
			fuse_fd: None,
			mount_sources: MountSources::default(),
			..arg
		};

		// Connect to the sandbox server.
		#[cfg(target_os = "macos")]
		let (launcher, cleanup) = match &arg.backend {
			Backend::Builtin | Backend::Bubblewrap { .. } | Backend::Gvisor { .. } => {
				return Err(tg::error!("container isolation is not supported on macos"));
			},
			Backend::Seatbelt => {
				tokio::time::timeout_at(deadline, self::seatbelt::spawn(&arg, &serve_arg, deadline))
					.await
					.map_err(|error| {
						tg::error!(
							!error,
							phase = %"spawn",
							timeout = ?arg.connect_timeout,
							"timed out spawning the sandbox"
						)
					})??
			},
			Backend::CloudHypervisor(_) => {
				return Err(tg::error!("vm isolation is not supported on macos"));
			},
		};

		let self::run::Launcher {
			mut process,
			stderr,
			stdin,
		} = launcher;
		let pid = process
			.id()
			.ok_or_else(|| tg::error!("the sandbox process has exited"))?;
		let stderr = stderr.ok_or_else(|| tg::error!("failed to take the sandbox stderr"))?;
		#[cfg(target_os = "linux")]
		let builtin = matches!(arg.backend, Backend::Builtin);
		#[cfg(target_os = "linux")]
		let launch_socket = if builtin {
			Some(
				stdin
					.try_clone()
					.map_err(|error| tg::error!(!error, "failed to retain the launch socket"))?
					.into(),
			)
		} else {
			None
		};
		let connect = match listener.as_ref() {
			None => {
				#[cfg(target_os = "linux")]
				let stream = if builtin {
					Some(detach::listen(&arg, &stdin)?)
				} else {
					None
				};
				#[cfg(target_os = "macos")]
				let stream: Option<tokio::net::UnixStream> = None;
				if let Some(stream) = stream {
					Client::with_stream(stream, arg.http2, arg.request_timeout).boxed()
				} else {
					stdin.set_nonblocking(true).map_err(|error| {
						tg::error!(!error, "failed to configure the sandbox stdin")
					})?;
					let stdin = tokio::net::UnixStream::from_std(stdin).map_err(|error| {
						tg::error!(!error, "failed to register the sandbox stdin")
					})?;
					let stdout = process
						.stdout
						.take()
						.ok_or_else(|| tg::error!("failed to take the sandbox stdout"))?;
					Client::with_stream(
						tokio::io::join(stdout, stdin),
						arg.http2,
						arg.request_timeout,
					)
					.boxed()
				}
			},
			Some(listener) => {
				drop(stdin);
				Client::with_listener(listener, arg.http2, arg.request_timeout).boxed()
			},
		};
		let client = match tokio::time::timeout_at(deadline, async {
			tokio::select! {
				result = connect => result,
				result = process.wait() => {
					let status = result
						.map_err(|error| tg::error!(!error, "failed to wait for the sandbox process"))?;
					let stderr = stderr.tail(Some(deadline)).await;
					Err(tg::error!(%status, %stderr, "the sandbox process exited before connecting"))
				}
			}
		})
		.await
		{
			Ok(Ok(client)) => client,
			Ok(Err(error)) => {
				process.start_kill().ok();
				process.wait().await.ok();
				return Err(tg::error!(!error, "failed to start the sandbox"));
			},
			Err(error) => {
				process.start_kill().ok();
				process.wait().await.ok();
				return Err(tg::error!(
					!error,
					phase = %"connect",
					timeout = ?arg.connect_timeout,
					"timed out waiting for the sandbox to connect"
				));
			},
		};

		// Wait for the sandbox process to exit in a task, killing it when the sandbox is destroyed or dropped.
		let (kill_sender, kill_receiver) = tokio::sync::oneshot::channel();
		let (exit_sender, exit) = tokio::sync::watch::channel(None);
		tokio::spawn(async move {
			let status = tokio::select! {
				status = process.wait() => status,
				message = kill_receiver => {
					if message.is_ok() {
						return;
					}
					match process.start_kill() {
						Ok(()) => process.wait().await,
						Err(error) => Err(error),
					}
				},
			};
			let status = status
				.map(Some)
				.map_err(|error| tg::error!(!error, "failed to wait for the sandbox process"));
			exit_sender.send_replace(Some(status));
		});

		// Retain the namespace descriptors for configuring a warm sandbox.
		#[cfg(target_os = "linux")]
		let namespaces = if let Some(listener) = namespace_listener {
			let receive = async {
				let (stream, _) = listener.accept().await.map_err(|error| {
					tg::error!(!error, "failed to accept the sandbox namespaces")
				})?;
				let stream = stream
					.into_std()
					.map_err(|error| tg::error!(!error, "failed to take the namespace socket"))?;
				tokio::task::spawn_blocking(move || {
					configuration::Namespaces::receive(stream, pid, mounts)
				})
				.await
				.map_err(|error| tg::error!(!error, "the namespace receive task panicked"))?
			};
			let receive = async {
				tokio::time::timeout_at(deadline, receive)
					.await
					.map_err(|error| {
						tg::error!(
							!error,
							phase = %"receive namespaces",
							timeout = ?arg.connect_timeout,
							"timed out receiving the sandbox namespaces"
						)
					})
					.and_then(|result| result)
					.map(Some)
			};

			// Receive the namespaces. A sandbox that is not pooled and whose process exits first has no root, and its exit is reported when the sandbox is waited for.
			let result = if arg.prepare {
				receive.await
			} else {
				let mut exit = exit.clone();
				tokio::select! {
					result = receive => result,
					_ = exit.wait_for(Option::is_some) => Ok(None),
				}
			};
			match result {
				Ok(namespaces) => namespaces,
				Err(error) => {
					// Kill the sandbox process and wait for it, so that its resources are released after it exits.
					drop(kill_sender);
					exit.clone().wait_for(Option::is_some).await.ok();
					return Err(error);
				},
			}
		} else {
			None
		};

		// Retain the sandbox's root, and retain the namespaces only for a pooled sandbox.
		#[cfg(target_os = "linux")]
		let root = namespaces
			.as_ref()
			.map(|namespaces| namespaces.files[2].try_clone())
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to clone the sandbox's root"))?
			.map(Arc::new);
		#[cfg(target_os = "linux")]
		let namespaces = namespaces.filter(|_| arg.prepare);

		// Create the sandbox state.
		let sandbox = Self(Arc::new(State {
			#[cfg(target_os = "linux")]
			accounting: tokio::sync::Mutex::new(None),

			#[cfg(target_os = "linux")]
			accounting_checkpoint: std::sync::Mutex::new(None),

			activated: AtomicBool::new(false),

			arg,

			#[cfg(target_os = "linux")]
			cgroup: tokio::sync::Mutex::new(cgroup),

			#[cfg(target_os = "macos")]
			cleanup,

			client,

			#[cfg(target_os = "linux")]
			deadline: std::sync::OnceLock::new(),
			destroy: tokio::sync::Mutex::new(()),

			exit,

			#[cfg(target_os = "linux")]
			filesystem,

			kill: std::sync::Mutex::new(Some(kill_sender)),

			#[cfg(target_os = "linux")]
			launch_socket: std::sync::Mutex::new(launch_socket),
			#[cfg(target_os = "linux")]
			namespaces: std::sync::Mutex::new(namespaces),

			#[cfg(target_os = "linux")]
			network: std::sync::Mutex::new(network),

			next_process_index: AtomicU64::new(1),

			pid,

			#[cfg(target_os = "linux")]
			root: std::sync::Mutex::new(root),

			stderr: Some(stderr),

			stopped: AtomicBool::new(false),

			#[cfg(target_os = "linux")]
			storage: std::sync::Mutex::new(storage),
		}));

		Ok(sandbox)
	}

	/// Get the identifier of the sandbox's entry in the runner's CPU shares.
	#[cfg(target_os = "linux")]
	pub async fn cpu_share(&self) -> Option<cpu::ShareId> {
		self.0
			.cgroup
			.lock()
			.await
			.as_ref()
			.and_then(cgroup::Cgroup::cpu_share)
	}

	/// Set the sandbox whose CPU minimum this sandbox borrows from.
	#[cfg(target_os = "linux")]
	pub async fn set_cpu_lender(&self, lender: Option<cpu::ShareId>) -> tg::Result<()> {
		if let Some(cgroup) = self.0.cgroup.lock().await.as_ref() {
			cgroup.set_cpu_lender(lender)?;
		}
		Ok(())
	}

	/// Activate the assigned sandbox before spawning workloads.
	pub async fn activate(&self) -> tg::Result<()> {
		// Serialize activation with sandbox destruction.
		let _destroy = self.0.destroy.lock().await;
		if self.0.activated.load(Ordering::Relaxed) {
			return Ok(());
		}
		if self.0.stopped.load(Ordering::SeqCst) {
			return Err(tg::error!("the sandbox is stopped"));
		}

		#[cfg(target_os = "linux")]
		{
			// Leave a pidfd for the launcher to stop pasta when the sandbox exits, even while detached.
			if let Some(socket) = self.0.launch_socket.lock().unwrap().take()
				&& let Some(network::Network::Pasta(network)) =
					self.0.network.lock().unwrap().as_ref()
			{
				filesystem::send(&socket, &network.pidfd()?)?;
			}

			// Select the usage source.
			let source = {
				let cgroup = self.0.cgroup.lock().await;
				let (path, project) = if self.0.arg.backend.uses_linux_namespaces() {
					let container = &self.0.arg.resources;
					let project = container.filesystem_project_id;
					let path = if project.is_some() {
						Self::host_filesystem_path_from_root(&self.0.arg.path)
					} else {
						self.0.arg.path.clone()
					};
					(path, project)
				} else {
					(self.0.arg.path.clone(), None)
				};
				cgroup
					.as_ref()
					.map(|cgroup| usage::Source::new(cgroup.handle()?, &path, project))
					.transpose()?
			};

			// Start charging for the assigned sandbox.
			let resources = tg::runner::Capacity {
				cpu: self.0.arg.cpu.unwrap_or_default(),
				memory: self.0.arg.memory.unwrap_or_default(),
				sandboxes: 1,
				storage: self.0.arg.storage.unwrap_or_default(),
			};
			if let Some(source) = source {
				let checkpoint = self.0.accounting_checkpoint.lock().unwrap().take();
				let accounting = usage::Accounting::new(
					source,
					resources,
					self.0.arg.memory_sampling_interval,
					checkpoint,
				)?;
				*self.0.accounting.lock().await = Some(accounting);
			}
		}
		self.0.activated.store(true, Ordering::Relaxed);

		// Schedule the duration limit.
		let duration = self.0.arg.resources.max_duration;
		#[cfg(target_os = "linux")]
		let duration = {
			let now = std::time::SystemTime::now();
			if let Some(deadline) = duration.and_then(|duration| now.checked_add(duration)) {
				self.0.deadline.set(deadline).ok();
			}
			self.0
				.deadline
				.get()
				.map(|deadline| deadline.duration_since(now).unwrap_or_default())
				.or(duration)
		};
		if let Some(duration) = duration {
			let state = Arc::downgrade(&self.0);
			tokio::spawn(async move {
				tokio::time::sleep(duration).await;
				let Some(state) = state.upgrade() else {
					return;
				};
				let sandbox = Sandbox(state);
				if let Err(error) = sandbox.destroy().await {
					tracing::warn!(
						error = %error,
						"failed to destroy a sandbox after its maximum duration"
					);
				}
			});
		}

		Ok(())
	}

	/// Return the current sandbox resource usage without stopping accounting, or `None` when the sandbox has no accounting.
	#[cfg(target_os = "linux")]
	pub async fn usage(&self) -> tg::Result<Option<tg::sandbox::Usage>> {
		let mut accounting = self.0.accounting.lock().await;
		let Some(accounting) = accounting.as_mut() else {
			return Ok(None);
		};
		let usage = accounting.usage().await?;
		Ok(Some(usage))
	}

	#[cfg(target_os = "linux")]
	async fn finish_accounting(&self) -> tg::Result<Option<tg::sandbox::Usage>> {
		let mut accounting = self.0.accounting.lock().await;
		let Some(accounting) = accounting.as_mut() else {
			return Ok(None);
		};
		let usage = accounting.finish().await?;
		Ok(Some(usage))
	}

	#[cfg(target_os = "macos")]
	pub async fn usage(&self) -> tg::Result<Option<tg::sandbox::Usage>> {
		Ok(None)
	}

	#[cfg(target_os = "macos")]
	async fn finish_accounting(&self) -> tg::Result<Option<tg::sandbox::Usage>> {
		Ok(None)
	}

	#[must_use]
	pub fn backend(&self) -> &Backend {
		&self.0.arg.backend
	}

	#[must_use]
	pub fn index(&self) -> u64 {
		self.0.arg.index
	}

	/// Return the host process ID of the sandbox launcher.
	#[must_use]
	pub fn pid(&self) -> u32 {
		self.0.pid
	}

	/// Get the sandbox's root directory, beneath which the paths that a process in the sandbox names resolve, for a sandbox in Linux namespaces that has not stopped.
	#[cfg(target_os = "linux")]
	#[must_use]
	pub fn root(&self) -> Option<Arc<std::os::fd::OwnedFd>> {
		self.0.root.lock().unwrap().clone()
	}

	async fn listen(
		backend: &Backend,
		root_path: &Path,
	) -> tg::Result<(crate::server::Listener, Uri)> {
		#[cfg(target_os = "linux")]
		{
			match backend {
				Backend::Builtin | Backend::Bubblewrap { .. } | Backend::Gvisor { .. } => {
					Self::listen_unix(root_path).await
				},
				Backend::Seatbelt => {
					Err(tg::error!("seatbelt isolation is not supported on linux"))
				},
				Backend::CloudHypervisor(_) => Self::listen_cloud_hypervisor(root_path).await,
			}
		}

		#[cfg(not(target_os = "linux"))]
		{
			match backend {
				Backend::Builtin | Backend::Bubblewrap { .. } | Backend::Gvisor { .. } => {
					Err(tg::error!("container isolation is not supported on macos"))
				},
				Backend::Seatbelt => Self::listen_unix(root_path).await,
				Backend::CloudHypervisor(_) => {
					Err(tg::error!("vm isolation is not supported on macos"))
				},
			}
		}
	}

	async fn listen_unix(root_path: &Path) -> tg::Result<(crate::server::Listener, Uri)> {
		// Prepare the host socket directory.
		let host_path = Self::host_listen_path_from_root(root_path);
		tokio::fs::create_dir_all(host_path.parent().unwrap())
			.await
			.map_err(|error| tg::error!(!error, "failed to create the host path"))?;

		// Select the socket path for the platform.
		let host_path_string = host_path
			.to_str()
			.ok_or_else(|| tg::error!("invalid path"))?;
		let max_socket_path_len = if cfg!(target_os = "macos") {
			100
		} else {
			usize::MAX
		};

		if host_path_string.len() <= max_socket_path_len {
			std::fs::remove_file(&host_path).ok();
			let host_url = Uri::builder()
				.scheme("http+unix")
				.authority(host_path_string)
				.path("")
				.build()
				.map_err(|error| tg::error!(source = error, "failed to build the URL"))?;
			let listener = crate::server::Server::listen(&host_url).await?;
			let url = {
				#[cfg(target_os = "linux")]
				{
					let guest_path = Self::guest_listen_path_from_root(root_path);
					let guest_path = guest_path
						.to_str()
						.ok_or_else(|| tg::error!("invalid path"))?;
					Uri::builder()
						.scheme("http+unix")
						.authority(guest_path)
						.path("")
						.build()
						.map_err(|error| tg::error!(source = error, "failed to build the URL"))?
				}
				#[cfg(not(target_os = "linux"))]
				{
					Uri::builder()
						.scheme("http+unix")
						.authority(host_path_string)
						.path("")
						.build()
						.map_err(|error| tg::error!(!error, "failed to build the URL"))?
				}
			};
			Ok((listener, url))
		} else {
			let host_url = "http://localhost:0"
				.parse()
				.map_err(|error| tg::error!(source = error, "failed to parse the URL"))?;
			let listener = crate::server::Server::listen(&host_url).await?;
			let crate::server::Listener::Tcp(tcp) = &listener else {
				unreachable!();
			};
			let port = tcp
				.local_addr()
				.map_err(|error| tg::error!(!error, "failed to get the local address"))?
				.port();
			let url = format!("http://localhost:{port}")
				.parse()
				.map_err(|error| tg::error!(source = error, "failed to parse the URL"))?;
			Ok((listener, url))
		}
	}

	#[cfg(feature = "vsock")]
	#[allow(dead_code)]
	async fn listen_vsock() -> tg::Result<(crate::server::Listener, Uri)> {
		#[cfg(not(target_os = "linux"))]
		{
			Err(tg::error!("vsock requires linux"))
		}
		#[cfg(target_os = "linux")]
		{
			let port = 6748;
			let host_url = format!(
				"http+vsock://{}:{port}",
				self::cloud_hypervisor::VMADDR_CID_ANY
			)
			.parse()
			.map_err(|_| tg::error!("failed to parse host url"))?;
			let guest_url = format!(
				"http+vsock://{}:{port}",
				self::cloud_hypervisor::VMADDR_CID_ANY
			)
			.parse()
			.map_err(|_| tg::error!("failed to parse guest url"))?;
			let listener = crate::server::Server::listen(&host_url).await?;
			Ok((listener, guest_url))
		}
	}

	#[cfg(target_os = "linux")]
	async fn listen_cloud_hypervisor(
		root_path: &Path,
	) -> tg::Result<(crate::server::Listener, Uri)> {
		// Create the host socket directory.
		let port = 6748;
		let socket = format!(
			"{}_{port}",
			cloud_hypervisor::run::CLOUD_HYPERVISOR_VSOCK_SOCKET_NAME
		);
		let path = root_path.join("vm").join(socket);
		tokio::fs::create_dir_all(path.parent().unwrap())
			.await
			.map_err(|error| tg::error!(!error, "failed to create the vm directory"))?;

		// Create the host and guest URLs.
		let path = path.to_str().ok_or_else(|| tg::error!("invalid path"))?;
		let host_url = Uri::builder()
			.scheme("http+unix")
			.authority(path)
			.path("")
			.build()
			.map_err(|error| tg::error!(source = error, "failed to build the URL"))?;
		let guest_url = format!(
			"http+vsock://{}:{port}",
			self::cloud_hypervisor::VMADDR_CID_HOST
		)
		.parse()
		.map_err(|error| tg::error!(source = error, "failed to parse the URL"))?;

		// Create the listener.
		let listener = crate::server::Server::listen(&host_url).await?;

		Ok((listener, guest_url))
	}

	/// Shut down the sandbox server while retaining its resources for process error reporting and accounting.
	pub async fn shutdown(&self) -> tg::Result<()> {
		let _destroy = self.0.destroy.lock().await;
		self.0.stopped.store(true, Ordering::SeqCst);
		self.stop_process().await?;
		Ok(())
	}

	/// Get whether the sandbox can terminate, which is whether every process that can write the sandbox's files is gone once the sandbox process exits. For builtin, bubblewrap, and gVisor, the launcher runs the backend as PID 1 of a PID namespace, which the kernel empties before the launcher reaps it. For cloud-hypervisor, the only host processes that can write the sandbox's files are the virtiofsd helpers, which the launcher kills and reaps before it exits.
	#[must_use]
	pub fn can_terminate(&self) -> bool {
		#[cfg(target_os = "linux")]
		{
			matches!(
				self.0.arg.backend,
				Backend::Builtin
					| Backend::Bubblewrap { .. }
					| Backend::CloudHypervisor(_)
					| Backend::Gvisor { .. }
			)
		}
		#[cfg(not(target_os = "linux"))]
		{
			false
		}
	}

	/// Shut down the sandbox server while retaining its resources and directory, and return whether every process in the sandbox is gone, which holds once the sandbox process exits after a graceful shutdown for a sandbox that can terminate.
	pub async fn terminate(&self) -> tg::Result<bool> {
		if !self.can_terminate() {
			return Ok(false);
		}
		let _destroy = self.0.destroy.lock().await;
		self.0.stopped.store(true, Ordering::SeqCst);
		let graceful = self.stop_process().await?;
		Ok(graceful)
	}

	/// Stop the sandbox and settle its usage, keeping its directory so that a new sandbox with the same path can start on it.
	#[tracing::instrument(name = "sandbox.stop_physical", level = "debug", skip_all, fields(sandbox_index = self.index()), err(level = "debug"))]
	pub async fn stop(&self) -> tg::Result<Output> {
		let _destroy = self.0.destroy.lock().await;
		self.0.stopped.store(true, Ordering::SeqCst);
		let output = self.stop_inner().await?;

		// Release the sandbox's share of the storage budget, which keeps counting the directory's data and minimum, so that a sandbox that starts again on the directory reuses it.
		#[cfg(target_os = "linux")]
		drop(self.0.storage.lock().unwrap().take());

		Ok(output)
	}

	/// Stop the sandbox and settle its usage, then remove its storage.
	#[tracing::instrument(name = "sandbox.destroy_physical", level = "debug", skip_all, fields(sandbox_index = self.index()), err(level = "debug"))]
	pub async fn destroy(&self) -> tg::Result<Output> {
		let _destroy = self.0.destroy.lock().await;
		self.0.stopped.store(true, Ordering::SeqCst);
		let output = self.stop_inner().await?;

		// Release the sandbox's share of the storage budget without its minimum, so that the budget counts only the data that remains while the storage is removed.
		#[cfg(target_os = "linux")]
		if let Some(storage) = self.0.storage.lock().unwrap().take() {
			storage.discard();
		}

		#[cfg(target_os = "linux")]
		if self.0.arg.storage.is_some() {
			let path = Self::host_filesystem_path_from_root(&self.0.arg.path);
			let ids = &self.0.arg.resources.ids;
			unshare::remove(ids, &self.0.arg.tangram_path, &path)
				.await
				.map_err(|error| tg::error!(!error, "failed to remove the sandbox storage"))?;
		}
		Ok(output)
	}

	async fn stop_inner(&self) -> tg::Result<Output> {
		// Stop the sandbox process, then stop any descendants that outlive it.
		self.stop_process().await?;
		#[cfg(target_os = "macos")]
		self.0.cleanup.stop(self.0.arg.shutdown_timeout).await?;
		self.cleanup_cgroup().await?;
		#[cfg(target_os = "linux")]
		drop(self.0.namespaces.lock().unwrap().take());
		#[cfg(target_os = "linux")]
		drop(self.0.root.lock().unwrap().take());
		#[cfg(target_os = "linux")]
		self.stop_network().await?;

		// Settle the usage.
		let usage = self.finish_accounting().await?;

		let output = Output { usage };

		Ok(output)
	}

	/// Stop the sandbox process, and return whether it exited after a graceful shutdown.
	async fn stop_process(&self) -> tg::Result<bool> {
		if self.0.exit.borrow().is_some() {
			return Ok(false);
		}

		// Gracefully shut down the sandbox process.
		let result = tokio::time::timeout(self.0.arg.shutdown_timeout, async {
			self.0.client.shutdown().await?;
			self.wait_exit().await?;
			Ok::<_, tg::Error>(())
		})
		.await;
		if matches!(result, Ok(Ok(()))) {
			return Ok(true);
		}

		// Find the sandbox's processes before they lose their parent, because only a cgroup waits for them otherwise.
		#[cfg(target_os = "linux")]
		let descendants = if self.0.cgroup.lock().await.is_none() {
			crate::linux::descendants(self.0.pid)
		} else {
			Vec::new()
		};

		// Force the sandbox process to exit.
		drop(self.0.kill.lock().unwrap().take());
		self.wait_exit().await?;

		// Wait for the sandbox's processes to exit, which the exit of the sandbox process does not imply.
		#[cfg(target_os = "linux")]
		{
			let timeout = self.0.arg.cgroup_cleanup_timeout;
			tokio::task::spawn_blocking(move || crate::linux::wait_for_exit(&descendants, timeout))
				.await
				.map_err(|error| tg::error!(!error, "the process wait task panicked"))??;
		}

		Ok(false)
	}

	/// Stop the sandbox's network, because a network sidecar that holds host ports outlives a sandbox without a cgroup.
	#[cfg(target_os = "linux")]
	async fn stop_network(&self) -> tg::Result<()> {
		let network = self.0.network.lock().unwrap().take();
		tokio::task::spawn_blocking(move || drop(network))
			.await
			.map_err(|error| tg::error!(!error, "the network stop task panicked"))?;
		Ok(())
	}

	async fn wait_exit(&self) -> tg::Result<Option<std::process::ExitStatus>> {
		let mut exit = self.0.exit.clone();
		let status = exit
			.wait_for(Option::is_some)
			.await
			.map_err(|error| tg::error!(!error, "the sandbox process task ended"))?
			.clone()
			.unwrap()?;
		Ok(status)
	}

	#[cfg(target_os = "linux")]
	async fn cleanup_cgroup(&self) -> tg::Result<()> {
		let cgroup = self.0.cgroup.lock().await.take();
		let Some(cgroup) = cgroup else {
			return Ok(());
		};
		let cgroup = tokio::task::spawn_blocking(move || {
			cgroup.stop()?;
			Ok::<_, tg::Error>(cgroup)
		})
		.await
		.map_err(|error| tg::error!(!error, "the cgroup stop task panicked"))??;

		if let Some(accounting) = self.0.accounting.lock().await.as_mut() {
			accounting.usage().await?;
		}

		let usage = self.finish_accounting().await;
		tokio::task::spawn_blocking(move || cgroup.cleanup())
			.await
			.map_err(|error| tg::error!(!error, "the cgroup cleanup task panicked"))??;
		usage?;

		Ok(())
	}

	#[cfg(not(target_os = "linux"))]
	async fn cleanup_cgroup(&self) -> tg::Result<()> {
		Ok(())
	}

	#[must_use]
	pub fn create_process(&self) -> Process {
		let index = self.0.next_process_index.fetch_add(1, Ordering::Relaxed);
		assert_ne!(index, u64::MAX, "exhausted the process indexes");

		Process {
			index,
			stdin: (0, false),
		}
	}

	#[tracing::instrument(name = "sandbox.spawn_process", level = "debug", skip_all, fields(process_index = process.index, sandbox_index = self.index()), err(level = "debug"))]
	pub async fn spawn_process(&self, process: &Process, arg: SpawnArg) -> tg::Result<()> {
		let spawn_arg = crate::client::spawn::Arg {
			command: arg.command,
			index: process.index,
			token: arg.token.clone(),
			tty: arg.tty,
			url: arg.url,
		};
		if let Err(error) = self.0.client.spawn(spawn_arg).await {
			let status = self.0.exit.borrow().clone();
			let Some(status) = status else {
				return Err(error);
			};
			let status = status?;
			let stderr = match &self.0.stderr {
				Some(stderr) => stderr.tail(None).await,
				None => String::new(),
			};
			let error = tg::error!(
				!error,
				?status,
				%stderr,
				"failed to spawn a process in the sandbox"
			);
			return Err(self.termination_error(error).await);
		}
		Ok(())
	}

	pub async fn set_tty_size(
		&self,
		process: &Process,
		size: tg::process::tty::Size,
	) -> tg::Result<()> {
		let arg = crate::client::tty::SizeArg { size };
		self.0.client.set_tty_size(process.index, arg).await?;
		Ok(())
	}

	pub async fn read_stdio(
		&self,
		process: &Process,
		streams: Vec<tg::process::stdio::Stream>,
	) -> tg::Result<impl Stream<Item = tg::Result<crate::stdio::read::Event>> + Send + 'static>
	{
		let arg = crate::client::stdio::Arg { streams };
		self.0.client.read_stdio(process.index, arg).await
	}

	pub async fn write_stdio(
		&self,
		process: &Process,
		streams: Vec<tg::process::stdio::Stream>,
		input: impl Stream<Item = tg::Result<crate::stdio::read::Event>> + Send + 'static,
	) -> tg::Result<impl Stream<Item = tg::Result<crate::stdio::write::Event>> + Send + 'static>
	{
		let arg = crate::client::stdio::Arg { streams };
		self.0.client.write_stdio(process.index, arg, input).await
	}

	#[tracing::instrument(name = "sandbox.kill_process", level = "debug", skip_all, fields(process_index = process.index, sandbox_index = self.index(), signal = %signal), err(level = "debug"))]
	pub async fn kill_process(
		&self,
		process: &Process,
		signal: tg::process::Signal,
	) -> tg::Result<()> {
		let arg = crate::client::kill::Arg { signal };
		self.0.client.kill(process.index, arg).await?;
		Ok(())
	}

	/// Wait for the sandbox process to exit, and return the error that describes its exit if the sandbox was not stopped or destroyed.
	pub async fn wait(&self) -> tg::Result<()> {
		let status = self.wait_exit().await?;
		if self.0.stopped.load(Ordering::SeqCst) {
			return Ok(());
		}
		let stderr = match &self.0.stderr {
			Some(stderr) => stderr.tail(None).await,
			None => String::new(),
		};
		let error = tg::error!(?status, %stderr, "the sandbox process exited");
		let error = self.termination_error(error).await;
		Err(error)
	}

	pub async fn wait_process(
		&self,
		process: &Process,
	) -> tg::Result<impl Future<Output = tg::Result<u8>> + Send + 'static> {
		let future = match self.0.client.wait(process.index).await {
			Ok(future) => future,
			Err(error) => return Err(self.termination_error(error).await),
		};
		let sandbox = self.clone();
		Ok(async move {
			let result = future.await.and_then(|outcome| {
				outcome.ok_or_else(|| tg::error!("failed to wait for the process"))
			});

			match result {
				Ok(outcome) => Ok(outcome.status),
				Err(error) => Err(sandbox.termination_error(error).await),
			}
		})
	}

	async fn termination_error(&self, error: tg::Error) -> tg::Error {
		#[cfg(target_os = "linux")]
		if let Some(cgroup) = self.0.cgroup.lock().await.as_ref() {
			match cgroup.oom_kill() {
				Err(source) => {
					tracing::warn!(%source, "failed to read the sandbox OOM kill count");
				},
				Ok(0) => (),
				Ok(_) => {
					let error = match self.0.arg.memory.and_then(|memory| memory.max) {
						Some(memory_max) => tg::error!(
							!error,
							%memory_max,
							"the sandbox exceeded its memory max"
						),
						None => {
							tg::error!(!error, "the sandbox was killed by the out-of-memory killer")
						},
					};
					return error;
				},
			}
		}

		error
	}

	pub async fn reattach_process(&self, index: u64) -> tg::Result<Process> {
		let output = self
			.try_get_process(index)
			.await?
			.ok_or_else(|| tg::error!(%index,"the process is missing from the sandbox"))?;
		let process = Process {
			index: output.index,
			stdin: (output.stdin_position, output.stdin_closed),
		};
		Ok(process)
	}

	pub async fn try_get_process(
		&self,
		index: u64,
	) -> tg::Result<Option<crate::client::get::Output>> {
		self.0.client.try_get_process(index).await
	}
}

impl Process {
	#[must_use]
	pub fn stdin(&self) -> (u64, bool) {
		self.stdin
	}

	#[must_use]
	pub fn index(&self) -> u64 {
		self.index
	}
}

fn validate_resources(
	backend: &Backend,
	cpu: Option<tg::sandbox::Cpu>,
	memory: Option<tg::sandbox::Resource<u64>>,
) -> tg::Result<()> {
	if let Some(cpu) = cpu {
		cpu.threads()?;
	}
	if matches!(backend, Backend::CloudHypervisor(_)) {
		validate_vm_resources(cpu, memory)?;
	}
	if memory.is_some_and(|memory| memory.max == Some(0)) {
		return Err(tg::error!("sandbox memory must be greater than zero"));
	}
	Ok(())
}

fn validate_vm_resources(
	cpu: Option<tg::sandbox::Cpu>,
	memory: Option<tg::sandbox::Resource<u64>>,
) -> tg::Result<()> {
	if cpu.is_some_and(|cpu| {
		cpu.min.millis() > 0 || cpu.max.is_some_and(|max| max.millis() % 1000 != 0)
	}) || memory.is_some_and(|memory| memory.min > 0)
	{
		return Err(tg::error!(
			"resource minima and fractional CPUs require container isolation"
		));
	}
	Ok(())
}

fn validate_options(arg: &Arg) -> tg::Result<()> {
	if arg.resources.max_open_files == Some(0) {
		return Err(tg::error!(
			"the maximum number of container sandbox open files must be greater than zero"
		));
	}
	if arg.resources.max_pids == Some(0) {
		return Err(tg::error!(
			"the maximum number of container sandbox pids must be greater than zero"
		));
	}
	if matches!(arg.backend, Backend::Seatbelt) && arg.hostname.is_some() {
		return Err(tg::error!(
			"setting a hostname is not supported with seatbelt isolation"
		));
	}
	Ok(())
}

impl std::ops::Deref for Sandbox {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

#[cfg(target_os = "linux")]
fn create_network(arg: &Arg) -> tg::Result<Option<self::network::Network>> {
	let Some(network) = arg.network.as_ref() else {
		return Ok(None);
	};
	let ports = network.ports();
	match network {
		self::Network::Bridge(_) | self::Network::Default => {
			if self::network::root() {
				let dns = self::network::veth::setup(arg.firewall, &arg.dns)?;
				let guest = reserve_veth_guest(&arg.ip_pool)?;
				let network = self::network::veth::Network::new(
					arg.index,
					&arg.identity,
					arg.firewall,
					dns,
					guest,
					ports,
				)?;
				let network = self::network::Network::Veth(network);
				Ok(Some(network))
			} else {
				let options = self::network::pasta::Options {
					dns: arg.dns.clone(),
					executable: None,
					interface: None,
					ports: ports.to_owned(),
					startup_timeout: arg.network_startup_timeout,
				};
				let network = self::network::pasta::Network::new(options)?;
				let network = self::network::Network::Pasta(network);
				Ok(Some(network))
			}
		},
		self::Network::Host => Ok(Some(self::network::Network::Host)),
	}
}

#[cfg(target_os = "linux")]
fn reserve_veth_guest(pool: &self::network::ip::Pool) -> tg::Result<self::network::ip::Lease> {
	pool.try_reserve_in(
		self::network::veth::guest_ip_min(),
		self::network::veth::guest_ip_max(),
	)
	.map_err(|source| {
		tg::error!(
			!source,
			"failed to reserve a veth address in the bridge subnet"
		)
	})
}

fn validate(arg: &Arg) -> tg::Result<()> {
	// Validate the sandbox resources and mount targets.
	validate_resources(&arg.backend, arg.cpu, arg.memory)?;
	for resource in [arg.memory, arg.storage].into_iter().flatten() {
		resource.validate()?;
	}
	if !matches!(
		arg.backend,
		Backend::Builtin | Backend::Bubblewrap { .. } | Backend::Gvisor { .. }
	) && arg.storage.is_some()
	{
		return Err(tg::error!("storage bounds require container isolation"));
	}
	validate_options(arg)?;

	// Validate the mounts.
	let mut targets = BTreeSet::new();
	for mount in &arg.mounts {
		if !mount.source.is_absolute() {
			return Err(tg::error!(
				source = %mount.source.display(),
				"sandbox mount sources must be absolute paths"
			));
		}
		if !mount.target.is_absolute() {
			return Err(tg::error!(
				target = %mount.target.display(),
				"sandbox mount targets must be absolute paths"
			));
		}
		if mount.target == Path::new("/") {
			return Err(tg::error!(
				target = %mount.target.display(),
				"mounting to / is not supported"
			));
		}
		if mount
			.target
			.components()
			.any(|component| component == std::path::Component::ParentDir)
		{
			return Err(tg::error!(
				target = %mount.target.display(),
				"sandbox mount targets may not contain parent directory components"
			));
		}
		if ["/dev", "/proc", "/sys"]
			.iter()
			.any(|path| mount.target.starts_with(path))
		{
			return Err(tg::error!(
				target = %mount.target.display(),
				"sandbox mounts at or beneath /dev, /proc, and /sys are not supported"
			));
		}
		if !targets.insert(mount.target.clone()) {
			return Err(tg::error!(
				target = %mount.target.display(),
				"duplicate mount targets are not supported"
			));
		}
	}

	Ok(())
}

fn configuration_socket_path() -> PathBuf {
	"/opt/tangram/namespaces.sock".into()
}

#[cfg(test)]
mod resource_tests {
	use super::*;

	#[test]
	fn vm_resources_reject_promises_the_guest_cannot_enforce() {
		assert!(validate_vm_resources(Some(1.into()), Some(1_073_741_824.into())).is_ok());
		let fractional = tg::sandbox::Amount::from_millis(250).into();
		assert!(validate_vm_resources(Some(fractional), None).is_err());
		let reserved = tg::sandbox::Cpu::new(
			tg::sandbox::Amount::from_millis(250),
			tg::sandbox::Amount::from_millis(1000),
		);
		assert!(validate_vm_resources(Some(reserved), None).is_err());
		assert!(validate_vm_resources(None, Some(tg::sandbox::Resource::new(256, 1024))).is_err());
	}
}
