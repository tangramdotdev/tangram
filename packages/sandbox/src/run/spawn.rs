use {
	crate::Sandbox,
	indoc::indoc,
	std::{
		ffi::CStr,
		fmt::Write as _,
		io::Write as _,
		mem::MaybeUninit,
		os::{fd::AsRawFd as _, unix::net::UnixStream},
		path::{Path, PathBuf},
	},
	tangram_client::prelude::*,
	tokio::io::AsyncReadExt as _,
};

const DEFAULT_USER_BUFFER_SIZE: usize = 16 * 1024;
const SYNTHESIZED_USER_HOME: &str = "/home/user";
const SYNTHESIZED_USER_NAME: &str = "user";

#[derive(Debug, Eq, PartialEq)]
struct User {
	gid: libc::gid_t,
	home: PathBuf,
	name: String,
	uid: libc::uid_t,
}

enum UserQuery {
	#[cfg(test)]
	Record(User),

	Uid(libc::uid_t),
}

pub(crate) struct Output {
	pub filesystem: Option<crate::filesystem::Filesystem>,
	pub launcher: super::Launcher,
	pub mounts: Vec<(PathBuf, bool)>,
	pub storage: Option<crate::budget::Allocation>,
}

pub(crate) async fn spawn(
	arg: &crate::Arg,
	serve_arg: &crate::serve::Arg,
	network: Option<&mut crate::network::Network>,
	cgroup: Option<&crate::cgroup::Cgroup>,
	deadline: tokio::time::Instant,
) -> tg::Result<Output> {
	// Prepare the network pair.
	let isolation = &arg.resources;
	let mut veth = match network.as_deref() {
		Some(crate::network::Network::Veth(network)) => {
			let bridge_name = network.bridge_name().to_owned();
			Some(
				tokio::task::spawn_blocking(move || crate::network::veth::Pair::new(&bridge_name))
					.await
					.map_err(|error| tg::error!(!error, "the veth creation task panicked"))??,
			)
		},
		_ => None,
	};

	// Allocate the filesystem resources.
	let filesystem_inodes = isolation.max_filesystem_inodes;
	let storage = match (arg.storage, &arg.storage_pool) {
		(Some(resource), Some(pool)) => {
			Some(pool.allocate(resource, isolation.filesystem_project_id)?)
		},
		(Some(_), None) => return Err(tg::error!("storage limits require a runner storage pool")),
		(None, _) => None,
	};
	let filesystem_size = storage
		.as_ref()
		.map(crate::budget::Allocation::limit)
		.or(isolation.max_filesystem_size);
	let filesystem_limited = filesystem_inodes.is_some() || filesystem_size.is_some();
	if filesystem_limited && matches!(isolation.ids, crate::Ids::Rootless(_)) {
		return Err(tg::error!(
			"filesystem limits are not supported with rootless identity maps"
		));
	}
	let filesystem_separate = filesystem_limited || matches!(isolation.ids, crate::Ids::Mapped(_));
	let filesystem_path = if filesystem_separate {
		Sandbox::host_filesystem_path_from_root(&arg.path)
	} else {
		arg.path.clone()
	};
	if filesystem_limited {
		let project = isolation.filesystem_project_id.ok_or_else(|| {
			tg::error!("missing a project ID for the limited container filesystem")
		})?;
		crate::filesystem::create(
			&filesystem_path,
			project,
			filesystem_size,
			filesystem_inodes,
		)?;
	} else if filesystem_separate {
		crate::filesystem::create_directory(&filesystem_path)?;
	}
	if let Some(storage) = &storage {
		let project = isolation.filesystem_project_id.unwrap();
		let control = crate::filesystem::control(&filesystem_path, project)?;
		storage.bind(control)?;
	}

	// Prepare the sandbox directories and identity.
	prepare_sandbox_directory(&arg.path, &filesystem_path, filesystem_separate)?;
	let user = workload_user(&isolation.ids)?;
	prepare_etc_files(&arg.path, network.as_deref(), &user)?;
	let user_namespace = prepare_user_namespace(isolation, &user)?;

	// Open the runner's view of a filesystem that the workload sees through an ID-mapped mount, so that its files keep their host ownership during cleanup.
	let host_filesystem = if matches!(isolation.ids, crate::Ids::Mapped(_)) {
		let fd = crate::filesystem::open(&filesystem_path).map_err(|error| {
			tg::error!(
				!error,
				"subordinate identities require CAP_SYS_ADMIN in the backing filesystem's user namespace"
			)
		})?;
		Some(crate::filesystem::Filesystem::new(fd))
	} else {
		None
	};

	// Create the filesystem control socket.
	let (filesystem_sendfd, filesystem_recvfd) = if filesystem_separate {
		let (sendfd, recvfd) = rustix::net::socketpair(
			rustix::net::AddressFamily::UNIX,
			rustix::net::SocketType::STREAM,
			rustix::net::SocketFlags::CLOEXEC,
			None,
		)
		.map_err(|error| tg::error!(!error, "failed to create the filesystem socket pair"))?;
		(Some(sendfd), Some(recvfd))
	} else {
		(None, None)
	};

	// Describe the prepared Tangram filesystem and workload independently of the launcher's CLI.
	let mut mounts = crate::mount::Arg {
		nodev: true,
		nosuid: true,
		overlay_sources: vec![arg.rootfs_path.clone()],
		overlays: vec![crate::mount::Overlay {
			target: "/".into(),
			upperdir: Sandbox::host_upper_path_from_root(&filesystem_path),
			workdir: Sandbox::host_work_path_from_root(&filesystem_path),
		}],
		..Default::default()
	};
	let mut add_mount =
		|source: PathBuf, target: PathBuf, readonly: bool, fd: Option<std::os::fd::RawFd>| {
			let mount = crate::mount::Bind {
				devices: false,
				fd,
				source,
				target,
			};
			if readonly {
				mounts.ro_binds.push(mount);
			} else {
				mounts.binds.push(mount);
			}
		};
	add_mount(
		Sandbox::host_tmp_path_from_root(&filesystem_path),
		Sandbox::guest_tmp_path_from_root(&arg.path),
		false,
		None,
	);
	add_mount(
		Sandbox::host_passwd_path_from_root(&arg.path),
		"/etc/passwd".into(),
		true,
		None,
	);
	add_mount(
		Sandbox::host_nsswitch_path_from_root(&arg.path),
		"/etc/nsswitch.conf".into(),
		true,
		None,
	);
	add_mount(
		arg.store_path.clone(),
		Sandbox::guest_store_path_from_host_store_path(&arg.store_path),
		true,
		None,
	);
	add_mount(
		arg.tangram_image_path.clone(),
		Sandbox::guest_libexec_tangram_path(),
		true,
		None,
	);
	add_mount(
		arg.tangram_socket_path
			.clone()
			.ok_or_else(|| tg::error!("missing the tangram socket path"))?,
		Sandbox::guest_tangram_socket_path_from_root(&arg.path),
		false,
		None,
	);
	add_mount(
		Sandbox::host_output_path_from_root(&filesystem_path),
		Sandbox::guest_output_path_from_root(&arg.path),
		false,
		None,
	);
	if !matches!(serve_arg.url.scheme(), Some("http+stdio" | "http+fd")) {
		add_mount(
			Sandbox::host_listen_path_from_root(&arg.path),
			Sandbox::guest_listen_path_from_root(&arg.path),
			false,
			None,
		);
	}

	// Bind the namespace socket, the resolver configuration, and the user mounts.
	if arg.prepare || arg.backend.sends_root() {
		let source = arg.path.join("namespaces.sock");
		add_mount(source, crate::configuration_socket_path(), true, None);
	}
	if arg.prepare {
		let resolver = Sandbox::host_resolv_conf_path_from_root(&arg.path);
		if !resolver.exists() {
			std::fs::write(&resolver, "").map_err(|error| {
				tg::error!(!error, "failed to stage the resolver configuration")
			})?;
		}
	}
	let resolv_conf_path = Sandbox::host_resolv_conf_path_from_root(&arg.path);
	if resolv_conf_path.exists() {
		add_mount(resolv_conf_path, "/etc/resolv.conf".into(), true, None);
	}
	for (index, mount) in arg.mounts.iter().enumerate() {
		let fd = arg
			.mount_sources
			.fds
			.get(index)
			.map(std::os::fd::AsRawFd::as_raw_fd);
		add_mount(
			mount.source.clone(),
			mount.target.clone(),
			mount.readonly,
			fd,
		);
	}

	// Mount the root filesystem directories that the user mounts cover.
	for target in crate::guest::covered_rootfs_directories(&arg.rootfs_path, &arg.mounts) {
		let source = crate::guest::rootfs_path(&arg.rootfs_path, &target);
		add_mount(source, target, true, None);
	}

	// Create the network launch configuration.
	let network_arg = match network.as_deref() {
		None => None,
		Some(crate::network::Network::Host) => Some(crate::run::Network::Host),
		Some(crate::network::Network::Pasta(network)) => Some(crate::run::Network::Pasta {
			fd: network
				.guest_pipe()
				.ok_or_else(|| tg::error!("missing the pasta synchronization descriptor"))?
				.as_raw_fd(),
		}),
		Some(crate::network::Network::Veth(network)) => Some(crate::run::Network::Veth {
			fd: veth
				.as_ref()
				.unwrap()
				.guest_pipe
				.as_ref()
				.unwrap()
				.as_raw_fd(),
			gateway: network.gateway_ip(),
			guest: network.guest_ip(),
			name: veth.as_ref().unwrap().guest_name.clone(),
		}),
		Some(crate::network::Network::Passt(_) | crate::network::Network::Tap(_)) => {
			return Err(tg::error!("unsupported Linux setup network"));
		},
	};

	// Create the sandbox init command.
	let mut arguments = vec![
		Sandbox::guest_tangram_path_from_host_tangram_path(&arg.tangram_path).into_os_string(),
		"sandbox".into(),
		"init".into(),
		"--backend".into(),
		arg.backend.kind().name().into(),
		"--output-path".into(),
		serve_arg.output_path.clone().into_os_string(),
		"--url".into(),
		serve_arg.url.to_string().into(),
		"--tangram-path".into(),
		serve_arg.tangram_path.clone().into_os_string(),
	];
	if let Some(path) = &serve_arg.namespaces {
		arguments.extend(["--namespaces".into(), path.clone().into_os_string()]);
	}
	arguments.extend(
		crate::util::http2_args(&serve_arg.http2)
			.into_iter()
			.map(Into::into),
	);
	for path in &serve_arg.library_paths {
		arguments.extend(["--library-path".into(), path.clone().into_os_string()]);
	}

	// Create the process environment.
	let environment = std::collections::BTreeMap::from([
		("HOME".into(), user.home.clone().into_os_string()),
		(
			"SSL_CERT_DIR".into(),
			Sandbox::guest_ssl_cert_dir().into_os_string(),
		),
	]);

	// Encode the process launch configuration.
	let arguments = arguments
		.into_iter()
		.map(|argument: std::ffi::OsString| {
			argument
				.into_string()
				.map_err(|_| tg::error!("sandbox launch arguments must be valid UTF-8"))
		})
		.collect::<tg::Result<Vec<_>>>()?;
	let environment = environment
		.into_iter()
		.map(|(key, value): (std::ffi::OsString, std::ffi::OsString)| {
			let key = key
				.into_string()
				.map_err(|_| tg::error!("sandbox launch environment names must be valid UTF-8"))?;
			let value = value
				.into_string()
				.map_err(|_| tg::error!("sandbox launch environment values must be valid UTF-8"))?;
			Ok((key, value))
		})
		.collect::<tg::Result<_>>()?;
	let command_arg = crate::run::Command {
		args: arguments,
		cwd: "/".into(),
		env: environment,
	};
	let cgroup_readonly = isolation.cgroup_readonly || cgroup.is_none();
	let cgroup_delegate = !cgroup_readonly;

	// Select the launcher cgroup, creating a guest cgroup with the enabled controllers when the guest can create cgroups, and open it for the launcher to enter.
	let launcher_cgroup = match cgroup {
		Some(cgroup) if cgroup_delegate => {
			let handle = cgroup.handle()?;
			handle.enable_controllers()?;
			Some(cgroup.child(crate::cgroup::GUEST)?)
		},
		Some(cgroup) => Some(cgroup.handle()?),
		None => None,
	};
	let launcher_cgroup = launcher_cgroup
		.as_ref()
		.map(crate::cgroup::Handle::open_fd)
		.transpose()?;

	let options = crate::run::Options {
		affinity: cgroup
			.and_then(crate::cgroup::Cgroup::affinity)
			.map(<[usize]>::to_vec),
		cgroup_delegate,
		cgroup_fd: launcher_cgroup
			.as_ref()
			.map(std::os::fd::AsRawFd::as_raw_fd),
		cgroup_readonly,
		filesystem_fd: filesystem_sendfd
			.as_ref()
			.map(std::os::fd::AsRawFd::as_raw_fd),
		filesystem_path: filesystem_separate.then_some(filesystem_path.clone()),
		fuse_fd: arg.fuse_fd.as_ref().map(std::os::fd::AsRawFd::as_raw_fd),
		fuse_path: arg.fuse_fd.as_ref().map(|_| arg.store_path.clone()),
		index: arg.index,
		mount_mapping: arg.mount_sources.mapping,
		mounts,
		network: network_arg,
		nice: arg.nice,
		rlimit_nofile: isolation.max_open_files,
		user_namespace_fd: user_namespace.as_ref().map(|(_, guest)| guest.as_raw_fd()),
		..Default::default()
	};

	// Select the backend isolation inputs.
	let backend = match &arg.backend {
		crate::Backend::Builtin => crate::run::Backend::Builtin(crate::builtin::run::Arg {
			as_pid_1: true,
			gid: user.gid,
			hostname: arg.hostname.clone(),
			root: None,
			seccomp: isolation.seccomp,
			uid: user.uid,
		}),
		crate::Backend::Bubblewrap { path } => {
			crate::run::Backend::Bubblewrap(crate::bubblewrap::run::Arg {
				as_pid_1: true,
				gid: user.gid,
				hostname: arg.hostname.clone(),
				path: path.clone(),
				root: None,
				seccomp: isolation.seccomp,
				uid: user.uid,
			})
		},
		crate::Backend::Gvisor { path, platform } => {
			crate::run::Backend::Gvisor(crate::gvisor::run::Arg {
				gid: user.gid,
				hostname: arg.hostname.clone(),
				path: path.clone(),
				platform: *platform,
				uid: user.uid,
				..Default::default()
			})
		},
		crate::Backend::CloudHypervisor(_) | crate::Backend::Seatbelt => unreachable!(),
	};
	let launch = crate::run::Arg {
		backend,
		command: command_arg,
		options,
	};

	// Create the launcher, which receives the control descriptors with its configuration.
	let mut command = tokio::process::Command::new(&arg.tangram_path);
	let config = crate::run::configure_command(&mut command, &launch)?;

	// Continue into the builtin sandbox init in the launcher's process instead of executing it.
	if matches!(arg.backend, crate::Backend::Builtin) {
		command.arg("--in-process");

		// Give the detachable launcher a session independent of the runner.
		// SAFETY: The child calls only async-signal-safe functions before exec.
		unsafe {
			command.pre_exec(|| {
				if libc::setsid() < 0 {
					return Err(std::io::Error::last_os_error());
				}
				Ok(())
			});
		}
	} else {
		command.process_group(0);
	}

	// Keep the launcher outside the server's terminal process group during Ctrl-C shutdown.
	command
		.kill_on_drop(!matches!(arg.backend, crate::Backend::Builtin))
		.stdout(std::process::Stdio::piped())
		.stderr(std::process::Stdio::piped());

	// Spawn the launcher and install the identity maps.
	let launcher = crate::run::spawn_launcher(command, config, Some(deadline)).await?;
	if let Some((host, guest)) = user_namespace {
		drop(guest);
		match &isolation.ids {
			crate::Ids::Mapped(maps) => {
				// Map the overlay lower layers too, so that copy-up preserves the runner's on-disk ownership.
				let paths = std::iter::once(&filesystem_path)
					.chain(&launch.options.mounts.overlay_sources)
					.collect::<Vec<_>>();
				configure_mapped_user_namespace(host, maps, &paths).await?;
			},
			crate::Ids::Rootless(maps) => {
				configure_rootless_user_namespace(host, maps).await?;
			},
			crate::Ids::Single => {
				return Err(tg::error!("a sandbox with a single identity has no maps"));
			},
		}
	}

	// Complete the network setup.
	drop(filesystem_sendfd);
	if let Some(crate::network::Network::Pasta(network)) = network {
		network.take_guest_pipe();
		let pid = launcher
			.process
			.id()
			.ok_or_else(|| tg::error!("no child pid available"))?;
		let pid = i32::try_from(pid).map_err(|error| tg::error!(!error, "invalid child pid"))?;
		let pasta_cgroup = match cgroup {
			Some(cgroup) if launch.options.cgroup_delegate => {
				Some(cgroup.child(crate::cgroup::SIDECARS)?)
			},
			Some(cgroup) => Some(cgroup.handle()?),
			None => None,
		};
		let directory = pasta_cgroup
			.as_ref()
			.map(crate::cgroup::Handle::open_fd)
			.transpose()?;
		network
			.start_netns(pid, |command| {
				if let Some(directory) = &directory {
					crate::cgroup::enter_before_exec(command, directory.as_raw_fd());
				}
			})
			.await?;
	}
	if let Some(veth) = veth.as_mut() {
		drop(veth.guest_pipe.take());
		let pid = launcher
			.process
			.id()
			.ok_or_else(|| tg::error!("no child pid available"))?;
		let pid = i32::try_from(pid).map_err(|error| tg::error!(!error, "invalid child pid"))?;
		veth.connect(pid).await?;
	}

	// The child prepares its filesystem only after the network handshake completes.
	let filesystem = match filesystem_recvfd {
		Some(fd) => Some(crate::filesystem::Filesystem::new(
			tokio::task::spawn_blocking(move || crate::filesystem::receive(&fd))
				.await
				.map_err(|error| tg::error!(!error, "the filesystem task panicked"))??,
		)),
		None => None,
	};
	let filesystem = host_filesystem.or(filesystem);

	// Create the launch output.
	let output = Output {
		filesystem,
		launcher,
		mounts: launch
			.options
			.mounts
			.binds
			.iter()
			.map(|mount| (mount.target.clone(), false))
			.chain(
				launch
					.options
					.mounts
					.ro_binds
					.iter()
					.map(|mount| (mount.target.clone(), true)),
			)
			.collect(),
		storage,
	};

	Ok(output)
}

fn prepare_sandbox_directory(
	sandbox_path: &Path,
	filesystem_path: &Path,
	filesystem_separate: bool,
) -> tg::Result<()> {
	// Create the sandbox directories.
	let mut paths = vec![Sandbox::host_etc_path_from_root(sandbox_path)];
	if !filesystem_separate {
		paths.extend([
			Sandbox::host_output_path_from_root(filesystem_path),
			Sandbox::host_scratch_path_from_root(filesystem_path),
			Sandbox::host_tmp_path_from_root(filesystem_path),
			Sandbox::host_upper_path_from_root(filesystem_path),
			Sandbox::host_work_path_from_root(filesystem_path),
		]);
	}
	for path in paths {
		std::fs::create_dir_all(&path).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the sandbox path"),
		)?;
	}

	// Set the filesystem directory permissions.
	if !filesystem_separate {
		let permissions =
			<std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o1777);
		let tmp_path = Sandbox::host_tmp_path_from_root(filesystem_path);
		std::fs::set_permissions(&tmp_path, permissions).map_err(|error| {
			tg::error!(
				!error,
				path = %tmp_path.display(),
				"failed to set sandbox path permissions"
			)
		})?;
		let upper_path = Sandbox::host_upper_path_from_root(filesystem_path);
		let tangram_path = upper_path.join("opt/tangram");
		std::fs::create_dir_all(&tangram_path).map_err(|error| {
			tg::error!(
				!error,
				path = %tangram_path.display(),
				"failed to create the sandbox path"
			)
		})?;
	}

	Ok(())
}

fn prepare_user_namespace(
	isolation: &crate::Resources,
	user: &User,
) -> tg::Result<Option<(UnixStream, UnixStream)>> {
	// Validate that the maps contain the workload's identities, which the rootless layout maps to the runner's identities.
	let contained = match &isolation.ids {
		crate::Ids::Mapped(maps) => user.uid < maps.uid.count && user.gid < maps.gid.count,
		crate::Ids::Rootless(_) => true,
		crate::Ids::Single => return Ok(None),
	};
	if !contained {
		return Err(tg::error!(
			gid = %user.gid,
			uid = %user.uid,
			"the container identity maps do not contain the workload identities"
		));
	}

	// Create the namespace synchronization socket.
	let output = UnixStream::pair()
		.map_err(|error| tg::error!(!error, "failed to create a user namespace socket pair"))?;

	Ok(Some(output))
}

pub(crate) fn inherit_fd(command: &mut tokio::process::Command, raw: libc::c_int) {
	// SAFETY: The pre_exec closure only calls async-signal-safe operations.
	unsafe {
		command.pre_exec(move || {
			let flags = libc::fcntl(raw, libc::F_GETFD);
			if flags < 0 {
				return Err(std::io::Error::last_os_error());
			}
			if libc::fcntl(raw, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
				return Err(std::io::Error::last_os_error());
			}
			Ok(())
		});
	}
}

async fn configure_mapped_user_namespace(
	socket: UnixStream,
	maps: &crate::IdMaps,
	paths: &[&PathBuf],
) -> tg::Result<()> {
	// Install the maps once the launcher has created its user namespace.
	let (socket, pid) = wait_for_user_namespace(socket).await?;
	crate::ids::write_mapped(pid, maps).await?;

	// Send the ID-mapped mounts, which also releases the user namespace.
	let namespace = std::fs::File::open(format!("/proc/{pid}/ns/user"))
		.map_err(|error| tg::error!(!error, "failed to open the workload user namespace"))?
		.into();
	let socket = socket.into();
	for path in paths {
		let filesystem = crate::filesystem::open_mapped(path, &namespace)?;
		crate::filesystem::send(&socket, &filesystem)?;
	}

	Ok(())
}

async fn configure_rootless_user_namespace(
	socket: UnixStream,
	maps: &crate::IdMaps,
) -> tg::Result<()> {
	// Install the maps once the launcher has created its user namespace.
	let (mut socket, pid) = wait_for_user_namespace(socket).await?;
	crate::ids::write_rootless(pid, maps).await?;

	// Release the user namespace.
	socket
		.write_all(&[0])
		.map_err(|error| tg::error!(!error, "failed to release the user namespace"))?;

	Ok(())
}

/// Wait for the launcher to send the process ID of its new user namespace, and return the socket in blocking mode.
async fn wait_for_user_namespace(socket: UnixStream) -> tg::Result<(UnixStream, libc::pid_t)> {
	socket
		.set_nonblocking(true)
		.map_err(|error| tg::error!(!error, "failed to configure the identity socket"))?;
	let mut socket = tokio::net::UnixStream::from_std(socket)
		.map_err(|error| tg::error!(!error, "failed to register the identity socket"))?;
	let mut buffer = [0; std::mem::size_of::<libc::pid_t>()];
	socket
		.read_exact(&mut buffer)
		.await
		.map_err(|error| tg::error!(!error, "failed to wait for the user namespace"))?;
	let pid = libc::pid_t::from_ne_bytes(buffer);
	let socket = socket
		.into_std()
		.map_err(|error| tg::error!(!error, "failed to deregister the identity socket"))?;
	socket
		.set_nonblocking(false)
		.map_err(|error| tg::error!(!error, "failed to configure the identity socket"))?;
	Ok((socket, pid))
}

fn prepare_etc_files(
	sandbox_path: &Path,
	network: Option<&crate::network::Network>,
	user: &User,
) -> tg::Result<()> {
	// Write the passwd file.
	let passwd = render_passwd(user);
	std::fs::write(Sandbox::host_passwd_path_from_root(sandbox_path), passwd)
		.map_err(|error| tg::error!(!error, "failed to write /etc/passwd"))?;

	// Write the name service configuration.
	let nsswitch = indoc!(
		"
			passwd: files compat
			shadow: files compat
			hosts: files dns compat
		"
	);
	std::fs::write(
		Sandbox::host_nsswitch_path_from_root(sandbox_path),
		nsswitch,
	)
	.map_err(|error| tg::error!(!error, "failed to write /etc/nsswitch.conf"))?;

	// Write the resolver configuration.
	match network {
		Some(crate::network::Network::Host) if Path::new("/etc/resolv.conf").exists() => {
			let path = Sandbox::host_resolv_conf_path_from_root(sandbox_path);
			std::fs::copy("/etc/resolv.conf", path)
				.map_err(|error| tg::error!(!error, "failed to stage /etc/resolv.conf"))?;
		},
		Some(network) => {
			if let Some(contents) = resolv_conf(network) {
				let path = Sandbox::host_resolv_conf_path_from_root(sandbox_path);
				std::fs::write(path, contents)
					.map_err(|error| tg::error!(!error, "failed to stage /etc/resolv.conf"))?;
			}
		},
		None => (),
	}

	Ok(())
}

/// Render the resolver configuration of a network that provides its own DNS servers.
pub(crate) fn resolv_conf(network: &crate::network::Network) -> Option<String> {
	match network {
		crate::network::Network::Pasta(_) => Some(format!(
			"nameserver {}\n",
			crate::network::pasta::DNS_FORWARD_IP
		)),
		crate::network::Network::Veth(network) => {
			let mut contents = String::new();
			for server in network.dns() {
				use std::fmt::Write as _;
				writeln!(&mut contents, "nameserver {server}").unwrap();
			}
			Some(contents)
		},
		_ => None,
	}
}

fn render_passwd(user: &User) -> String {
	let mut passwd = String::from(
		"root:!:0:0:root:/root:/bin/false\nnobody:!:65534:65534:nobody:/nonexistent:/bin/false\n",
	);
	if user.uid != 0 && user.uid != 65534 {
		writeln!(
			passwd,
			"{}:!:{}:{}:{}:{}:/bin/false",
			user.name,
			user.uid,
			user.gid,
			user.name,
			user.home.display(),
		)
		.unwrap();
	}
	passwd
}

/// Get the user that a sandbox's workload runs as, which is root, as in a container, except in the mapped layout of a runner that is not root, whose ID-mapped mounts would store a root workload's files as the host's root, and which keeps the runner's user.
fn workload_user(ids: &crate::Ids) -> tg::Result<User> {
	// SAFETY: This function has no preconditions.
	let root = unsafe { libc::geteuid() } == 0;
	match ids {
		crate::Ids::Mapped(_) if !root => runner_user(),
		crate::Ids::Mapped(_) | crate::Ids::Rootless(_) | crate::Ids::Single => {
			let user = User {
				gid: 0,
				home: "/root".into(),
				name: "root".to_owned(),
				uid: 0,
			};
			Ok(user)
		},
	}
}

/// Get the user that runs the runner.
fn runner_user() -> tg::Result<User> {
	// SAFETY: These functions have no preconditions.
	let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
	user_with_ids(uid, gid)
}

/// Get the user with the IDs from the user database, or a user with a synthesized name and home directory if the database has no record of the user, such as on a host without `/etc/passwd`.
fn user_with_ids(uid: libc::uid_t, gid: libc::gid_t) -> tg::Result<User> {
	let query = UserQuery::Uid(uid);
	let user = try_resolve_user_with_checkpoint(&query, || {})?.unwrap_or_else(|| User {
		gid,
		home: SYNTHESIZED_USER_HOME.into(),
		name: SYNTHESIZED_USER_NAME.to_owned(),
		uid,
	});
	Ok(user)
}

/// Get the name of the user that runs the runner, if the user database has a record of the user.
pub(crate) fn try_user_name() -> tg::Result<Option<String>> {
	// SAFETY: This function has no preconditions.
	let uid = unsafe { libc::getuid() };
	let query = UserQuery::Uid(uid);
	let user = try_resolve_user_with_checkpoint(&query, || {})?;
	let name = user.map(|user| user.name);
	Ok(name)
}

fn try_resolve_user_with_checkpoint(
	query: &UserQuery,
	checkpoint: impl FnOnce(),
) -> tg::Result<Option<User>> {
	// Determine the initial buffer size.
	// SAFETY: This function has no preconditions.
	let configured_buffer_size = unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) };
	let mut buffer_size = usize::try_from(configured_buffer_size)
		.ok()
		.filter(|size| *size > 0)
		.unwrap_or(DEFAULT_USER_BUFFER_SIZE);

	loop {
		let mut buffer = vec![0u8; buffer_size];
		let mut passwd = MaybeUninit::<libc::passwd>::uninit();
		let mut result = std::ptr::null_mut();

		// Resolve the record.
		// SAFETY: The name pointer, output pointers, and buffer are valid for the call.
		let status = unsafe {
			match query {
				#[cfg(test)]
				UserQuery::Record(user) => tests::resolve_record(user, &mut passwd, &mut buffer, &mut result),

				UserQuery::Uid(uid) => libc::getpwuid_r(
					*uid,
					passwd.as_mut_ptr(),
					buffer.as_mut_ptr().cast(),
					buffer.len(),
					&raw mut result,
				),
			}
		};
		if status == libc::ERANGE {
			buffer_size = buffer_size
				.checked_mul(2)
				.ok_or_else(|| tg::error!("the user record is too large"))?;
			continue;
		}

		// Treat the statuses that the lookup may report for a missing record or a missing database, such as a host without `/etc/passwd`, as no record.
		if matches!(
			status,
			0 | libc::ENOENT | libc::ESRCH | libc::EBADF | libc::EPERM
		) && result.is_null()
		{
			return Ok(None);
		}
		if status != 0 {
			let error = std::io::Error::from_raw_os_error(status);
			return Err(tg::error!(!error, "failed to resolve the user"));
		}

		// Copy the record while its buffer is live.
		// SAFETY: A successful lookup with a non-null result initialized the passwd record.
		let passwd = unsafe { passwd.assume_init() };

		// SAFETY: A successful lookup returned a NUL-terminated string backed by the live buffer.
		let name = unsafe { CStr::from_ptr(passwd.pw_name) }
			.to_string_lossy()
			.into_owned();

		// SAFETY: A successful lookup returned a NUL-terminated string backed by the live buffer.
		let home = unsafe { CStr::from_ptr(passwd.pw_dir) };
		checkpoint();
		let home = home.to_string_lossy().into_owned();
		let user = User {
			gid: passwd.pw_gid,
			home: PathBuf::from(home),
			name,
			uid: passwd.pw_uid,
		};

		return Ok(Some(user));
	}
}

#[cfg(test)]
mod tests {
	use {
		super::*,
		std::{ffi::CString, os::unix::ffi::OsStrExt as _, sync::Arc},
	};

	#[test]
	fn concurrent_user_resolution_owns_the_passwd_record() {
		// Create the passwd records.
		let expected = User {
			gid: 0,
			home: PathBuf::from("/root"),
			name: "root".to_owned(),
			uid: 0,
		};
		let root = UserQuery::Record(User {
			gid: expected.gid,
			home: expected.home.clone(),
			name: expected.name.clone(),
			uid: expected.uid,
		});
		let bin = UserQuery::Record(User {
			gid: 2,
			home: PathBuf::from("/bin"),
			name: "bin".to_owned(),
			uid: 2,
		});

		// Resolve the records concurrently.
		let checkpoint = Arc::new(std::sync::Barrier::new(2));
		let task = {
			let checkpoint = checkpoint.clone();
			std::thread::spawn(move || {
				try_resolve_user_with_checkpoint(&root, || {
					checkpoint.wait();
					checkpoint.wait();
				})
				.unwrap()
				.unwrap()
			})
		};
		checkpoint.wait();
		try_resolve_user_with_checkpoint(&bin, || {}).unwrap();
		checkpoint.wait();

		// Verify the first result retains its own record.
		let user = task.join().unwrap();

		assert_eq!(user, expected);
	}

	#[test]
	fn synthesize_a_user_without_a_passwd_record() {
		// Resolve a user that the user database has no record of.
		let uid = 4_000_000_001;
		let gid = 4_000_000_002;
		let query = UserQuery::Uid(uid);
		let record = try_resolve_user_with_checkpoint(&query, || {}).unwrap();
		assert_eq!(record, None);
		let user = user_with_ids(uid, gid).unwrap();
		let expected = User {
			gid,
			home: PathBuf::from("/home/user"),
			name: "user".to_owned(),
			uid,
		};
		assert_eq!(user, expected);

		// Verify that the sandbox's passwd file contains the synthesized user.
		let passwd = render_passwd(&user);
		assert!(
			passwd
				.lines()
				.any(|line| line == "user:!:4000000001:4000000002:user:/home/user:/bin/false")
		);
	}

	pub(super) fn resolve_record(
		user: &User,
		passwd: &mut MaybeUninit<libc::passwd>,
		buffer: &mut [u8],
		result: &mut *mut libc::passwd,
	) -> libc::c_int {
		let name = CString::new(user.name.as_bytes()).unwrap();
		let home = CString::new(user.home.as_os_str().as_bytes()).unwrap();
		let name = name.as_bytes_with_nul();
		let home = home.as_bytes_with_nul();
		if buffer.len() < name.len() + home.len() {
			*result = std::ptr::null_mut();
			return libc::ERANGE;
		}
		let (name_buffer, home_buffer) = buffer.split_at_mut(name.len());
		name_buffer.copy_from_slice(name);
		home_buffer[..home.len()].copy_from_slice(home);
		let record = libc::passwd {
			pw_dir: home_buffer.as_mut_ptr().cast(),
			pw_gecos: std::ptr::null_mut(),
			pw_gid: user.gid,
			pw_name: name_buffer.as_mut_ptr().cast(),
			pw_passwd: std::ptr::null_mut(),
			pw_shell: std::ptr::null_mut(),
			pw_uid: user.uid,
		};
		*result = passwd.write(record);
		0
	}
}
