use {
	std::{
		ffi::CString,
		net::Ipv4Addr,
		os::{
			fd::{AsRawFd as _, FromRawFd as _, OwnedFd},
			unix::{ffi::OsStrExt as _, process::CommandExt as _},
		},
		path::{Path, PathBuf},
		process::{Child, Command},
		time::Duration,
	},
	tangram_client::prelude::*,
	tokio::io::{AsyncReadExt as _, AsyncWriteExt as _},
};

pub const DNS_FORWARD_IP: &str = "169.254.1.1";

pub struct Network {
	child: Option<Child>,
	dns: Vec<Ipv4Addr>,
	executable: Option<PathBuf>,
	guest_pipe: Option<std::os::unix::net::UnixStream>,
	host_pipe: Option<tokio::net::UnixStream>,
	interface: Option<String>,
	pid_file: PathBuf,
	ports: Vec<tg::sandbox::Port>,
	recovered: Option<OwnedFd>,
	startup_timeout: Duration,
}

pub struct Options {
	pub dns: Vec<Ipv4Addr>,
	pub executable: Option<PathBuf>,
	pub interface: Option<String>,
	pub ports: Vec<tg::sandbox::Port>,
	pub startup_timeout: Duration,
}

impl Network {
	pub fn pidfd(&self) -> tg::Result<OwnedFd> {
		if let Some(fd) = &self.recovered {
			return fd
				.try_clone()
				.map_err(|error| tg::error!(!error, "failed to duplicate the pasta pidfd"));
		}
		let child = self
			.child
			.as_ref()
			.ok_or_else(|| tg::error!("missing the pasta process"))?;
		// SAFETY: The child is still owned here and the syscall returns a fresh descriptor on success.
		let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, child.id(), 0) };
		if fd < 0 {
			return Err(tg::error!(
				source = std::io::Error::last_os_error(),
				"failed to open the pasta pidfd"
			));
		}
		// SAFETY: The syscall returned a new owned descriptor.
		Ok(unsafe { OwnedFd::from_raw_fd(fd.try_into().unwrap()) })
	}

	pub fn detach(&mut self) {
		self.child.take();
		self.recovered.take();
	}

	#[must_use]
	pub fn reclaim(fd: OwnedFd) -> Self {
		Self {
			child: None,
			dns: Vec::new(),
			executable: None,
			guest_pipe: None,
			host_pipe: None,
			interface: None,
			pid_file: PathBuf::new(),
			ports: Vec::new(),
			recovered: Some(fd),
			startup_timeout: Duration::ZERO,
		}
	}

	pub fn new(options: Options) -> tg::Result<Self> {
		// Prepare the pid file.
		let pid_file = temporary_pid_file();
		remove_file_if_exists(&pid_file, "failed to remove the stale pid file")?;
		create_empty_pid_file(&pid_file)?;

		// Create the network synchronization socket.
		let (host_pipe, guest_pipe) = tokio::net::UnixStream::pair()
			.map_err(|error| tg::error!(!error, "failed to create the pasta sync socket pair"))?;
		let guest_pipe = guest_pipe
			.into_std()
			.map_err(|error| tg::error!(!error, "failed to convert the guest pipe to std"))?;
		guest_pipe
			.set_nonblocking(false)
			.map_err(|error| tg::error!(!error, "failed to set the guest pipe blocking"))?;

		// Inherit the guest synchronization descriptor.
		let raw = guest_pipe.as_raw_fd();
		let flags = unsafe { libc::fcntl(raw, libc::F_GETFD) };
		if flags < 0 {
			let error = std::io::Error::last_os_error();
			return Err(tg::error!(!error, "failed to get the guest pipe flags"));
		}
		if unsafe { libc::fcntl(raw, libc::F_SETFD, flags & !libc::FD_CLOEXEC) } < 0 {
			let error = std::io::Error::last_os_error();
			return Err(tg::error!(
				!error,
				"failed to clear FD_CLOEXEC on the guest pipe"
			));
		}

		Ok(Self {
			child: None,
			dns: options.dns,
			executable: options.executable,
			guest_pipe: Some(guest_pipe),
			host_pipe: Some(host_pipe),
			interface: options.interface,
			pid_file,
			ports: options.ports,
			recovered: None,
			startup_timeout: options.startup_timeout,
		})
	}

	#[must_use]
	pub fn guest_pipe(&self) -> Option<&std::os::unix::net::UnixStream> {
		self.guest_pipe.as_ref()
	}

	pub fn take_guest_pipe(&mut self) {
		drop(self.guest_pipe.take());
	}

	pub async fn start_netns(
		&mut self,
		pid: libc::pid_t,
		pre_exec: impl FnOnce(&mut Command),
	) -> tg::Result<()> {
		// Wait for the container child to finish unsharing its netns.
		self.host_pipe
			.as_mut()
			.ok_or_else(|| tg::error!("the host sync pipe is missing"))?
			.read_u8()
			.await
			.map_err(|error| tg::error!(!error, "child process failed"))?;
		self.start(&[pid.to_string()], pre_exec).await?;

		// Signal the child to proceed.
		self.host_pipe
			.as_mut()
			.unwrap()
			.write_u8(0)
			.await
			.map_err(|error| tg::error!(!error, "child process failed"))?;

		Ok(())
	}
	/// Attach networking to an already prepared network namespace.
	pub async fn start_namespace(
		&mut self,
		pid: u32,
		network: OwnedFd,
		user: OwnedFd,
		pre_exec: impl FnOnce(&mut Command),
	) -> tg::Result<()> {
		drop(self.guest_pipe.take());
		drop(self.host_pipe.take());
		let target = [
			"--netns".to_owned(),
			format!("/proc/{pid}/fd/{}", network.as_raw_fd()),
			"--userns".to_owned(),
			format!("/proc/{pid}/fd/{}", user.as_raw_fd()),
			"--no-netns-quit".to_owned(),
		];
		self.start(&target, pre_exec).await?;
		drop((network, user));
		Ok(())
	}

	async fn start(
		&mut self,
		target: &[String],
		pre_exec: impl FnOnce(&mut Command),
	) -> tg::Result<()> {
		let executable = self
			.executable
			.as_deref()
			.unwrap_or_else(|| std::path::Path::new("pasta"))
			.to_owned();
		let mut command = Command::new(&executable);
		command
			.arg("--foreground") // run pasta in the foreground, die
			.arg("--config-net") // setup addr/routes in the net namespace
			.arg("--no-map-gw"); // disable loopback to the host
		append_port_args(&mut command, &self.ports)?;
		command
			.arg("-T")
			.arg("none") // no TCP port forwarding guest -> host
			.arg("-U")
			.arg("none") // no UDP port forwarding guest -> host
			.arg("--pid")
			.arg(&self.pid_file)
			.arg("--quiet");
		command.arg("--dns-forward").arg(DNS_FORWARD_IP);
		for dns_host in &self.dns {
			command.arg("--dns-host").arg(dns_host.to_string());
		}
		if let Some(interface) = &self.interface {
			command.arg("-i").arg(interface);
		}
		command.args(target);
		// Keep the helper outside the runner's session while the sandbox is detached.
		// SAFETY: The child calls only async-signal-safe functions before exec.
		unsafe {
			command.pre_exec(|| {
				if libc::setsid() < 0 {
					return Err(std::io::Error::last_os_error());
				}
				Ok(())
			});
		}
		pre_exec(&mut command);
		let child = command
			.spawn()
			.map_err(|error| tg::error!(!error, "failed to spawn pasta"))?;
		self.child = Some(child);

		wait_for_pid_file_async(self.pid_file.clone(), executable, self.startup_timeout).await?;

		Ok(())
	}
}

fn append_port_args(command: &mut Command, ports: &[tg::sandbox::Port]) -> tg::Result<()> {
	append_port_args_for_protocol(command, ports, tg::sandbox::PortProtocol::Tcp, "-t")?;
	append_port_args_for_protocol(command, ports, tg::sandbox::PortProtocol::Udp, "-u")?;
	Ok(())
}

fn append_port_args_for_protocol(
	command: &mut Command,
	ports: &[tg::sandbox::Port],
	protocol: tg::sandbox::PortProtocol,
	flag: &str,
) -> tg::Result<()> {
	let mut found = false;
	for port in ports.iter().filter(|port| port.protocol == protocol) {
		found = true;
		command.arg(flag).arg(port_spec(port)?);
	}
	if !found {
		command.arg(flag).arg("none");
	}
	Ok(())
}

fn port_spec(port: &tg::sandbox::Port) -> tg::Result<String> {
	let host = port
		.host
		.ok_or_else(|| tg::error!("expected a resolved host port"))?;
	if !host.is_single() || !port.guest.is_single() {
		return Err(tg::error!("expected resolved port mappings"));
	}
	let mut spec = String::new();
	if let Some(host_ip) = port.host_ip {
		spec.push_str(&host_ip.to_string());
		spec.push('/');
	}
	spec.push_str(&host.start.to_string());
	spec.push(':');
	spec.push_str(&port.guest.start.to_string());
	Ok(spec)
}

impl Drop for Network {
	fn drop(&mut self) {
		if let Some(fd) = self.recovered.take() {
			// SAFETY: The owned pidfd identifies the original helper and the signal carries no payload.
			unsafe {
				libc::syscall(
					libc::SYS_pidfd_send_signal,
					fd.as_raw_fd(),
					libc::SIGTERM,
					std::ptr::null::<libc::siginfo_t>(),
					0,
				);
			}
		}
		if let Some(child) = self.child.as_mut() {
			let pid = child.id().try_into().unwrap();
			unsafe {
				libc::kill(pid, libc::SIGTERM);
			}
			let _ = child.wait();
		}
		std::fs::remove_file(&self.pid_file).ok();
	}
}

async fn wait_for_pid_file_async(
	path: PathBuf,
	executable: PathBuf,
	timeout: Duration,
) -> tg::Result<()> {
	tokio::task::spawn_blocking(move || wait_for_pid_file(&path, &executable, timeout))
		.await
		.map_err(|error| tg::error!(!error, "the pid file wait task panicked"))?
}

fn wait_for_pid_file(path: &Path, executable: &Path, timeout: Duration) -> tg::Result<()> {
	if pid_file_ready(path)? {
		return Ok(());
	}
	let inotify = watch_pid_file(path)?;
	if pid_file_ready(path)? {
		return Ok(());
	}
	wait_for_pid_file_write(&inotify, executable, timeout)?;
	if pid_file_ready(path)? {
		return Ok(());
	}
	Err(tg::error!(
		"{} wrote an invalid pid file",
		executable.display()
	))
}

fn watch_pid_file(path: &Path) -> tg::Result<OwnedFd> {
	let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
	if fd < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to create the pid file watcher"));
	}
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };
	let path = CString::new(path.as_os_str().as_bytes())
		.map_err(|error| tg::error!(!error, "the pid file path is invalid"))?;
	let result =
		unsafe { libc::inotify_add_watch(fd.as_raw_fd(), path.as_ptr(), libc::IN_CLOSE_WRITE) };
	if result < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to watch the pid file"));
	}
	Ok(fd)
}

fn wait_for_pid_file_write(
	inotify: &OwnedFd,
	executable: &Path,
	timeout: Duration,
) -> tg::Result<()> {
	let mut event = libc::pollfd {
		fd: inotify.as_raw_fd(),
		events: libc::POLLIN,
		revents: 0,
	};
	let timeout = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
	let result = unsafe { libc::poll(std::ptr::addr_of_mut!(event), 1, timeout) };
	if result < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to wait for the pid file"));
	}
	if result == 0 {
		return Err(tg::error!(
			"timed out waiting for {} to write the pid file",
			executable.display()
		));
	}
	Ok(())
}

fn create_empty_pid_file(path: &Path) -> tg::Result<()> {
	std::fs::File::create(path).map(drop).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to create the pid file"),
	)
}

fn pid_file_ready(path: &Path) -> tg::Result<bool> {
	let contents = match std::fs::read_to_string(path) {
		Ok(contents) => contents,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
		Err(error) => {
			return Err(tg::error!(
				!error,
				path = %path.display(),
				"failed to read the pid file"
			));
		},
	};
	let contents = contents.trim();
	if contents.is_empty() {
		return Ok(false);
	}
	contents.parse::<libc::pid_t>().map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to parse the pid file"),
	)?;
	Ok(true)
}

fn remove_file_if_exists(path: &Path, message: &'static str) -> tg::Result<()> {
	match std::fs::remove_file(path) {
		Ok(()) => Ok(()),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
		Err(error) => Err(tg::error!(!error, path = %path.display(), "{}", message)),
	}
}

fn temporary_pid_file() -> PathBuf {
	let name = format!("tangram-pasta-{:016x}.pid", rand::random::<u64>());
	std::env::temp_dir().join(name)
}
