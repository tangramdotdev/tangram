use {
	bytes::Bytes,
	dashmap::{DashMap, mapref::entry::Entry},
	std::{
		collections::BTreeMap,
		future::Future,
		os::{
			fd::{AsRawFd, FromRawFd, OwnedFd},
			unix::process::{CommandExt as _, ExitStatusExt as _},
		},
		path::PathBuf,
		sync::{
			Arc,
			atomic::{AtomicUsize, Ordering},
		},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tokio::io::{Interest, unix::AsyncFd},
};

#[derive(Clone)]
pub struct Host(Arc<State>);

pub struct State {
	fds: FileDescriptors,
	processes: Processes,
	runtime: tokio::runtime::Handle,
	signals: Signals,
	stoppers: Stoppers,
	termios: Termios,
	next_token: AtomicUsize,
}

type FileDescriptors = DashMap<i32, Arc<AsyncFd<OwnedFd>>, fnv::FnvBuildHasher>;

type Processes = DashMap<u32, tokio::sync::Mutex<Child>, fnv::FnvBuildHasher>;

type Signals = DashMap<usize, Arc<Signal>, fnv::FnvBuildHasher>;

type Stoppers = DashMap<usize, Stopper, fnv::FnvBuildHasher>;

type Termios = DashMap<i32, libc::termios, fnv::FnvBuildHasher>;

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct SpawnArg {
	pub args: Vec<String>,
	pub cwd: Option<String>,
	pub env: BTreeMap<String, String>,
	pub executable: String,
	pub stderr: Stdio,
	pub stdin: Stdio,
	pub stdout: Stdio,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stdio {
	Inherit,
	#[default]
	Null,
	Pipe,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SpawnOutput {
	pub pid: u32,
	pub stdin: Option<i32>,
	pub stdout: Option<i32>,
	pub stderr: Option<i32>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct Outcome {
	pub exit: u8,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalKind {
	Sigwinch,
}

struct Signal {
	signal: tokio::sync::Mutex<tokio::signal::unix::Signal>,
	stop: tokio::sync::watch::Sender<bool>,
}

struct Child {
	_interrupt: Option<tangram_util::interrupt::Guard>,
	process: tokio::process::Child,
}

impl Host {
	#[must_use]
	pub fn new(runtime: tokio::runtime::Handle) -> Self {
		let state = State {
			fds: FileDescriptors::default(),
			processes: Processes::default(),
			runtime,
			signals: Signals::default(),
			stoppers: Stoppers::default(),
			termios: Termios::default(),
			next_token: AtomicUsize::new(0),
		};
		Self(Arc::new(state))
	}

	/// Run a future on the main runtime, so that the resources it registers keep making progress while JavaScript is busy.
	async fn run<F, T>(&self, future: F) -> tg::Result<T>
	where
		F: Future<Output = tg::Result<T>> + Send + 'static,
		T: Send + 'static,
	{
		self.0
			.runtime
			.spawn(future)
			.await
			.map_err(|error| tg::error!(!error, "the host task failed"))?
	}

	pub async fn close(&self, fd: i32) -> tg::Result<()> {
		let removed = self.0.fds.remove(&fd);
		if removed.is_none() {
			return Err(tg::error!(%fd, "failed to find the file descriptor"));
		}
		Ok(())
	}

	pub async fn disable_raw_mode(&self, fd: i32) -> tg::Result<()> {
		let Some((_, original)) = self.0.termios.remove(&fd) else {
			return Ok(());
		};
		if let Err(error) = set_termios(fd, &original) {
			self.0.termios.insert(fd, original);
			return Err(error);
		}
		Ok(())
	}

	pub async fn enable_raw_mode(&self, fd: i32) -> tg::Result<()> {
		if !tangram_util::tty::is_foreground_controlling_tty(fd) {
			return Ok(());
		}

		match self.0.termios.entry(fd) {
			Entry::Occupied(_) => Ok(()),
			Entry::Vacant(entry) => {
				let original = get_termios(fd)?;
				let raw = raw_termios(&original);
				set_termios(fd, &raw)?;
				entry.insert(original);
				Ok(())
			},
		}
	}

	pub async fn exec(&self, arg: SpawnArg) -> tg::Result<()> {
		validate_exec_stdio(arg.stdin, "stdin")?;
		validate_exec_stdio(arg.stdout, "stdout")?;
		validate_exec_stdio(arg.stderr, "stderr")?;

		let executable = resolve_executable(&arg.executable, &arg.env)?;
		let mut command = std::process::Command::new(&executable);
		command.args(&arg.args);
		command.env_clear();
		command.envs(&arg.env);
		if let Some(cwd) = &arg.cwd {
			command.current_dir(cwd);
		}
		command.stdin(arg.stdin.to_std());
		command.stdout(arg.stdout.to_std());
		command.stderr(arg.stderr.to_std());

		let error = command.exec();
		Err(tg::error!(
			!error,
			executable = %arg.executable,
			"failed to exec the process"
		))
	}

	pub async fn exists(&self, path: String) -> tg::Result<bool> {
		let path = PathBuf::from(path);
		let exists = tokio::fs::try_exists(&path).await.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to determine if the path exists"),
		)?;
		Ok(exists)
	}

	pub fn get_tty_size() -> Option<tg::process::tty::Size> {
		let size = tangram_util::tty::get_controlling_tty_size()?;
		Some(tg::process::tty::Size {
			cols: size.cols,
			rows: size.rows,
		})
	}

	pub async fn getxattr(&self, path: String, name: String) -> tg::Result<Option<Bytes>> {
		let path_ = PathBuf::from(path);
		let path_display = path_.display().to_string();
		let path_for_task = path_.clone();
		let name_for_task = name.clone();
		let bytes = tokio::task::spawn_blocking(move || xattr::get(&path_for_task, &name_for_task))
			.await
			.map_err(|error| tg::error!(!error, "the xattr task panicked"))?
			.map_err(
				|error| tg::error!(!error, path = %path_display, %name, "failed to read the xattr"),
			)?;
		Ok(bytes.map(Bytes::from))
	}

	pub async fn listxattr(&self, path: String) -> tg::Result<Vec<String>> {
		let names = tokio::task::spawn_blocking(move || {
			xattr::list(&path)
				.map(|names| names.filter_map(|name| name.into_string().ok()).collect())
		})
		.await
		.map_err(|error| tg::error!(!error, "the xattr task panicked"))?
		.map_err(|error| tg::error!(!error, "failed to list the xattrs"))?;
		Ok(names)
	}

	pub fn is_tty(fd: i32) -> bool {
		tangram_util::tty::is_tty(fd)
	}

	pub fn is_foreground_controlling_tty(fd: i32) -> bool {
		tangram_util::tty::is_foreground_controlling_tty(fd)
	}

	pub async fn listen_signal_close(&self, token: usize) {
		let signal = self.0.signals.remove(&token).map(|(_, signal)| signal);
		if let Some(signal) = signal {
			let _ = signal.stop.send(true);
		}
	}

	pub async fn listen_signal_open(&self, kind: SignalKind) -> tg::Result<usize> {
		let host = self.clone();
		self.run(async move { host.listen_signal_open_inner(kind).await })
			.await
	}

	async fn listen_signal_open_inner(&self, kind: SignalKind) -> tg::Result<usize> {
		let signal_kind = match kind {
			SignalKind::Sigwinch => tokio::signal::unix::SignalKind::window_change(),
		};
		let signal = tokio::signal::unix::signal(signal_kind)
			.map_err(|error| tg::error!(!error, "failed to create the signal handler"))?;
		let (stop, _) = tokio::sync::watch::channel(false);
		let token = self.0.next_token.fetch_add(1, Ordering::Relaxed) + 1;
		let signal = Arc::new(Signal {
			signal: tokio::sync::Mutex::new(signal),
			stop,
		});
		self.0.signals.insert(token, signal);
		Ok(token)
	}

	pub async fn listen_signal_read(&self, token: usize) -> tg::Result<Option<()>> {
		let host = self.clone();
		self.run(async move { host.listen_signal_read_inner(token).await })
			.await
	}

	async fn listen_signal_read_inner(&self, token: usize) -> tg::Result<Option<()>> {
		let signal = self
			.0
			.signals
			.get(&token)
			.map(|signal| signal.value().clone());
		let Some(signal) = signal else {
			return Ok(None);
		};
		let mut stop = signal.stop.subscribe();
		let mut signal_ = signal.signal.lock().await;
		tokio::select! {
			value = signal_.recv() => Ok(value),
			_ = stop.changed() => Ok(None),
		}
	}

	pub async fn mkdtemp(&self) -> tg::Result<String> {
		let path = tangram_util::fs::Temp::new()
			.map_err(|error| tg::error!(!error, "failed to create a temp directory"))?;
		tokio::fs::create_dir(path.path())
			.await
			.map_err(|error| tg::error!(!error, "failed to create a temp directory"))?;
		let path = path.into_path();
		let path = path
			.into_os_string()
			.into_string()
			.map_err(|path| tg::error!(?path, "failed to convert the temp directory path"))?;
		Ok(path)
	}

	pub fn parallelism() -> usize {
		std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
	}

	#[must_use]
	pub fn random_bytes(length: usize) -> Bytes {
		let mut bytes = vec![0u8; length];
		rand::fill(bytes.as_mut_slice());
		bytes.into()
	}

	pub async fn read(
		&self,
		fd: i32,
		length: Option<usize>,
		stopper: Option<usize>,
	) -> tg::Result<Option<Bytes>> {
		// Get the file descriptor on this thread, so that a close that follows the read cannot remove it first.
		let fd_ = self.0.fds.get(&fd).map(|fd_| fd_.value().clone());
		let host = self.clone();
		self.run(async move { host.read_inner(fd, fd_, length, stopper).await })
			.await
	}

	async fn read_inner(
		&self,
		fd: i32,
		fd_: Option<Arc<AsyncFd<OwnedFd>>>,
		length: Option<usize>,
		stopper: Option<usize>,
	) -> tg::Result<Option<Bytes>> {
		let stopper = self.get_stopper(stopper).await?;
		let Some(fd_) = fd_ else {
			let length = length.unwrap_or(64 * 1024);
			return match stopper {
				Some(stopper) => read_with_stopper(fd, length, stopper).await,
				None => tokio::task::spawn_blocking(move || read(fd, length))
					.await
					.map_err(|error| tg::error!(!error, "the task panicked"))?,
			};
		};
		let mut buffer = vec![0; length.unwrap_or(64 * 1024)];
		let bytes_read = with_stopper(stopper, async {
			fd_.async_io(Interest::READABLE, |fd_| {
				let bytes_read = unsafe {
					libc::read(
						fd_.as_raw_fd(),
						buffer.as_mut_ptr().cast::<libc::c_void>(),
						buffer.len(),
					)
				};
				if bytes_read < 0 {
					Err(std::io::Error::last_os_error())
				} else {
					Ok(bytes_read.cast_unsigned())
				}
			})
			.await
			.map_err(|error| tg::error!(!error, %fd, "failed to read the file descriptor"))
		})
		.await?;
		if bytes_read == 0 {
			return Ok(None);
		}
		buffer.truncate(bytes_read);
		Ok(Some(buffer.into()))
	}

	pub async fn read_file(&self, path: String) -> tg::Result<Bytes> {
		let bytes = tokio::fs::read(&path)
			.await
			.map_err(|error| tg::error!(!error, %path, "failed to read the file"))?;
		Ok(bytes.into())
	}

	pub async fn remove(&self, path: String) -> tg::Result<()> {
		tangram_util::fs::remove(&path)
			.await
			.map_err(|error| tg::error!(!error, %path, "failed to remove"))?;
		Ok(())
	}

	pub async fn signal(&self, pid: u32, signal: tg::process::Signal) -> tg::Result<()> {
		let pid = i32::try_from(pid)
			.map_err(|error| tg::error!(!error, "failed to convert the process id"))?;
		let signal = i32::from(signal as u8);
		let ret = unsafe { libc::kill(pid, signal) };
		if ret < 0 {
			return Err(tg::error!(
				source = std::io::Error::last_os_error(),
				"failed to signal the process"
			));
		}
		Ok(())
	}

	pub async fn sleep(&self, duration: f64, stopper: Option<usize>) -> tg::Result<()> {
		let stopper = self.get_stopper(stopper).await?;
		with_stopper(stopper, async move {
			tokio::time::sleep(Duration::from_secs_f64(duration)).await;
			Ok(())
		})
		.await
	}

	pub async fn spawn(&self, arg: SpawnArg) -> tg::Result<SpawnOutput> {
		let host = self.clone();
		self.run(async move { host.spawn_inner(arg).await }).await
	}

	async fn spawn_inner(&self, arg: SpawnArg) -> tg::Result<SpawnOutput> {
		let executable = resolve_executable(&arg.executable, &arg.env)?;
		let mut command = tokio::process::Command::new(&executable);
		command.args(&arg.args);
		command.env_clear();
		command.envs(&arg.env);
		if let Some(cwd) = &arg.cwd {
			command.current_dir(cwd);
		}
		command.stdin(arg.stdin.to_std());
		command.kill_on_drop(true);
		command.stdout(arg.stdout.to_std());
		command.stderr(arg.stderr.to_std());
		let interrupt = tangram_util::interrupt::Guard::new()
			.map_err(|error| tg::error!(!error, "failed to defer the terminal interrupt"))?;
		let mut child = command.spawn().map_err(|error| {
			tg::error!(
				!error,
				executable = %arg.executable,
				"failed to spawn the process"
			)
		})?;
		let pid = child
			.id()
			.ok_or_else(|| tg::error!("failed to get the process id"))?;
		let stdin_ = child
			.stdin
			.take()
			.map(|stdin| {
				stdin
					.into_owned_fd()
					.map_err(|error| tg::error!(!error, "failed to get the stdin file descriptor"))
					.and_then(|value| {
						let fd = value.as_raw_fd();
						set_nonblocking(&value)?;
						// SAFETY: The `OwnedFd` keeps the file descriptor open and unchanged for the lifetime of the `AsyncFd`.
						let value = unsafe { AsyncFd::register(value) }.map_err(
							|error| tg::error!(!error, %fd, "failed to register the file descriptor"),
						)?;
						Ok((fd, Arc::new(value)))
					})
			})
			.transpose()?;
		let stdout_ = child
			.stdout
			.take()
			.map(|stdout| {
				stdout
					.into_owned_fd()
					.map_err(|error| tg::error!(!error, "failed to get the stdout file descriptor"))
					.and_then(|value| {
						let fd = value.as_raw_fd();
						set_nonblocking(&value)?;
						// SAFETY: The `OwnedFd` keeps the file descriptor open and unchanged for the lifetime of the `AsyncFd`.
						let value = unsafe { AsyncFd::register(value) }.map_err(
							|error| tg::error!(!error, %fd, "failed to register the file descriptor"),
						)?;
						Ok((fd, Arc::new(value)))
					})
			})
			.transpose()?;
		let stderr_ = child
			.stderr
			.take()
			.map(|stderr| {
				stderr
					.into_owned_fd()
					.map_err(|error| tg::error!(!error, "failed to get the stderr file descriptor"))
					.and_then(|value| {
						let fd = value.as_raw_fd();
						set_nonblocking(&value)?;
						// SAFETY: The `OwnedFd` keeps the file descriptor open and unchanged for the lifetime of the `AsyncFd`.
						let value = unsafe { AsyncFd::register(value) }.map_err(
							|error| tg::error!(!error, %fd, "failed to register the file descriptor"),
						)?;
						Ok((fd, Arc::new(value)))
					})
			})
			.transpose()?;
		let stdin = stdin_.as_ref().map(|(fd, _)| *fd);
		let stdout = stdout_.as_ref().map(|(fd, _)| *fd);
		let stderr = stderr_.as_ref().map(|(fd, _)| *fd);

		if let Some((fd, stdin)) = stdin_ {
			self.0.fds.insert(fd, stdin);
		}
		if let Some((fd, stdout)) = stdout_ {
			self.0.fds.insert(fd, stdout);
		}
		if let Some((fd, stderr)) = stderr_ {
			self.0.fds.insert(fd, stderr);
		}
		let child = Child {
			_interrupt: interrupt,
			process: child,
		};
		self.0.processes.insert(pid, tokio::sync::Mutex::new(child));

		Ok(SpawnOutput {
			pid,
			stdin,
			stdout,
			stderr,
		})
	}

	pub async fn stopper_close(&self, token: usize) -> tg::Result<()> {
		let stopper = self
			.stoppers
			.remove(&token)
			.map(|(_, stopper)| stopper)
			.ok_or_else(|| tg::error!(%token, "failed to find the stopper"))?;
		stopper.stop();
		Ok(())
	}

	pub async fn stopper_open(&self) -> tg::Result<usize> {
		let token = self.0.next_token.fetch_add(1, Ordering::Relaxed) + 1;
		self.0.stoppers.insert(token, Stopper::new());
		Ok(token)
	}

	pub async fn stopper_stop(&self, token: usize) -> tg::Result<()> {
		let stopper = self
			.stoppers
			.get(&token)
			.map(|stopper| stopper.value().clone())
			.ok_or_else(|| tg::error!(%token, "failed to find the stopper"))?;
		stopper.stop();
		Ok(())
	}

	pub async fn wait(&self, pid: u32, stopper: Option<usize>) -> tg::Result<Outcome> {
		let host = self.clone();
		self.run(async move { host.wait_inner(pid, stopper).await })
			.await
	}

	async fn wait_inner(&self, pid: u32, stopper: Option<usize>) -> tg::Result<Outcome> {
		let stopper = self.get_stopper(stopper).await?;
		let child = self
			.0
			.processes
			.remove(&pid)
			.map(|(_, child)| child)
			.ok_or_else(|| tg::error!(%pid, "failed to find the process"))?;
		let mut child = child.into_inner();
		let child = &mut child.process;
		let status = match stopper {
			Some(stopper) => {
				if stopper.stopped() {
					child
						.start_kill()
						.map_err(|error| tg::error!(!error, %pid, "failed to kill the process"))?;
					child.wait().await
				} else {
					tokio::select! {
						result = child.wait() => result,
						() = stopper.wait() => {
							child
								.start_kill()
								.map_err(|error| tg::error!(!error, %pid, "failed to kill the process"))?;
							child.wait().await
						},
					}
				}
			},
			None => child.wait().await,
		}
		.map_err(|error| tg::error!(!error, %pid, "failed to wait for the process"))?;
		let exit = exit_status_to_code(status)?;
		Ok(Outcome { exit })
	}

	pub async fn write(&self, fd: i32, bytes: Bytes) -> tg::Result<()> {
		// Get the file descriptor on this thread, so that a close that follows the write cannot remove it first.
		let fd_ = self.0.fds.get(&fd).map(|fd_| fd_.value().clone());
		self.run(Self::write_inner(fd, fd_, bytes)).await
	}

	async fn write_inner(
		fd: i32,
		fd_: Option<Arc<AsyncFd<OwnedFd>>>,
		bytes: Bytes,
	) -> tg::Result<()> {
		let Some(fd_) = fd_ else {
			let bytes = bytes.clone();
			return tokio::task::spawn_blocking(move || Self::write_sync(fd, bytes.as_ref()))
				.await
				.map_err(|error| tg::error!(!error, "the task panicked"))?;
		};
		let mut bytes = bytes.as_ref();
		while !bytes.is_empty() {
			let bytes_written = fd_
				.async_io(Interest::WRITABLE, |fd_| {
					let bytes_written = unsafe {
						libc::write(
							fd_.as_raw_fd(),
							bytes.as_ptr().cast::<libc::c_void>(),
							bytes.len(),
						)
					};
					if bytes_written < 0 {
						Err(std::io::Error::last_os_error())
					} else {
						Ok(bytes_written.cast_unsigned())
					}
				})
				.await
				.map_err(|error| tg::error!(!error, %fd, "failed to write the file descriptor"))?;
			bytes = &bytes[bytes_written..];
		}
		Ok(())
	}

	pub fn write_sync(fd: i32, bytes: &[u8]) -> tg::Result<()> {
		let mut bytes = bytes;
		while !bytes.is_empty() {
			let bytes_written =
				unsafe { libc::write(fd, bytes.as_ptr().cast::<libc::c_void>(), bytes.len()) };
			if bytes_written < 0 {
				return Err(tg::error!(
					source = std::io::Error::last_os_error(),
					%fd,
					"failed to write the file descriptor"
				));
			}
			bytes = &bytes[bytes_written.cast_unsigned()..];
		}
		Ok(())
	}

	async fn get_stopper(&self, token: Option<usize>) -> tg::Result<Option<Stopper>> {
		let Some(token) = token else {
			return Ok(None);
		};
		let stopper = self
			.0
			.stoppers
			.get(&token)
			.map(|stopper| stopper.value().clone())
			.ok_or_else(|| tg::error!(%token, "failed to find the stopper"))?;
		Ok(Some(stopper))
	}
}

impl Stdio {
	fn to_std(self) -> std::process::Stdio {
		match self {
			Self::Inherit => std::process::Stdio::inherit(),
			Self::Null => std::process::Stdio::null(),
			Self::Pipe => std::process::Stdio::piped(),
		}
	}
}

fn validate_exec_stdio(stdio: Stdio, stream: &str) -> tg::Result<()> {
	if matches!(stdio, Stdio::Inherit | Stdio::Null) {
		Ok(())
	} else {
		Err(tg::error!(
			stream = %stream,
			"stdio must be inherit or null for an exec"
		))
	}
}

fn exit_status_to_code(status: std::process::ExitStatus) -> tg::Result<u8> {
	if let Some(code) = status.code() {
		return u8::try_from(code)
			.map_err(|error| tg::error!(!error, "failed to convert the exit code"));
	}
	if let Some(signal) = status.signal() {
		let code = signal
			.checked_add(128)
			.ok_or_else(|| tg::error!("failed to convert the signal"))?;
		return u8::try_from(code)
			.map_err(|error| tg::error!(!error, "failed to convert the signal"));
	}
	Err(tg::error!("failed to determine the exit status"))
}

fn get_termios(fd: i32) -> tg::Result<libc::termios> {
	let mut termios = std::mem::MaybeUninit::<libc::termios>::uninit();
	if unsafe { libc::tcgetattr(fd, termios.as_mut_ptr()) } != 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			%fd,
			"failed to get the file descriptor termios"
		));
	}
	Ok(unsafe { termios.assume_init() })
}

async fn read_with_stopper(fd: i32, length: usize, stopper: Stopper) -> tg::Result<Option<Bytes>> {
	if stopper.stopped() {
		return Err(stopped_error());
	}
	let (wake_read, wake_write) = pipe()?;
	let stop_task = tokio::spawn(async move {
		stopper.wait().await;
		let _ = write_wakeup(wake_write.as_raw_fd());
	});
	let result = tokio::task::spawn_blocking(move || {
		let wake_fd = wake_read.as_raw_fd();
		read_with_wakeup(fd, length, wake_fd)
	})
	.await
	.map_err(|error| tg::error!(!error, "the task panicked"))?;
	stop_task.abort();
	result
}

fn read(fd: i32, length: usize) -> tg::Result<Option<Bytes>> {
	let mut buffer = vec![0; length];
	let bytes_read = loop {
		let bytes_read =
			unsafe { libc::read(fd, buffer.as_mut_ptr().cast::<libc::c_void>(), buffer.len()) };
		if bytes_read >= 0 {
			break bytes_read.cast_unsigned();
		}
		let error = std::io::Error::last_os_error();
		if error.kind() == std::io::ErrorKind::Interrupted {
			continue;
		}
		return Err(tg::error!(
			!error,
			%fd,
			"failed to read the file descriptor"
		));
	};
	if bytes_read == 0 {
		return Ok(None);
	}
	buffer.truncate(bytes_read);
	Ok(Some(buffer.into()))
}

fn read_with_wakeup(fd: i32, length: usize, wake_fd: i32) -> tg::Result<Option<Bytes>> {
	loop {
		let mut readfds = unsafe { std::mem::zeroed::<libc::fd_set>() };
		unsafe {
			libc::FD_ZERO(&raw mut readfds);
			libc::FD_SET(fd, &raw mut readfds);
			libc::FD_SET(wake_fd, &raw mut readfds);
		}
		let nfds = std::cmp::max(fd, wake_fd) + 1;
		let result = unsafe {
			libc::select(
				nfds,
				&raw mut readfds,
				std::ptr::null_mut(),
				std::ptr::null_mut(),
				std::ptr::null_mut(),
			)
		};
		if result < 0 {
			let error = std::io::Error::last_os_error();
			if error.kind() == std::io::ErrorKind::Interrupted {
				continue;
			}
			return Err(tg::error!(!error, %fd, "failed to poll the file descriptor"));
		}
		let wake_ready = unsafe { libc::FD_ISSET(wake_fd, &raw const readfds) };
		if wake_ready {
			return Err(stopped_error());
		}
		let fd_ready = unsafe { libc::FD_ISSET(fd, &raw const readfds) };
		if !fd_ready {
			continue;
		}
		return read(fd, length);
	}
}

fn stopped_error() -> tg::Error {
	tg::error!(
		code = tg::error::Code::Cancellation,
		"the operation was stopped"
	)
}

fn pipe() -> tg::Result<(OwnedFd, OwnedFd)> {
	let mut fds = [0; 2];
	if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			"failed to create a pipe"
		));
	}
	let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
	let write = unsafe { OwnedFd::from_raw_fd(fds[1]) };
	Ok((read, write))
}

fn raw_termios(termios: &libc::termios) -> libc::termios {
	let mut termios = unsafe { std::ptr::read(termios) };
	unsafe {
		libc::cfmakeraw(std::ptr::addr_of_mut!(termios));
	}
	termios
}

fn resolve_executable(executable: &str, env: &BTreeMap<String, String>) -> tg::Result<PathBuf> {
	let executable = PathBuf::from(executable);
	if executable.is_absolute() || executable.components().count() > 1 {
		return Ok(executable);
	}
	let path = env.get("PATH").ok_or_else(|| {
		tg::error!(
			executable = %executable.display(),
			"failed to find the executable in PATH"
		)
	})?;
	which(std::path::Path::new(path), &executable).ok_or_else(|| {
		tg::error!(
			executable = %executable.display(),
			"failed to find the executable in PATH"
		)
	})
}

fn which(path: &std::path::Path, executable: &std::path::Path) -> Option<PathBuf> {
	if executable.is_absolute() {
		return Some(executable.to_owned());
	}
	for directory in std::env::split_paths(path) {
		let candidate = directory.join(executable);
		if candidate.is_file() {
			return Some(candidate);
		}
	}
	None
}

/// Set a file descriptor to nonblocking, because Tokio returns a child pipe in blocking mode, and a read or write that blocks would stop the runtime that drives every other file descriptor.
fn set_nonblocking(fd: &OwnedFd) -> tg::Result<()> {
	let raw = fd.as_raw_fd();
	// SAFETY: The `OwnedFd` keeps the file descriptor open for the duration of the call.
	let flags = unsafe { libc::fcntl(raw, libc::F_GETFL) };
	if flags < 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			fd = %raw,
			"failed to get the file descriptor flags"
		));
	}
	// SAFETY: The `OwnedFd` keeps the file descriptor open for the duration of the call.
	let result = unsafe { libc::fcntl(raw, libc::F_SETFL, flags | libc::O_NONBLOCK) };
	if result < 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			fd = %raw,
			"failed to set the file descriptor flags"
		));
	}
	Ok(())
}

fn set_termios(fd: i32, termios: &libc::termios) -> tg::Result<()> {
	if unsafe { libc::tcsetattr(fd, libc::TCSAFLUSH, std::ptr::from_ref(termios)) } != 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			%fd,
			"failed to set the file descriptor termios"
		));
	}
	Ok(())
}

async fn with_stopper<T, F>(stopper: Option<Stopper>, future: F) -> tg::Result<T>
where
	F: Future<Output = tg::Result<T>>,
{
	let Some(stopper) = stopper else {
		return future.await;
	};
	if stopper.stopped() {
		return Err(stopped_error());
	}
	tokio::select! {
		result = future => result,
		() = stopper.wait() => Err(stopped_error()),
	}
}

fn write_wakeup(fd: i32) -> tg::Result<()> {
	let byte = [0_u8; 1];
	loop {
		let bytes_written =
			unsafe { libc::write(fd, byte.as_ptr().cast::<libc::c_void>(), byte.len()) };
		if bytes_written >= 0 {
			return Ok(());
		}
		let error = std::io::Error::last_os_error();
		match error.kind() {
			std::io::ErrorKind::BrokenPipe => return Ok(()),
			std::io::ErrorKind::Interrupted => {},
			_ => {
				return Err(tg::error!(!error, "failed to write the wakeup pipe"));
			},
		}
	}
}

impl std::ops::Deref for Host {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}
