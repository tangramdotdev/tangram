use {
	crate::{
		Command, Stdio, abort_errno,
		pty::Pty,
		server::{Process, Server},
	},
	std::{
		os::{
			fd::{AsRawFd as _, OwnedFd},
			unix::process::ExitStatusExt as _,
		},
		path::Path,
		sync::Arc,
		time::{Duration, Instant},
	},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody,
		request::Ext as _,
		response::{Ext, builder::Ext as _},
	},
	tokio::sync::Mutex,
};

#[cfg(target_os = "macos")]
mod darwin;
#[cfg(target_os = "linux")]
mod linux;

impl Server {
	pub async fn spawn(
		&self,
		mut arg: crate::client::spawn::Arg,
	) -> tg::Result<crate::client::spawn::Output> {
		for key in [
			"TANGRAM_CONFIG",
			"TANGRAM_DIRECTORY",
			"TANGRAM_OUTPUT",
			"TANGRAM_START",
			"TANGRAM_TOKEN",
			"TANGRAM_TRACING",
			"TANGRAM_URL",
		] {
			arg.command.env.remove(key);
		}
		arg.command.env.insert(
			"TANGRAM_OUTPUT".to_owned(),
			self.output_path
				.join(arg.index.to_string())
				.to_str()
				.unwrap()
				.to_owned(),
		);
		arg.command
			.env
			.insert("TANGRAM_TOKEN".to_owned(), arg.token);
		arg.command
			.env
			.insert("TANGRAM_URL".to_owned(), arg.url.to_string());

		// Apply host specific modifications to the command.
		#[cfg(target_os = "macos")]
		{
			self::darwin::prepare_command_for_spawn(
				&mut arg.command,
				&self.tangram_path,
				&self.library_paths,
			)?;
		}
		#[cfg(target_os = "linux")]
		{
			self::linux::prepare_command_for_spawn(
				&mut arg.command,
				&self.tangram_path,
				&self.library_paths,
			)?;
		}

		// Validate the cwd.
		if !arg.command.cwd.is_absolute() {
			return Err(tg::error!(
				cwd = %arg.command.cwd.display(),
				"the working directory must be an absolute path"
			));
		}

		// Create the pty if necessary.
		let stdin_is_tty = matches!(arg.command.stdin, Stdio::Tty);
		let stdout_is_tty = matches!(arg.command.stdout, Stdio::Tty);
		let stderr_is_tty = matches!(arg.command.stderr, Stdio::Tty);
		let tty = stdin_is_tty || stdout_is_tty || stderr_is_tty;
		let mut pty = arg.tty.map(Pty::new).transpose()?;
		if tty && pty.is_none() {
			return Err(tg::error!("expected a tty arg"));
		}

		// Create the command.
		let executable =
			resolve_executable(&arg.command.executable, &arg.command.env, &arg.command.cwd)?;
		let mut command = tokio::process::Command::new(&executable);
		command
			.kill_on_drop(true)
			.current_dir(&arg.command.cwd)
			.env_clear()
			.envs(&arg.command.env)
			.args(&arg.command.args)
			.stdin(child_stdio(arg.command.stdin, pty.as_ref())?)
			.stdout(child_stdio(arg.command.stdout, pty.as_ref())?)
			.stderr(child_stdio(arg.command.stderr, pty.as_ref())?);

		// Reset the signal dispositions in the child, so that the process does not inherit the signals that were ignored by whoever started the server.
		#[cfg(target_os = "linux")]
		let max_signal = libc::SIGRTMAX();
		#[cfg(target_os = "macos")]
		let max_signal = libc::SIGUSR2;
		// SAFETY: The closure only calls sigemptyset and sigaction, which are async-signal-safe.
		unsafe {
			command.pre_exec(move || {
				reset_signal_dispositions(max_signal);
				Ok(())
			});
		}

		// Set the pre_exec to start the session if there is a tty.
		if tty {
			let tty = pty
				.as_ref()
				.and_then(Pty::slave)
				.ok_or_else(|| tg::error!("expected a tty arg"))?
				.try_clone()
				.map_err(|error| tg::error!(!error, "failed to clone the tty fd"))?;
			unsafe {
				command.pre_exec(move || {
					start_session(&tty, stdin_is_tty, stdout_is_tty, stderr_is_tty);
					Ok(())
				});
			}
		} else {
			// Give non-TTY processes a separate group so signals reach their descendants.
			command.process_group(0);
		}

		// Spawn. If the executable is open for writing, then try again for up to one second, because a child process that forked while the file was being written holds it open until it executes its program.
		let start = Instant::now();
		let mut duration = Duration::from_micros(100);
		let mut child = loop {
			match command.spawn() {
				Ok(child) => break child,
				Err(error)
					if error.kind() == std::io::ErrorKind::ExecutableFileBusy
						&& start.elapsed() < Duration::from_secs(1) =>
				{
					tokio::time::sleep(duration).await;
					duration = (duration * 2).min(Duration::from_millis(10));
				},
				Err(error) => {
					return Err(tg::error!(
						!error,
						executable = %executable.display(),
						"failed to spawn the child process"
					));
				},
			}
		};

		// Get the pid.
		let pid = child
			.id()
			.and_then(|pid| i32::try_from(pid).ok())
			.ok_or_else(|| tg::error!("failed to get the process id"))?;

		// Get stdio.
		let stdin = match arg.command.stdin {
			Stdio::Null | Stdio::Tty => None,
			Stdio::Pipe => {
				let stdin = child
					.stdin
					.take()
					.ok_or_else(|| tg::error!("failed to capture stdin"))?;
				Some(Arc::new(Mutex::new(stdin)))
			},
		};
		let stdout = match arg.command.stdout {
			Stdio::Null | Stdio::Tty => None,
			Stdio::Pipe => {
				let stdout = child
					.stdout
					.take()
					.ok_or_else(|| tg::error!("failed to capture stdout"))?;
				Some(Arc::new(Mutex::new(stdout)))
			},
		};
		let stderr = match arg.command.stderr {
			Stdio::Null | Stdio::Tty => None,
			Stdio::Pipe => {
				let stderr = child
					.stderr
					.take()
					.ok_or_else(|| tg::error!("failed to capture stderr"))?;
				Some(Arc::new(Mutex::new(stderr)))
			},
		};

		// Get the pty.
		if let Some(pty) = &mut pty {
			pty.take_slave();
		}

		// Spawn the task.
		let task = tangram_futures::task::Shared::spawn(move |_| async move {
			// Wait for the process.
			let status = child
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "failed to wait for the process"))?;

			// Kill the process group, so that the processes left behind in it end and its stdio reaches the end of file.
			// SAFETY: kill has no memory safety preconditions.
			unsafe { libc::kill(-pid, libc::SIGKILL) };

			let status: u8 = status
				.code()
				.or(status.signal().map(|signal| 128 + signal))
				.unwrap_or(1)
				.try_into()
				.unwrap_or(u8::MAX);

			Ok(status)
		});

		// Insert the process.
		let process = Process {
			command: arg.command,
			pid,
			stdin,
			stdin_position: Arc::default(),
			stdout,
			stderr,
			pty: pty.map(Arc::new),
			task,
		};
		self.processes.insert(arg.index, process);

		Ok(crate::client::spawn::Output {})
	}

	pub(crate) async fn handle_spawn_request(
		&self,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to parse the body"))?;
		let output = self
			.spawn(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to spawn"))?;
		let response = http::Response::builder()
			.json(output)
			.unwrap()
			.unwrap()
			.boxed_body();
		Ok(response)
	}
}

fn resolve_executable(
	executable: &Path,
	env: &std::collections::BTreeMap<String, String>,
	cwd: &Path,
) -> tg::Result<std::path::PathBuf> {
	if executable.is_absolute() || executable.components().count() > 1 {
		return Ok(cwd.join(executable));
	}
	let path = env.get("PATH").ok_or_else(|| {
		tg::error!(
			executable = %executable.display(),
			"failed to find the executable in PATH"
		)
	})?;
	crate::util::which(Path::new(path), executable, cwd).ok_or_else(|| {
		tg::error!(
			executable = %executable.display(),
			"failed to find the executable in PATH"
		)
	})
}

fn append_directories_to_path(command: &mut Command, directories: &[&Path]) -> tg::Result<()> {
	let mut paths = command
		.env
		.get("PATH")
		.map_or_default(|path| std::env::split_paths(path).collect::<Vec<_>>());
	paths.extend(directories.iter().map(|path| path.to_path_buf()));
	let path = std::env::join_paths(paths)
		.map_err(|error| tg::error!(!error, "failed to build `PATH`"))?;
	let path = path
		.to_str()
		.ok_or_else(|| tg::error!("failed to encode `PATH` as valid UTF-8"))?;
	command.env.insert("PATH".to_owned(), path.to_owned());
	Ok(())
}

fn child_stdio(stdio: Stdio, pty: Option<&Pty>) -> tg::Result<std::process::Stdio> {
	match stdio {
		Stdio::Null => {
			let stdio = std::process::Stdio::null();
			Ok(stdio)
		},
		Stdio::Pipe => {
			let stdio = std::process::Stdio::piped();
			Ok(stdio)
		},
		Stdio::Tty => {
			let fd = pty
				.and_then(Pty::slave)
				.ok_or_else(|| tg::error!("expected a tty arg"))?
				.try_clone()
				.map_err(|error| tg::error!(!error, "failed to clone the tty fd"))?;
			let stdio = std::process::Stdio::from(fd);
			Ok(stdio)
		},
	}
}

/// Reset the disposition of every signal up to the maximum signal number to the default action, ignoring the signals that cannot be reset.
fn reset_signal_dispositions(max_signal: libc::c_int) {
	for signal in 1..=max_signal {
		if signal == libc::SIGKILL || signal == libc::SIGSTOP {
			continue;
		}
		// SAFETY: The action is zeroed and then initialized, and sigaction reports an invalid signal number with an error, which is ignored.
		unsafe {
			let mut action: libc::sigaction = std::mem::zeroed();
			action.sa_sigaction = libc::SIG_DFL;
			libc::sigemptyset(&raw mut action.sa_mask);
			libc::sigaction(signal, &raw const action, std::ptr::null_mut());
		}
	}
}

fn start_session(tty: &OwnedFd, stdin: bool, stdout: bool, stderr: bool) {
	unsafe {
		let current_tty = libc::open(c"/dev/tty".as_ptr(), libc::O_RDWR | libc::O_NOCTTY);
		if current_tty >= 0 {
			libc::ioctl(current_tty, libc::TIOCNOTTY, std::ptr::null_mut::<()>());
			libc::close(current_tty);
		}

		let ret = libc::setsid();
		if ret < 0 {
			abort_errno!("setsid() failed");
		}

		let fd = tty.as_raw_fd();
		#[cfg_attr(target_os = "linux", expect(clippy::useless_conversion))]
		let ret = libc::ioctl(fd, libc::TIOCSCTTY.into(), 0);
		if ret < 0 {
			abort_errno!("failed to set the controlling terminal");
		}

		if stdin {
			libc::dup2(fd, libc::STDIN_FILENO);
		}
		if stdout {
			libc::dup2(fd, libc::STDOUT_FILENO);
		}
		if stderr {
			libc::dup2(fd, libc::STDERR_FILENO);
		}

		if fd > libc::STDERR_FILENO {
			let flags = libc::fcntl(fd, libc::F_GETFD);
			if flags >= 0 {
				libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
			}
		}
	}
}
