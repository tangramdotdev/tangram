use {
	std::io::{BufRead as _, IsTerminal as _, Read as _, Write as _},
	tangram_client::prelude::*,
};

/// Read a secret's value from stdin, or prompt for it without echo when stdin is a terminal.
pub(crate) async fn read() -> tg::Result<String> {
	tokio::task::spawn_blocking(read_blocking)
		.await
		.map_err(|error| tg::error!(!error, "the task panicked"))?
}

fn read_blocking() -> tg::Result<String> {
	let stdin = std::io::stdin();

	// Read the value as given when stdin is not a terminal.
	if !stdin.is_terminal() {
		let mut bytes = Vec::new();
		stdin
			.lock()
			.read_to_end(&mut bytes)
			.map_err(|error| tg::error!(!error, "failed to read the value from stdin"))?;
		let value = String::from_utf8(bytes)
			.map_err(|_| tg::error!("the secret's value must be valid UTF-8"))?;
		return Ok(value);
	}

	// Prompt for the value with echo disabled.
	eprint!("Value: ");
	std::io::stderr()
		.flush()
		.map_err(|error| tg::error!(!error, "failed to flush stderr"))?;
	let guard = EchoGuard::new()?;
	let mut line = String::new();
	let result = stdin.lock().read_line(&mut line);
	drop(guard);
	eprintln!();
	result.map_err(|error| tg::error!(!error, "failed to read the value"))?;
	let value = line.strip_suffix('\n').map_or(line.as_str(), |line| {
		line.strip_suffix('\r').unwrap_or(line)
	});
	let value = value.to_owned();
	Ok(value)
}

/// A guard that disables echo on stdin and restores the terminal's settings when dropped.
struct EchoGuard {
	original: libc::termios,
}

impl EchoGuard {
	fn new() -> tg::Result<Self> {
		// SAFETY: termios is a plain C struct for which all zero bytes is a valid value, and tcgetattr fills it for the stdin file descriptor.
		let mut original = unsafe { std::mem::zeroed::<libc::termios>() };
		// SAFETY: The pointer refers to a valid termios that outlives the call.
		let result = unsafe { libc::tcgetattr(libc::STDIN_FILENO, &raw mut original) };
		if result != 0 {
			let error = std::io::Error::last_os_error();
			return Err(tg::error!(!error, "failed to get the terminal's settings"));
		}
		let mut settings = original;
		settings.c_lflag &= !libc::ECHO;
		settings.c_lflag |= libc::ECHONL;
		// SAFETY: The pointer refers to a valid termios that outlives the call.
		let result =
			unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw const settings) };
		if result != 0 {
			let error = std::io::Error::last_os_error();
			return Err(tg::error!(!error, "failed to disable echo"));
		}
		Ok(Self { original })
	}
}

impl Drop for EchoGuard {
	fn drop(&mut self) {
		// SAFETY: The pointer refers to the valid termios that was read when the guard was created.
		unsafe {
			libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw const self.original);
		}
	}
}
