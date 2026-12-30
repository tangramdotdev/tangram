use std::{
	io::{self, Write},
	sync::{Mutex, MutexGuard},
};

static SESSION: Mutex<Option<Session>> = Mutex::new(None);

pub struct Guard(());

struct Session {
	on_panic: Option<Box<dyn FnOnce() + Send>>,
	stderr: bool,
}

pub(crate) struct Stderr;

macro_rules! eprint {
	($($arg:tt)*) => {
		if let Some(_lock) = $crate::terminal::stderr() {
			anstream::eprint!($($arg)*);
		}
	};
}

macro_rules! eprintln {
	($($arg:tt)*) => {
		if let Some(_lock) = $crate::terminal::stderr() {
			anstream::eprintln!($($arg)*);
		}
	};
}

pub(crate) use {eprint, eprintln};

/// Notify the viewer before the CLI panic hook reports the panic.
pub(crate) fn notify_panic() {
	let mut active = session();
	if let Some(session) = active.as_mut()
		&& let Some(on_panic) = session.on_panic.take()
	{
		on_panic();
		session.stderr = false;
	}
}

impl Guard {
	pub fn new(on_panic: impl FnOnce() + Send + 'static) -> io::Result<Self> {
		// Wait for any diagnostic already writing to the terminal.
		let _lock = io::stderr().lock();
		let mut active = session();
		if active.is_some() {
			return Err(io::Error::other("the terminal is already in use"));
		}
		let stderr = tangram_util::tty::is_foreground_controlling_tty(libc::STDERR_FILENO);
		*active = Some(Session {
			on_panic: Some(Box::new(on_panic)),
			stderr,
		});

		Ok(Self(()))
	}
}

impl Drop for Guard {
	fn drop(&mut self) {
		session().take();
	}
}

impl Write for Stderr {
	fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
		let Some(mut stderr) = stderr() else {
			return Ok(bytes.len());
		};
		stderr.write(bytes)
	}

	fn flush(&mut self) -> io::Result<()> {
		io::stderr().flush()
	}
}

fn session() -> MutexGuard<'static, Option<Session>> {
	SESSION
		.lock()
		.unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn stderr() -> Option<io::StderrLock<'static>> {
	let lock = io::stderr().lock();
	(!session().as_ref().is_some_and(|session| session.stderr)).then_some(lock)
}
