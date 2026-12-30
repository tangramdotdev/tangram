use {
	crossterm as ct,
	std::{
		fs::File,
		io::{self, Write},
		os::fd::AsRawFd as _,
		sync::{Arc, Mutex, MutexGuard},
	},
	tangram_futures::task::Stopper,
	tangram_util::tty,
};

pub(super) struct Guard {
	_diagnostics: tangram_cli_core::terminal::Guard,
	session: Arc<Mutex<Option<Session>>>,
}

struct Session {
	alternate_screen: bool,
	mouse_capture: bool,
	raw_mode: bool,
	tty: File,
}

impl Guard {
	pub(super) fn new(tty: File, stopper: Stopper) -> io::Result<Self> {
		// Register the panic handler before changing the terminal.
		let session = Arc::new(Mutex::new(None));
		let mut active = lock(&session);
		let shared = session.clone();
		let diagnostics = tangram_cli_core::terminal::Guard::new(move || {
			lock(&shared).take();
			stopper.stop();
		})?;
		*active = Some(Session {
			alternate_screen: false,
			mouse_capture: false,
			raw_mode: false,
			tty,
		});
		drop(active);

		Ok(Self {
			_diagnostics: diagnostics,
			session,
		})
	}

	pub(super) fn enter_fullscreen(
		&mut self,
		frame: &mut tty::Frame,
		alternate_screen: bool,
	) -> io::Result<()> {
		let mut active = lock(&self.session);
		let Some(session) = active.as_mut() else {
			return Err(io::Error::other("the terminal has been restored"));
		};

		// Queue the first frame and record which changes to undo.
		if !ct::terminal::is_raw_mode_enabled()? {
			ct::terminal::enable_raw_mode()?;
			session.raw_mode = true;
		}
		session.mouse_capture = true;
		ct::queue!(frame, ct::event::EnableMouseCapture)?;
		if alternate_screen {
			session.alternate_screen = true;
			ct::queue!(frame, ct::terminal::EnterAlternateScreen)?;
		}

		Ok(())
	}

	#[must_use]
	pub(super) fn active(&self) -> bool {
		lock(&self.session).is_some()
	}

	#[must_use]
	pub(super) fn size(&self) -> Option<tty::Size> {
		let active = lock(&self.session);
		tty::get_tty_size(active.as_ref()?.tty.as_raw_fd())
	}
}

impl Drop for Guard {
	fn drop(&mut self) {
		lock(&self.session).take();
	}
}

impl Write for Guard {
	fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
		// Serialize each complete frame with restoration.
		let mut active = lock(&self.session);
		if let Some(session) = active.as_mut() {
			session.tty.write_all(bytes)?;
		}
		Ok(bytes.len())
	}

	fn flush(&mut self) -> io::Result<()> {
		Ok(())
	}
}

impl Drop for Session {
	fn drop(&mut self) {
		let mut frame = tty::Frame::new(true);
		if self.mouse_capture {
			ct::queue!(frame, ct::event::DisableMouseCapture).ok();
		}
		if self.alternate_screen {
			ct::queue!(frame, ct::terminal::LeaveAlternateScreen).ok();
		}
		ct::queue!(frame, ct::cursor::Show).ok();
		frame.write_to(&mut self.tty).ok();
		if self.raw_mode {
			ct::terminal::disable_raw_mode().ok();
		}
	}
}

fn lock(session: &Mutex<Option<Session>>) -> MutexGuard<'_, Option<Session>> {
	session
		.lock()
		.unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
	use {
		super::Guard,
		ratatui as tui,
		std::{
			fs::File,
			io::{Read as _, Write as _},
			os::fd::FromRawFd as _,
			process::{Command, Stdio},
		},
		tangram_cli_core::{
			Cli, Config,
			config::{BoolOr, Tracing, TracingFormat},
		},
		tangram_util::tty,
	};

	#[test]
	fn viewer_diagnostics() {
		// Isolate the controlling terminal, subscriber, and panic hook in a child process.
		if let Ok(format) = std::env::var("TG_TEST_VIEWER_FORMAT") {
			run(&format);
			return;
		}
		for format in ["json", "pretty"] {
			for redirect in [false, true] {
				for panic in ["background", "render"] {
					let (mut master, slave) = pty();
					let stderr = if redirect {
						Stdio::piped()
					} else {
						Stdio::from(slave.try_clone().unwrap())
					};
					let child = Command::new(std::env::current_exe().unwrap())
						.args([
							"--exact",
							"terminal::tests::viewer_diagnostics",
							"--nocapture",
						])
						.env("TG_TEST_VIEWER_FORMAT", format)
						.env("TG_TEST_VIEWER_PANIC", panic)
						.stdin(slave)
						.stderr(stderr)
						.spawn()
						.unwrap();

					// Drain the terminal while the child writes its backtrace.
					let reader = std::thread::spawn(move || {
						let mut output = Vec::new();
						if let Err(error) = master.read_to_end(&mut output) {
							assert_eq!(error.raw_os_error(), Some(libc::EIO));
						}
						String::from_utf8(output).unwrap()
					});
					let output = child.wait_with_output().unwrap();
					let tty = reader.join().unwrap();
					let stderr = String::from_utf8(output.stderr).unwrap();
					assert!(output.status.success(), "{tty}{stderr}");
					assert!(!tty.contains("late frame"));
					let (before, after) = tty.split_once("\x1b[?1049l").unwrap();
					assert!(before.contains("\x1b[?1049h"));
					assert!(!before.contains("viewer panic"));
					assert!(if redirect { &stderr } else { before }.contains("after inline"));
					assert!(!after.contains("\x1b[?1049l"));
					for message in ["missing log", "missing object"] {
						assert!(!tty.contains(message));
						assert_eq!(stderr.contains(message), redirect);
					}
					let diagnostics = if redirect { &stderr } else { after };
					assert!(diagnostics.contains("viewer panic"));
					assert!(diagnostics.contains("after viewer"));
				}
			}
		}
	}

	fn run(format: &str) {
		// Make the slave on stdin the child's controlling terminal.
		// SAFETY: The child owns its session and stdin is the open slave descriptor.
		unsafe {
			assert_ne!(libc::setsid(), -1);
			#[cfg_attr(
				target_os = "linux",
				expect(
					clippy::useless_conversion,
					reason = "The ioctl request requires conversion on macOS."
				)
			)]
			let result = libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY.into(), 0);
			assert_ne!(result, -1);
		}
		let stderr_format = if format == "json" {
			TracingFormat::Json
		} else {
			TracingFormat::Pretty
		};
		let tracing = Tracing {
			filter: Some("error".into()),
			stderr_format: Some(stderr_format),
			..Tracing::default()
		};
		let config = Config {
			tracing: Some(BoolOr::Value(tracing)),
			..Config::default()
		};
		Cli::initialize_tracing(Some(&config), None, None);

		// Check that diagnostics resume after a normal exit.
		let tty = tty::open_controlling_tty().unwrap();
		let stopper = tangram_futures::task::Stopper::new();
		let inline = Guard::new(tty.try_clone().unwrap(), stopper.clone()).unwrap();
		Cli::print_error_message("missing object");
		drop(inline);
		assert!(!stopper.stopped());
		Cli::print_error_message("after inline");

		// Interrupt the viewer from a background thread or while drawing a frame.
		let mut guard = Guard::new(tty, stopper.clone()).unwrap();
		let backend = tui::backend::CrosstermBackend::new(tty::Frame::new(true));
		let mut terminal = tui::Terminal::new(backend).unwrap();
		let frame = terminal.backend_mut().writer_mut();
		guard.enter_fullscreen(frame, true).unwrap();
		frame.write_to(&mut guard).unwrap();
		tracing::error!("missing log");
		if std::env::var("TG_TEST_VIEWER_PANIC").unwrap() == "render" {
			let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
				terminal.draw(|_| panic!("viewer panic")).unwrap();
			}));
			assert!(result.is_err());
		} else {
			assert!(
				std::thread::spawn(|| panic!("viewer panic"))
					.join()
					.is_err()
			);
			assert!(!guard.active());
			guard.write_all(b"late frame").unwrap();
		}
		assert!(stopper.stopped());
		assert!(!crossterm::terminal::is_raw_mode_enabled().unwrap());
		Cli::print_error_message("after viewer");
	}

	fn pty() -> (File, File) {
		let mut master = -1;
		let mut slave = -1;

		// SAFETY: The output pointers are valid and each descriptor is adopted once on success.
		unsafe {
			let result = libc::openpty(
				&raw mut master,
				&raw mut slave,
				std::ptr::null_mut(),
				std::ptr::null_mut(),
				std::ptr::null_mut(),
			);
			assert_eq!(result, 0);
			(File::from_raw_fd(master), File::from_raw_fd(slave))
		}
	}
}
