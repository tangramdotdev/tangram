use {
	crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
	std::io::{IsTerminal as _, Read as _, Write as _},
	tangram_client::prelude::*,
};

/// Read a secret's value from stdin, or prompt for it without echo when stdin is a terminal.
pub(crate) async fn read() -> tg::Result<String> {
	tokio::task::spawn_blocking(read_blocking)
		.await
		.map_err(|error| tg::error!(!error, "the task panicked"))?
}

/// Compute the checksum of a secret's value with an algorithm.
pub(crate) fn checksum(value: &str, algorithm: tg::checksum::Algorithm) -> tg::Checksum {
	let mut writer = tg::checksum::Writer::new(algorithm);
	writer.update(value.as_bytes());
	writer.finalize()
}

fn read_blocking() -> tg::Result<String> {
	let stdin = std::io::stdin();

	// Read the value from stdin when it is not a terminal, without one trailing line ending.
	if !stdin.is_terminal() {
		let mut bytes = Vec::new();
		stdin
			.lock()
			.read_to_end(&mut bytes)
			.map_err(|error| tg::error!(!error, "failed to read the value from stdin"))?;
		let mut value = String::from_utf8(bytes)
			.map_err(|_| tg::error!("the secret's value must be valid UTF-8"))?;
		if value.ends_with('\n') {
			value.pop();
			if value.ends_with('\r') {
				value.pop();
			}
		}
		return Ok(value);
	}

	// Prompt for the value in raw mode, which disables echo and delivers an interrupt as a key, so that the terminal is always restored.
	eprint!("Value: ");
	std::io::stderr()
		.flush()
		.map_err(|error| tg::error!(!error, "failed to flush stderr"))?;
	let guard = RawModeGuard::new()?;
	let result = read_line();
	drop(guard);
	eprintln!();
	let value = result?;

	Ok(value)
}

fn read_line() -> tg::Result<String> {
	let mut value = String::new();
	loop {
		let event =
			crossterm::event::read().map_err(|error| tg::error!(!error, "failed to read a key"))?;
		let Event::Key(KeyEvent {
			code,
			kind: KeyEventKind::Press,
			modifiers,
			..
		}) = event
		else {
			continue;
		};
		match code {
			KeyCode::Backspace => {
				value.pop();
			},
			KeyCode::Char('c' | 'd') if modifiers.contains(KeyModifiers::CONTROL) => {
				return Err(tg::error!("the prompt was interrupted"));
			},
			KeyCode::Char(char) => value.push(char),
			KeyCode::Enter => return Ok(value),
			_ => (),
		}
	}
}

/// A guard that enables raw mode on the terminal and disables it when dropped.
struct RawModeGuard;

impl RawModeGuard {
	fn new() -> tg::Result<Self> {
		crossterm::terminal::enable_raw_mode()
			.map_err(|error| tg::error!(!error, "failed to enable raw mode"))?;
		Ok(Self)
	}
}

impl Drop for RawModeGuard {
	fn drop(&mut self) {
		crossterm::terminal::disable_raw_mode().ok();
	}
}
