use {
	crossterm as ct,
	std::{
		io::Write as _,
		sync::{
			Arc, Mutex,
			atomic::{AtomicU64, Ordering},
		},
		time::Duration,
	},
	tangram_cli_core::progress::clip,
	tangram_client::prelude::*,
	tangram_futures::task::Task,
};

pub struct Progress {
	active: Arc<Mutex<bool>>,
	is_tty: bool,
	position: Arc<AtomicU64>,
	task: Task<()>,
}

pub fn write_message(message: &str) -> tg::Result<()> {
	let mut stderr = std::io::stderr().lock();
	writeln!(stderr, "{message}")
		.map_err(|error| tg::error!(!error, "failed to write a progress message"))?;

	Ok(())
}

impl Progress {
	pub fn new(title: &str, total: Option<u64>, interval: Duration) -> tg::Result<Self> {
		let position = Arc::new(AtomicU64::new(0));
		Self::with_position(title, total, position, interval)
	}

	pub fn with_position(
		title: &str,
		total: Option<u64>,
		position: Arc<AtomicU64>,
		interval: Duration,
	) -> tg::Result<Self> {
		let is_tty = tangram_util::tty::is_foreground_controlling_tty(libc::STDERR_FILENO);
		write_indicator(&position, title, total, is_tty, false)?;
		let active = Arc::new(Mutex::new(true));
		let task = Task::spawn({
			let active = active.clone();
			let position = position.clone();
			let title = title.to_owned();
			move |_| async move {
				loop {
					tokio::time::sleep(interval).await;

					// Serialize the redraw with the final message.
					let active = active.lock().unwrap();
					if !*active || write_indicator(&position, &title, total, is_tty, true).is_err()
					{
						break;
					}
				}
			}
		});
		let progress = Self {
			active,
			is_tty,
			position,
			task,
		};

		Ok(progress)
	}

	#[must_use]
	pub fn position(&self) -> Arc<AtomicU64> {
		self.position.clone()
	}

	pub fn finish(mut self, message: &str) -> tg::Result<()> {
		self.stop(Some(message))?;
		Ok(())
	}

	fn stop(&mut self, message: Option<&str>) -> tg::Result<()> {
		self.task.abort();
		let mut active = self.active.lock().unwrap();
		if !*active {
			return Ok(());
		}
		*active = false;
		write_frame(self.is_tty, true, message)?;
		Ok(())
	}
}

impl Drop for Progress {
	fn drop(&mut self) {
		self.stop(None).ok();
	}
}

fn write_indicator(
	position: &AtomicU64,
	title: &str,
	total: Option<u64>,
	is_tty: bool,
	redraw: bool,
) -> tg::Result<()> {
	let current = position.load(Ordering::Relaxed);
	let indicator = tg::progress::Indicator {
		current: Some(current),
		format: tg::progress::IndicatorFormat::Bytes,
		name: String::new(),
		title: title.to_owned(),
		total,
	};
	let line = format!("{title} {indicator}");
	let line = if is_tty {
		let columns = ct::terminal::size()
			.map(|(columns, _)| usize::from(columns))
			.ok()
			.filter(|&columns| columns > 0)
			.unwrap_or(64);
		clip(&line, columns)
	} else {
		&line
	};
	write_frame(is_tty, redraw, Some(line))?;
	Ok(())
}

fn write_frame(is_tty: bool, redraw: bool, line: Option<&str>) -> tg::Result<()> {
	let mut frame = tangram_util::tty::Frame::new(is_tty);
	if is_tty && redraw {
		ct::queue!(
			frame,
			ct::cursor::MoveToPreviousLine(1),
			ct::terminal::Clear(ct::terminal::ClearType::FromCursorDown),
		)
		.map_err(|error| tg::error!(!error, "failed to clear a progress indicator"))?;
	}
	if let Some(line) = line {
		writeln!(frame, "{line}").unwrap();
	}
	frame
		.write_to(&mut std::io::stderr())
		.map_err(|error| tg::error!(!error, "failed to write a progress indicator"))?;

	Ok(())
}
