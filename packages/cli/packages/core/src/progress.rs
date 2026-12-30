use {
	crate::{
		Cli,
		terminal::{Stderr, eprint, eprintln},
	},
	crossterm::{self as ct, style::Stylize as _},
	futures::{FutureExt as _, Stream, StreamExt as _, TryStreamExt as _, future},
	indexmap::IndexMap,
	num::ToPrimitive as _,
	std::{fmt::Write as _, io::Write as _, pin::pin},
	tangram_client::prelude::*,
	unicode_segmentation::UnicodeSegmentation as _,
	unicode_width::UnicodeWidthStr as _,
};

struct State<T> {
	frame: tangram_util::tty::Frame,
	indicators: IndexMap<String, tg::progress::Indicator>,
	lines: Option<u16>,
	output: Option<T>,
}

#[must_use]
pub fn clip(string: &str, max_width: usize) -> &str {
	let mut current_width = 0;
	for (index, grapheme) in string.grapheme_indices(true) {
		let grapheme_width = grapheme.width();
		if current_width + grapheme_width > max_width {
			return &string[..index];
		}
		current_width += grapheme_width;
	}

	string
}

impl Cli {
	pub async fn render_progress_stream<T>(
		&mut self,
		stream: impl Stream<Item = tg::Result<tg::progress::Event<T>>>,
	) -> tg::Result<T> {
		self.render_progress_stream_with_output(stream, |_, _| {})
			.await
	}

	pub async fn render_progress_stream_with_output<T, F>(
		&mut self,
		stream: impl Stream<Item = tg::Result<tg::progress::Event<T>>>,
		mut f: F,
	) -> tg::Result<T>
	where
		F: FnMut(&mut Self, &T),
	{
		// Print diagnostics and logs without animating progress when quiet or without a terminal.
		let quiet = self.args.verbosity.quiet();
		if quiet || !tangram_util::tty::is_foreground_controlling_tty(libc::STDERR_FILENO) {
			let mut stream = pin!(stream);
			let mut output = None;
			while let Some(event) = stream.try_next().await? {
				match event {
					tg::progress::Event::Diagnostic(diagnostic) => {
						self.print_diagnostic(diagnostic.try_into()?).await;
					},
					tg::progress::Event::Indicators(_) => (),
					tg::progress::Event::Resolved(edge) => self.print_verbose_referent(&edge),
					tg::progress::Event::Log(log) => {
						if quiet
							&& !matches!(
								log.level,
								Some(tg::progress::Level::Error | tg::progress::Level::Warning)
							) {
							continue;
						}
						if let Some(level) = log.level {
							eprint!("{} ", Self::progress_level_prefix(&level));
						}
						eprintln!("{}", log.message);
					},
					tg::progress::Event::Output(value) => {
						output.replace(value);
					},
				}
			}
			let output = output.ok_or_else(|| tg::error!("stream ended without output"))?;
			f(self, &output);
			return Ok(output);
		}

		let mut state = State {
			frame: tangram_util::tty::Frame::new(true),
			indicators: IndexMap::new(),
			lines: None,
			output: None,
		};

		let interval = self.progress_config().interval;
		let mut interval = tokio::time::interval(interval);
		let mut stream = pin!(stream);
		loop {
			let next = stream.next();
			let tick = interval.tick().boxed();
			let either = future::select(next, tick).await;
			match either {
				future::Either::Left((Some(Ok(event)), _)) => {
					let redraw = self
						.render_progress_stream_update(&mut state, event, &mut f)
						.await;
					if !redraw {
						continue;
					}
				},
				future::Either::Left((Some(Err(error)), _)) => {
					state.clear();
					return Err(error);
				},
				future::Either::Left((None, _)) => {
					state.clear();
					break;
				},
				future::Either::Right(_) => state.queue_clear(),
			}
			state.print();
		}

		let output = state
			.output
			.ok_or_else(|| tg::error!("expected an output"))?;

		Ok(output)
	}

	fn progress_level_prefix(
		level: &tg::progress::Level,
	) -> ct::style::StyledContent<&'static str> {
		match level {
			tg::progress::Level::Error => "error".red().bold(),
			tg::progress::Level::Info => "info".blue().bold(),
			tg::progress::Level::Success => "success".green().bold(),
			tg::progress::Level::Warning => "warning".yellow().bold(),
		}
	}

	async fn render_progress_stream_update<T, F>(
		&mut self,
		state: &mut State<T>,
		event: tg::progress::Event<T>,
		f: &mut F,
	) -> bool
	where
		F: FnMut(&mut Self, &T),
	{
		match event {
			tg::progress::Event::Diagnostic(diagnostic) => {
				let diagnostic = diagnostic.try_into().unwrap();
				let message = self.format_diagnostic(diagnostic).await;
				state.queue_message(&message);
				true
			},

			tg::progress::Event::Indicators(indicators) => {
				state.indicators = indicators
					.into_iter()
					.filter(|indicator| {
						indicator.current.is_none_or(|current| current > 0)
							|| indicator.total.is_some_and(|total| total > 0)
					})
					.map(|i| (i.name.clone(), i))
					.collect();
				false
			},

			tg::progress::Event::Resolved(edge) => {
				if !self.args.verbosity.verbose() {
					return false;
				}
				let message = Self::format_resolved_referent(&edge);
				state.queue_message(&message);
				true
			},
			tg::progress::Event::Log(log) => {
				state.queue_clear();
				if let Some(level) = log.level {
					write!(state.frame, "{} ", Self::progress_level_prefix(&level)).unwrap();
				}
				writeln!(state.frame, "{}", log.message).unwrap();
				true
			},

			tg::progress::Event::Output(output) => {
				state.clear();
				state.indicators.clear();
				f(self, &output);
				state.output.replace(output);
				false
			},
		}
	}
}

impl<T> State<T> {
	fn clear(&mut self) {
		self.queue_clear();
		self.write_frame();
	}

	fn queue_message(&mut self, message: &str) {
		self.queue_clear();
		let choice = anstream::stderr().current_choice();
		let mut writer = anstream::AutoStream::new(self.frame.buffer(), choice);
		writeln!(writer, "{message}").unwrap();
	}

	fn queue_clear(&mut self) {
		match self.lines.take() {
			Some(n) if n > 0 => {
				ct::queue!(
					self.frame,
					ct::cursor::MoveToPreviousLine(n),
					ct::terminal::Clear(ct::terminal::ClearType::FromCursorDown),
				)
				.unwrap();
			},
			_ => (),
		}
	}

	fn print(&mut self) {
		// Get the size of the tty.
		let size = ct::terminal::size().map_or((64, 64), |(columns, rows)| {
			(columns.to_usize().unwrap(), rows.to_usize().unwrap())
		});

		// Render the indicators.
		let title_length = self
			.indicators
			.values()
			.map(|indicator| indicator.title.len())
			.max();
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap()
			.as_millis();
		for indicator in self.indicators.values() {
			const SPINNER: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
			let mut line = String::new();
			let position = (now / (1000 / 10)) % 10;
			let position = position.to_usize().unwrap();
			let spinner = crossterm::style::Stylize::blue(SPINNER[position]);
			write!(line, "{spinner}").unwrap();
			write!(
				line,
				" {:title_length$}",
				indicator.title,
				title_length = title_length.unwrap(),
			)
			.unwrap();
			write!(line, " {indicator}").unwrap();
			let line = clip(&line, size.0);
			writeln!(self.frame, "{line}").unwrap();
		}

		// Write the clear, any message, and the indicators together.
		self.write_frame();
		self.lines.replace(self.indicators.len().to_u16().unwrap());
	}

	fn write_frame(&mut self) {
		self.frame.write_to(&mut Stderr).unwrap();
	}
}
