use {
	crate::Cli,
	anstream::{eprint, eprintln},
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
	indicators: IndexMap<String, tg::progress::Indicator>,
	lines: Option<u16>,
	output: Option<T>,
	tty: std::io::Stderr,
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
		let quiet = self.args.quiet.get();
		if quiet || !tangram_util::tty::is_foreground_controlling_tty(libc::STDERR_FILENO) {
			let mut stream = pin!(stream);
			let mut output = None;
			while let Some(event) = stream.try_next().await? {
				match event {
					tg::progress::Event::Diagnostic(diagnostic) => {
						self.print_diagnostic(tg::Referent::with_node(diagnostic.try_into()?))
							.await;
					},
					tg::progress::Event::Indicators(_) => (),
					tg::progress::Event::Resolved(edge) => self.print_info_referent(&edge),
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
			indicators: IndexMap::new(),
			lines: None,
			output: None,
			tty: std::io::stderr(),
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
				future::Either::Right(_) => (),
			}
			state.clear();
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
				let node = diagnostic.try_into().unwrap();
				let referent = tg::Referent::with_node(node);
				self.print_diagnostic(referent).await;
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
				self.print_info_referent(&edge);
				true
			},
			tg::progress::Event::Log(log) => {
				if let Some(level) = log.level {
					write!(state.tty, "{} ", Self::progress_level_prefix(&level)).unwrap();
				}
				writeln!(state.tty, "{}", log.message).unwrap();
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
		match self.lines.take() {
			Some(n) if n > 0 => {
				ct::queue!(
					self.tty,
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
			writeln!(self.tty, "{line}").unwrap();
		}

		// Flush the tty.
		self.tty.flush().unwrap();

		// Set the lines.
		self.lines.replace(self.indicators.len().to_u16().unwrap());
	}
}
