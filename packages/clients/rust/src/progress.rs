use {
	crate::prelude::*,
	crossterm::{self as ct, style::Stylize as _},
	futures::{FutureExt as _, Stream, StreamExt as _, future},
	indexmap::IndexMap,
	num::ToPrimitive as _,
	std::{fmt::Write as _, path::Path, pin::pin, time::Duration},
	tangram_futures::stream::TryExt as _,
	tokio::io::AsyncReadExt as _,
};

mod handle;

pub use self::handle::Handle;

/// The default capacity of a progress handle's channel.
pub const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

#[derive(Clone, Copy, Debug)]
pub struct Config {
	pub interval: Duration,
}

#[derive(
	Clone,
	Debug,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Event<T> {
	#[tangram_serialize(id = 0)]
	Diagnostic(tg::diagnostic::Data),
	#[tangram_serialize(id = 1)]
	Indicators(Vec<Indicator>),
	#[tangram_serialize(id = 2)]
	Log(Log),
	#[tangram_serialize(id = 3)]
	Output(T),
	#[tangram_serialize(id = 4)]
	Resolved(tg::Referent),
}

#[derive(
	Clone,
	Debug,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Indicator {
	#[tangram_serialize(id = 0)]
	pub current: Option<u64>,
	#[tangram_serialize(id = 1)]
	pub format: IndicatorFormat,
	#[tangram_serialize(id = 2)]
	pub name: String,
	#[tangram_serialize(id = 3)]
	pub title: String,
	#[tangram_serialize(id = 4)]
	pub total: Option<u64>,
}

#[derive(
	Clone,
	Debug,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum IndicatorFormat {
	#[tangram_serialize(id = 0)]
	Bytes,
	#[tangram_serialize(id = 1)]
	Normal,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Log {
	#[tangram_serialize(id = 0)]
	pub level: Option<Level>,
	#[tangram_serialize(id = 1)]
	pub message: String,
}

#[derive(
	Clone,
	Debug,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum Level {
	#[tangram_serialize(id = 0)]
	Error,
	#[tangram_serialize(id = 1)]
	Info,
	#[tangram_serialize(id = 2)]
	Success,
	#[tangram_serialize(id = 3)]
	Warning,
}

impl<T> Event<T> {
	pub fn map_output<U>(self, f: impl FnOnce(T) -> U) -> Event<U> {
		match self {
			Self::Resolved(edge) => Event::Resolved(edge),
			Self::Log(log) => Event::Log(log),
			Self::Diagnostic(diagnostic) => Event::Diagnostic(diagnostic),
			Self::Indicators(indicators) => Event::Indicators(indicators),
			Self::Output(value) => Event::Output(f(value)),
		}
	}

	pub fn try_map_output<U, E>(
		self,
		f: impl FnOnce(T) -> std::result::Result<U, E>,
	) -> std::result::Result<Event<U>, E> {
		match self {
			Self::Resolved(edge) => Ok(Event::Resolved(edge)),
			Self::Log(log) => Ok(Event::Log(log)),
			Self::Diagnostic(diagnostic) => Ok(Event::Diagnostic(diagnostic)),
			Self::Indicators(indicators) => Ok(Event::Indicators(indicators)),
			Self::Output(value) => f(value).map(Event::Output),
		}
	}
}

impl std::fmt::Display for Indicator {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		const LENGTH: u64 = 20;
		if let (Some(current), Some(total)) = (self.current, self.total) {
			write!(f, "[")?;
			let n = current
				.checked_mul(LENGTH)
				.and_then(|value| value.checked_div(total))
				.map_or(LENGTH, |n| n.min(LENGTH));
			for _ in 0..n {
				write!(f, "=")?;
			}
			if current < total {
				write!(f, ">")?;
			} else {
				write!(f, "=")?;
			}
			for _ in n..LENGTH {
				write!(f, " ")?;
			}
			write!(f, "]")?;
		}
		if let Some(current) = self.current {
			if self.total.is_some() {
				write!(f, " ")?;
			}
			match self.format {
				tg::progress::IndicatorFormat::Normal => {
					write!(f, "{current}")?;
				},
				tg::progress::IndicatorFormat::Bytes => {
					let current = byte_unit::Byte::from_u64(current)
						.get_appropriate_unit(byte_unit::UnitType::Decimal);
					write!(f, "{current:#.1}")?;
				},
			}
			if let Some(total) = self.total
				&& total > 0
			{
				match self.format {
					tg::progress::IndicatorFormat::Normal => {
						write!(f, " of {total}")?;
					},
					tg::progress::IndicatorFormat::Bytes => {
						let total = byte_unit::Byte::from_u64(total)
							.get_appropriate_unit(byte_unit::UnitType::Decimal);
						write!(f, " of {total:#.1}")?;
					},
				}
				let percent = 100.0 * current.to_f64().unwrap() / total.to_f64().unwrap();
				write!(f, " {percent:.2}%")?;
			}
		}

		Ok(())
	}
}

impl<T> TryFrom<Event<T>> for tangram_http::sse::Event
where
	T: deser::Serialize,
{
	type Error = tg::Error;

	fn try_from(value: Event<T>) -> Result<Self, Self::Error> {
		let event = match value {
			Event::Diagnostic(data) => {
				let data = deser_json::to_string(&data)
					.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
				tangram_http::sse::Event {
					event: Some("diagnostic".to_owned()),
					data,
					..Default::default()
				}
			},
			Event::Indicators(data) => {
				let data = deser_json::to_string(&data)
					.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
				tangram_http::sse::Event {
					event: Some("indicators".to_owned()),
					data,
					..Default::default()
				}
			},
			Event::Resolved(data) => {
				let data = deser_json::to_string(&data)
					.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
				tangram_http::sse::Event {
					event: Some("resolved".to_owned()),
					data,
					..Default::default()
				}
			},
			Event::Log(data) => {
				let data = deser_json::to_string(&data)
					.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
				tangram_http::sse::Event {
					event: Some("log".to_owned()),
					data,
					..Default::default()
				}
			},
			Event::Output(data) => {
				let data = deser_json::to_string(&data)
					.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
				tangram_http::sse::Event {
					event: Some("output".to_owned()),
					data,
					..Default::default()
				}
			},
		};
		Ok(event)
	}
}

impl<T> TryFrom<tangram_http::sse::Event> for Event<T>
where
	T: deser::de::DeserializeOwned,
{
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.event.as_deref() {
			Some("diagnostic") => {
				let data = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the data"))?;
				Ok(Self::Diagnostic(data))
			},
			Some("indicators") => {
				let data = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the data"))?;
				Ok(Self::Indicators(data))
			},
			Some("resolved") => {
				let data = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the data"))?;
				Ok(Self::Resolved(data))
			},
			Some("log") => {
				let data = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the data"))?;
				Ok(Self::Log(data))
			},
			Some("output") => {
				let data = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the data"))?;
				Ok(Self::Output(data))
			},
			_ => Err(tg::error!("invalid event")),
		}
	}
}

impl Default for Config {
	fn default() -> Self {
		Self {
			interval: Duration::from_millis(100),
		}
	}
}

struct State<I, T, W> {
	indicators: IndexMap<String, tg::progress::Indicator>,
	instance: I,
	is_tty: bool,
	lines: Option<u16>,
	output: Option<T>,
	writer: W,
}

pub async fn write_progress_stream<I, T>(
	instance: &I,
	stream: impl Stream<Item = tg::Result<tg::progress::Event<T>>>,
	writer: impl std::io::Write,
	is_tty: bool,
) -> tg::Result<T>
where
	I: tg::Instance,
{
	if std::env::var("TANGRAM_QUIET")
		.ok()
		.and_then(|value| value.parse().ok())
		.unwrap_or(false)
	{
		let stream = pin!(stream);
		let output = stream
			.try_last()
			.await?
			.and_then(|event| event.try_unwrap_output().ok())
			.ok_or_else(|| tg::error!("stream ended without output"))?;
		return Ok(output);
	}

	let mut state = State {
		indicators: IndexMap::new(),
		instance: instance.clone(),
		is_tty,
		lines: None,
		output: None,
		writer,
	};

	let interval = instance.arg().progress.interval;
	let mut interval = tokio::time::interval(interval);
	let mut stream = pin!(stream);
	loop {
		let next = stream.next();
		let tick = interval.tick().boxed();
		let either = future::select(next, tick).await;
		match either {
			future::Either::Left((Some(Ok(event)), _)) => {
				let is_indicators = event.is_indicators();
				state.render_progress_stream_update(event).await;
				if is_indicators {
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

impl<I, T, W> State<I, T, W>
where
	I: tg::Instance,
	W: std::io::Write,
{
	async fn render_progress_stream_update(&mut self, event: tg::progress::Event<T>) {
		match event {
			tg::progress::Event::Diagnostic(diagnostic) => {
				let diagnostic = diagnostic.try_into().unwrap();
				self.print_diagnostic(diagnostic).boxed_local().await;
			},

			tg::progress::Event::Indicators(indicators) => {
				self.indicators = indicators
					.into_iter()
					.map(|i| (i.name.clone(), i))
					.collect();
			},

			tg::progress::Event::Resolved(edge) => {
				writeln!(self.writer, "info {edge}").unwrap();
			},
			tg::progress::Event::Log(log) => {
				if let Some(level) = log.level {
					match level {
						tg::progress::Level::Success => {
							write!(self.writer, "{} ", "success".green().bold()).unwrap();
						},
						tg::progress::Level::Info => {
							write!(self.writer, "{} ", "info".blue().bold()).unwrap();
						},
						tg::progress::Level::Warning => {
							write!(self.writer, "{} ", "warning".yellow().bold()).unwrap();
						},
						tg::progress::Level::Error => {
							write!(self.writer, "{} ", "error".red().bold()).unwrap();
						},
					}
				}
				writeln!(self.writer, "{}", log.message).unwrap();
			},

			tg::progress::Event::Output(output) => {
				self.output.replace(output);
			},
		}
	}

	fn clear(&mut self) {
		let n = self.lines.take();
		if let Some(n) = n
			&& self.is_tty
		{
			ct::queue!(
				self.writer,
				ct::cursor::MoveToPreviousLine(n),
				ct::terminal::Clear(ct::terminal::ClearType::FromCursorDown),
			)
			.unwrap();
		}
	}

	fn print(&mut self) {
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
			writeln!(self.writer, "{line}").unwrap();
		}

		// Flush the tty.
		self.writer.flush().unwrap();

		// Set the lines.
		self.lines.replace(self.indicators.len().to_u16().unwrap());
	}

	pub(crate) async fn print_diagnostic(&mut self, diagnostic: tg::Diagnostic) {
		let severity = match diagnostic.severity {
			tg::diagnostic::Severity::Error => "error".red().bold(),
			tg::diagnostic::Severity::Warning => "warning".yellow().bold(),
			tg::diagnostic::Severity::Info => "info".blue().bold(),
			tg::diagnostic::Severity::Hint => "hint".cyan().bold(),
		};
		writeln!(self.writer, "{severity} {}", diagnostic.message).unwrap();
		if let Some(location) = &diagnostic.location {
			Box::pin(self.print_location(location, &diagnostic.message)).await;
		}
	}

	async fn print_location(&mut self, location: &tg::module::Location, message: &str) {
		let tg::module::Location { module, range } = location;
		match &module.referent.node {
			tg::module::Source::Edge(edge) => {
				let mut title = String::new();
				if let Some(tag) = module.referent.tag() {
					write!(title, "{tag}").unwrap();
					if let Some(path) = module.referent.path() {
						write!(title, ":{}", path.display()).unwrap();
					}
				} else if let Some(path) = module.referent.path() {
					if path.components().next().is_some_and(|component| {
						matches!(component, std::path::Component::Normal(_))
					}) {
						write!(title, "./").unwrap();
					}
					write!(title, "{}", path.display()).unwrap();
				} else {
					write!(title, "<unknown>").unwrap();
				}
				if true {
					self.print_code_with_edge(&title, range, message, edge)
						.await;
				} else {
					writeln!(
						self.writer,
						"   {title}:{}:{}",
						location.range.start.line + 1,
						location.range.start.character + 1,
					)
					.unwrap();
				}
			},

			tg::module::Source::Path(path) => {
				if true {
					self.print_code_with_path(&path.display().to_string(), range, message, path)
						.await;
				} else {
					writeln!(
						self.writer,
						"   {}:{}:{}",
						path.display(),
						location.range.start.line + 1,
						location.range.start.character + 1,
					)
					.unwrap();
				}
			},
		}
	}

	async fn print_code_with_edge(
		&mut self,
		title: &str,
		range: &tg::Range,
		message: &str,
		edge: &tg::graph::Edge<tg::Object>,
	) {
		let file = match edge {
			tg::graph::Edge::Index(_) => return,
			tg::graph::Edge::Pointer(pointer) => {
				let Ok(artifact) = pointer.get_with_instance(&self.instance).await else {
					return;
				};
				let Ok(file) = artifact.try_unwrap_file() else {
					return;
				};
				file
			},
			tg::graph::Edge::Object(object) => {
				let Ok(file) = object.clone().try_unwrap_file() else {
					return;
				};
				file
			},
		};
		let Ok(text) = file.text_with_instance(&self.instance).await else {
			return;
		};
		self.print_code(title, range, message, text);
	}

	async fn print_code_with_path(
		&mut self,
		title: &str,
		range: &tg::Range,
		message: &str,
		path: &Path,
	) {
		let Ok(file) = tokio::fs::File::open(path).await else {
			return;
		};
		let mut reader = tokio::io::BufReader::new(file);
		let mut buffer = Vec::new();
		reader.read_to_end(&mut buffer).await.ok();
		let Ok(text) = String::from_utf8(buffer) else {
			return;
		};
		self.print_code(title, range, message, text);
	}

	fn print_code(&mut self, title: &str, range: &tg::Range, message: &str, text: String) {
		let range = range
			.try_to_byte_range_in_string(&text, tg::position::Encoding::Utf8)
			.unwrap_or(0..text.len());
		let label = miette::LabeledSpan::new_with_span(Some(message.to_owned()), range);
		let code = miette::NamedSource::new(title, text).with_language("JavaScript");
		let diagnostic = miette::diagnostic!(labels = vec![label], "hello world wow");
		let report = miette::Report::new(diagnostic).with_source_code(code);
		let mut string = String::new();
		write!(string, "{report:?}").unwrap();
		let string = &string[string.find('\n').unwrap() + 1..].trim_end();
		writeln!(self.writer, "{string}").unwrap();
	}
}
