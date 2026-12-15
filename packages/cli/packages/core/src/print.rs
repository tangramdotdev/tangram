//! Use `print_string` for plain text, `print_referent` for references and `print_value` for Tangram values.
//! Pass the original response and a command-specific renderer to `print_table` for structured results.
//! Use `print_json` for documents that only support JSON.
//! Use `Table::record` for one item, `Table::new` for lists and `print_stream` for incremental results.
//! Validate the selected format before a command makes changes. Keep diagnostics on stderr.

use {
	crate::Cli,
	anstream::{eprintln, println},
	crossterm::style::Stylize,
	futures::{Stream, TryStreamExt as _},
	std::{io::IsTerminal as _, pin::pin},
	tangram_client::prelude::*,
	tokio::io::AsyncWriteExt as _,
	usage_rs as usage,
};

mod table;

pub use table::{Cell, Row, Table};

pub mod metadata;
pub mod process;
pub mod record;
pub mod sandbox;

const INDENTATION: &str = "  ";

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	/// Whether to print blobs in the value.
	#[usage(long = "blobs")]
	pub blobs: bool,

	/// The depth with which to print the value.
	#[usage(long = "depth", value_name = "DEPTH")]
	pub depth: Option<Depth>,

	/// Select the output format.
	#[usage(long = "print", value_enum, value_name = "FORMAT", conflicts = ["--json", "--table"])]
	pub format: Option<Format>,

	/// Print JSON.
	#[usage(long, conflicts = "--table")]
	pub json: bool,

	#[usage(flatten)]
	pub style: Style,

	/// Print a human-readable table.
	#[usage(long)]
	pub table: bool,

	/// Whether to print the tokens of the value's referents.
	#[usage(flatten)]
	pub tokens: Tokens,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct JsonOptions {
	/// Select JSON output.
	#[usage(
		long = "print",
		value_enum,
		value_name = "FORMAT",
		conflicts = "--json"
	)]
	pub format: Option<JsonFormat>,

	/// Print JSON.
	#[usage(long)]
	pub json: bool,

	#[usage(flatten)]
	pub style: Style,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Style {
	/// Print compact JSON or TGON.
	#[usage(long, conflicts = "--pretty")]
	compact: bool,

	/// Pretty-print JSON or TGON, including TGON in tables.
	#[usage(long)]
	pretty: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum JsonFormat {
	Json,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Tokens {
	/// Do not print the tokens of the value's referents.
	#[usage(
		default_missing = "true",
		long = "no-tokens",
		overrides = "--tokens",
		require_equals = true,
		value_name = "BOOL"
	)]
	no_tokens: Option<bool>,

	/// Print the tokens of the value's referents.
	#[usage(
		default_missing = "true",
		long = "tokens",
		overrides = "--no-tokens",
		require_equals = true,
		value_name = "BOOL"
	)]
	tokens: Option<bool>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct OutputOptions {
	/// Print the complete operation output.
	#[usage(long)]
	pub verbose: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum Depth {
	Finite(u64),
	Infinite,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum Format {
	Json,
	String,
	Table,
	Tgon,
}

impl Options {
	#[must_use]
	pub fn format(&self) -> Option<Format> {
		if self.json {
			Some(Format::Json)
		} else if self.table {
			Some(Format::Table)
		} else {
			self.format
		}
	}

	pub fn validate_table(&self) -> tg::Result<()> {
		if matches!(self.format(), Some(Format::String | Format::Tgon)) {
			return Err(tg::error!("expected --print=table or --print=json"));
		}
		Ok(())
	}

	pub fn validate_referent(&self) -> tg::Result<()> {
		if matches!(self.format(), Some(Format::String | Format::Table)) {
			return Err(tg::error!("expected --print=tgon or --print=json"));
		}
		Ok(())
	}

	pub fn validate_string(&self) -> tg::Result<()> {
		if matches!(self.format(), Some(Format::Table | Format::Tgon)) {
			return Err(tg::error!("expected --print=string or --print=json"));
		}
		Ok(())
	}

	#[must_use]
	fn table_format(&self) -> Format {
		self.format().unwrap_or_else(|| {
			if std::io::stdout().is_terminal() {
				Format::Table
			} else {
				Format::Json
			}
		})
	}
}

impl Style {
	fn pretty(&self) -> bool {
		self.pretty || (!self.compact && std::io::stdout().is_terminal())
	}
}

impl Tokens {
	#[must_use]
	pub fn get(&self) -> bool {
		self.tokens
			.or(self.no_tokens.map(|value| !value))
			.unwrap_or(true)
	}
}

impl Cli {
	pub fn print_string(value: impl std::fmt::Display, options: &Options) -> tg::Result<()> {
		match options.format().unwrap_or(Format::String) {
			Format::Json => println!("{}", json(&value.to_string(), options.style.pretty())?),
			Format::String => println!("{value}"),
			_ => return Err(tg::error!("expected --print=string or --print=json")),
		}
		Ok(())
	}

	pub fn print_strings(
		values: impl Iterator<Item = impl std::fmt::Display>,
		options: &Options,
	) -> tg::Result<()> {
		if options.format().unwrap_or(Format::String) == Format::Json {
			let strings = values.map(|value| value.to_string()).collect::<Vec<_>>();
			if let [value] = strings.as_slice() {
				Self::print_string(value, options)?;
			} else {
				println!("{}", json(&strings, options.style.pretty())?);
			}
		} else {
			for value in values {
				Self::print_string(value, options)?;
			}
		}
		Ok(())
	}

	pub async fn print_json<T: serde::Serialize + ?Sized>(
		&self,
		value: &T,
		options: JsonOptions,
	) -> tg::Result<()> {
		write_json(value, options.style.pretty()).await?;
		Ok(())
	}

	/// Render a command's table only for human output. Serialize the original value for JSON.
	pub async fn print_table<T: serde::Serialize + ?Sized>(
		&self,
		value: &T,
		options: Options,
		render: impl FnOnce(&T) -> tg::Result<Table>,
	) -> tg::Result<()> {
		let output = match options.table_format() {
			Format::Json => return write_json(value, options.style.pretty()).await,
			Format::Table => render(value)?.render(color(), options.style.pretty, width()),
			_ => return Err(tg::error!("expected --print=table or --print=json")),
		};
		write_output(&output).await?;
		Ok(())
	}

	/// Use fixed column widths so that each row can be written as soon as it arrives.
	pub async fn print_stream<
		T: serde::Serialize,
		S: Stream<Item = tg::Result<T>>,
		const N: usize,
	>(
		&self,
		stream: S,
		options: Options,
		columns: [(&str, usize); N],
		render: impl Fn(&T) -> Row,
	) -> tg::Result<()> {
		let mut stdout = tokio::io::BufWriter::new(tokio::io::stdout());
		let mut stream = pin!(stream);
		match options.table_format() {
			Format::Json => {
				let pretty = options.style.pretty();
				stdout.write_all(b"[").await.map_err(write_error)?;
				let mut first = true;
				while let Some(value) = stream.try_next().await? {
					let mut text = json(&value, pretty)?;
					if !first {
						stdout.write_all(b",").await.map_err(write_error)?;
					}
					if pretty {
						stdout.write_all(b"\n  ").await.map_err(write_error)?;
						text = text.replace('\n', "\n  ");
					}
					stdout
						.write_all(text.as_bytes())
						.await
						.map_err(write_error)?;
					stdout.flush().await.map_err(write_error)?;
					first = false;
				}
				if pretty && !first {
					stdout.write_all(b"\n").await.map_err(write_error)?;
				}
				stdout.write_all(b"]\n").await.map_err(write_error)?;
			},
			Format::Table => {
				let header = Row::new(columns.map(|(name, _)| Cell::header(name)));
				let layout =
					table::Layout::new(columns.map(|(_, width)| width).into(), color(), width());
				stdout
					.write_all(layout.start(Some(&header)).as_bytes())
					.await
					.map_err(write_error)?;
				while let Some(value) = stream.try_next().await? {
					let row = layout.row(&render(&value));
					stdout
						.write_all(row.as_bytes())
						.await
						.map_err(write_error)?;
					stdout.flush().await.map_err(write_error)?;
				}
				stdout
					.write_all(layout.end().as_bytes())
					.await
					.map_err(write_error)?;
			},
			_ => return Err(tg::error!("expected --print=table or --print=json")),
		}
		stdout.flush().await.map_err(write_error)?;
		Ok(())
	}

	pub fn print_referent<T: std::fmt::Display>(
		referent: &tg::Referent<T>,
		options: &Options,
	) -> tg::Result<()> {
		let format = options.format().unwrap_or(Format::Tgon);
		let string = Self::format_referent(
			referent,
			format == Format::Tgon && color(),
			options.tokens.get(),
		);
		match format {
			Format::Json => println!("{}", json(&string, options.style.pretty())?),
			Format::Tgon => println!("{string}"),
			_ => return Err(tg::error!("expected --print=tgon or --print=json")),
		}
		Ok(())
	}

	pub fn print_referents<T: std::fmt::Display>(
		referents: &[tg::Referent<T>],
		options: &Options,
	) -> tg::Result<()> {
		if options.format().unwrap_or(Format::Tgon) == Format::Json {
			let values = referents
				.iter()
				.map(|item| Self::format_referent(item, false, options.tokens.get()))
				.collect::<Vec<_>>();
			println!("{}", json(&values, options.style.pretty())?);
		} else {
			for item in referents {
				Self::print_referent(item, options)?;
			}
		}
		Ok(())
	}

	pub fn print_info_referent<T>(&self, referent: &tg::Referent<T>, options: &Options)
	where
		T: std::fmt::Display,
	{
		if self.args.quiet.get() {
			return;
		}
		let color = std::io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none();
		let string = Self::format_referent(referent, color, options.tokens.get());
		self.print_info_message(&string);
	}

	#[must_use]
	pub fn format_referent<T>(referent: &tg::Referent<T>, color: bool, tokens: bool) -> String
	where
		T: std::fmt::Display,
	{
		let options = tg::value::print::Options {
			color,
			tokens,
			..Default::default()
		};
		let mut string = String::new();
		let mut printer = tg::value::print::Printer::new(&mut string, options);
		printer.referent(referent).unwrap();
		string
	}

	pub async fn print_value(
		&mut self,
		value: &tg::Value,
		options: Options,
		location: Option<tg::location::Arg>,
	) -> tg::Result<()> {
		match options.format().unwrap_or(Format::Tgon) {
			Format::Json => {
				let data = value.to_data();
				let data = if options.tokens.get() {
					data
				} else {
					data.without_location_and_tokens()
				};
				println!("{}", json(&data, options.style.pretty())?);
				return Ok(());
			},
			Format::String => {
				let tg::Value::String(value) = value else {
					return Err(tg::error!("expected a string value"));
				};
				return Self::print_string(value, &options);
			},
			Format::Table => {
				return Err(tg::error!(
					"expected --print=tgon, --print=json or --print=string"
				));
			},
			Format::Tgon => (),
		}

		// Load the objects requested for TGON output.
		let depth = match options.depth.unwrap_or(Depth::Finite(0)) {
			Depth::Finite(depth) => Some(depth),
			Depth::Infinite => None,
		};
		if depth != Some(0) && !value.objects().is_empty() {
			let client = self.client().await?;
			let load = tg::value::load::Options {
				blobs: options.blobs,
				depth,
				location,
			};
			value.load_with_instance(&client, load).await?;
		}

		// Print the value.
		let options = tg::value::print::Options {
			blobs: options.blobs,
			color: color(),
			depth,
			indent: 0,
			indentation: options.style.pretty().then_some(INDENTATION),
			tokens: options.tokens.get(),
		};
		let output = value.print(options);
		let mut stdout = tokio::io::BufWriter::new(tokio::io::stdout());
		stdout
			.write_all(output.as_bytes())
			.await
			.map_err(write_error)?;
		stdout.write_all(b"\n").await.map_err(write_error)?;
		stdout.flush().await.map_err(write_error)?;

		Ok(())
	}

	pub fn print_location_and_tokens(
		&self,
		location: Option<&tg::Location>,
		tokens: &tg::authorization::Tokens,
	) -> tg::Result<()> {
		if let Some(location) = location {
			let location = serde_json::to_string(location)
				.map_err(|error| tg::error!(!error, "failed to serialize the location"))?;
			self.print_info_message(&location);
		}
		if !tokens.is_empty() {
			let tokens = serde_json::to_string(tokens)
				.map_err(|error| tg::error!(!error, "failed to serialize the tokens"))?;
			self.print_info_message(&tokens);
		}

		Ok(())
	}

	pub fn print_info_message(&self, string: &str) {
		if self.args.quiet.get() {
			return;
		}
		eprintln!("{} {string}", "info".blue().bold());
	}

	pub fn print_warning_message(string: &str) {
		eprintln!("{} {string}", "warning".yellow().bold());
	}

	pub fn print_error_message(string: &str) {
		eprintln!("{} {string}", "error".red().bold());
	}
}

impl std::str::FromStr for Depth {
	type Err = tg::Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let depth = if matches!(s, "inf" | "infinite" | "infinity") {
			Self::Infinite
		} else {
			s.parse()
				.map(Self::Finite)
				.map_err(|_| tg::error!("invalid depth"))?
		};
		Ok(depth)
	}
}

fn color() -> bool {
	std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none()
}

fn width() -> usize {
	if std::io::stdout().is_terminal() {
		match crossterm::terminal::size() {
			Ok((width, _)) if width > 0 => usize::from(width),
			_ => 100,
		}
	} else {
		120
	}
}

async fn write_json<T: serde::Serialize + ?Sized>(value: &T, pretty: bool) -> tg::Result<()> {
	let mut output = json(value, pretty)?;
	output.push('\n');
	write_output(&output).await?;
	Ok(())
}

async fn write_output(output: &str) -> tg::Result<()> {
	let mut stdout = tokio::io::stdout();
	stdout
		.write_all(output.as_bytes())
		.await
		.map_err(write_error)?;
	stdout.flush().await.map_err(write_error)?;
	Ok(())
}

fn json<T: serde::Serialize + ?Sized>(value: &T, pretty: bool) -> tg::Result<String> {
	let result = if pretty {
		serde_json::to_string_pretty(value)
	} else {
		serde_json::to_string(value)
	};
	result.map_err(|error| tg::error!(!error, "failed to serialize the value"))
}

fn write_error(error: std::io::Error) -> tg::Error {
	tg::error!(!error, "failed to write to stdout")
}
