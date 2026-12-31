//! Use `print_string` for plain text, `print_referent` for references and `print_value` for Tangram values.
//! Use `print_id` for operations that return an ID by default and their complete response with `--raw`.
//! Pass the original response and a command-specific renderer to `print_table` for structured results.
//! Use `print_json` for documents that only support JSON.
//! Use `print_record` for one item, `Table::new` for lists and `print_stream` for incremental results.
//! Flatten a selection schema on table commands and apply it before contacting the server.
//! Validate the selected format before a command makes changes. Keep diagnostics on stderr.

use {
	crate::{Cli, Depth, terminal::eprintln},
	anstream::println,
	crossterm::style::{Color, Stylize as _},
	futures::{Stream, TryStreamExt as _},
	std::{fmt::Write as _, io::IsTerminal as _, pin::pin},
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
pub mod selection;
pub mod stream;

const INDENTATION: &str = "  ";

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	/// Select the output format.
	#[usage(long = "print", value_enum, value_name = "FORMAT", conflicts = ["--json", "--table"])]
	pub format: Option<Format>,

	/// Print JSON.
	#[usage(long, conflicts = "--table")]
	pub json: bool,

	#[usage(skip)]
	pub pagination: Pagination,

	/// Print the complete response as JSON, with one line per stream item when piped.
	#[usage(long, conflicts = ["--json", "--plain", "--pretty", "--print", "--table"])]
	pub raw: bool,

	#[usage(skip)]
	pub selection: selection::Selection,

	#[usage(flatten)]
	pub style: StyleArgs,

	/// Print a human-readable table.
	#[usage(long)]
	pub table: bool,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct NodeOptions {
	/// Select the output format.
	#[usage(long = "print", value_enum, value_name = "FORMAT", conflicts = ["--bytes", "--json", "--table"])]
	pub format: Option<NodeFormat>,

	/// Print JSON.
	#[usage(long, conflicts = ["--blobs", "--bytes", "--depth", "--table"])]
	pub json: bool,

	#[usage(flatten)]
	pub object: ObjectArgs,

	/// Print the complete response as JSON, with one line per stream item when piped.
	#[usage(long, conflicts = ["--blobs", "--bytes", "--depth", "--json", "--plain", "--pretty", "--print", "--table"])]
	pub raw: bool,

	/// Print a human-readable table.
	#[usage(long, conflicts = ["--blobs", "--bytes", "--depth"])]
	pub table: bool,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct ObjectOptions {
	/// Print the object as TGON (the default).
	#[usage(long = "print", value_enum, value_name = "FORMAT", conflicts = ["--bytes", "--raw"])]
	pub format: Option<ObjectFormat>,

	#[usage(flatten)]
	pub object: ObjectArgs,

	/// Print the complete client response as JSON.
	#[usage(long, conflicts = ["--blobs", "--bytes", "--depth", "--plain", "--pretty"])]
	pub raw: bool,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct ReferentOptions {
	/// Select the output format.
	#[usage(
		long = "print",
		value_enum,
		value_name = "FORMAT",
		conflicts = "--json"
	)]
	pub format: Option<ReferentFormat>,

	/// Print JSON.
	#[usage(long)]
	pub json: bool,

	/// Print the complete response as JSON, with one line per stream item when piped.
	#[usage(long, conflicts = ["--json", "--plain", "--pretty", "--print"])]
	pub raw: bool,

	#[usage(flatten)]
	pub style: StyleArgs,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct StringOptions {
	/// Select the output format.
	#[usage(
		long = "print",
		value_enum,
		value_name = "FORMAT",
		conflicts = "--json"
	)]
	pub format: Option<StringFormat>,

	/// Print JSON.
	#[usage(long)]
	pub json: bool,

	/// Print the complete response as JSON, with one line per stream item when piped.
	#[usage(long, conflicts = ["--json", "--plain", "--pretty", "--print"])]
	pub raw: bool,

	#[usage(flatten)]
	pub style: StyleArgs,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct ValueOptions {
	/// Select the output format.
	#[usage(
		long = "print",
		value_enum,
		value_name = "FORMAT",
		conflicts = "--json"
	)]
	pub format: Option<ValueFormat>,

	/// Print JSON.
	#[usage(long, conflicts = ["--blobs", "--depth"])]
	pub json: bool,

	/// Print the complete response as JSON, with one line per stream item when piped.
	#[usage(long, conflicts = ["--blobs", "--depth", "--json", "--plain", "--pretty", "--print"])]
	pub raw: bool,

	#[usage(flatten)]
	pub style: StyleArgs,

	#[usage(flatten)]
	pub tgon: TgonArgs,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Pagination {
	pub next: bool,
	pub previous: bool,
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

	/// Print the complete response as JSON.
	#[usage(long, conflicts = ["--json", "--plain", "--pretty", "--print"])]
	pub raw: bool,

	#[usage(flatten)]
	pub style: StyleArgs,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct ObjectArgs {
	/// Write the serialized object bytes to stdout.
	#[usage(long, conflicts = ["--blobs", "--depth", "--plain", "--pretty"])]
	pub bytes: bool,

	#[usage(flatten)]
	pub style: StyleArgs,

	#[usage(flatten)]
	pub tgon: TgonArgs,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct StyleArgs {
	/// Use plain output (the default when stdout is piped).
	#[usage(long, conflicts = "--pretty")]
	plain: bool,

	/// Use pretty output (the terminal default for JSON, TGON, and trees).
	#[usage(long)]
	pretty: bool,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct TgonArgs {
	/// Include blob contents in TGON.
	#[usage(long)]
	pub blobs: bool,

	/// Set the depth of objects to load for TGON. Use inf for unlimited depth.
	#[usage(long, short = 'D')]
	pub depth: Option<Depth<u64>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Style {
	Plain,
	Pretty,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum JsonFormat {
	Json,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum Format {
	Json,
	Table,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum NodeFormat {
	Json,
	Table,
	Tgon,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum ObjectFormat {
	Tgon,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum ReferentFormat {
	Json,
	Tgon,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum StringFormat {
	Json,
	String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, usage::ValueEnum)]
pub enum ValueFormat {
	Json,
	String,
	Tgon,
}

impl Options {
	#[must_use]
	pub fn format(&self) -> Option<Format> {
		if self.json || self.raw {
			Some(Format::Json)
		} else if self.table {
			Some(Format::Table)
		} else {
			self.format
		}
	}

	async fn write_json<T: deser::Serialize + ?Sized>(&self, value: &T) -> tg::Result<()> {
		write_json(value, self.style.pretty()).await?;
		Ok(())
	}

	fn render(&self, table: Table) -> String {
		table.render(color(), self.style.pretty, width(), self.pagination)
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

impl NodeOptions {
	#[must_use]
	pub fn requires_object(&self) -> bool {
		self.object.bytes || self.object.tgon.is_explicit() || self.format == Some(NodeFormat::Tgon)
	}

	#[must_use]
	pub fn table_options(&self) -> Options {
		let format = match self.format {
			Some(NodeFormat::Json) => Some(Format::Json),
			Some(NodeFormat::Table) => Some(Format::Table),
			Some(NodeFormat::Tgon) | None => None,
		};
		Options {
			format,
			json: self.json,
			raw: self.raw,
			style: self.object.style.clone(),
			table: self.table,
			..Default::default()
		}
	}

	pub fn validate_selection(&self, selection: &selection::Selection) -> tg::Result<()> {
		if selection.is_explicit() && self.object.tgon.is_explicit() {
			return Err(tg::error!(
				"cannot combine --fields with --blobs or --depth"
			));
		}
		Ok(())
	}

	pub fn into_object_options(self) -> tg::Result<ObjectOptions> {
		if self.json
			|| self.table
			|| matches!(self.format, Some(NodeFormat::Json | NodeFormat::Table))
		{
			return Err(tg::error!(
				"expected --print=tgon, --bytes or --raw for an object"
			));
		}
		let format = self.format.map(|_| ObjectFormat::Tgon);
		let options = ObjectOptions {
			format,
			object: self.object,
			raw: self.raw,
		};

		Ok(options)
	}
}

impl ObjectOptions {
	#[must_use]
	pub fn into_value_options(self, object: &tg::Object) -> ValueOptions {
		let mut tgon = self.object.tgon;
		tgon.blobs |= matches!(object, tg::Object::Blob(_));
		tgon.depth.get_or_insert(Depth::Finite(1));
		ValueOptions {
			style: self.object.style,
			tgon,
			..Default::default()
		}
	}
}

impl ValueOptions {
	#[must_use]
	pub fn format(&self) -> Option<ValueFormat> {
		if self.json || self.raw {
			Some(ValueFormat::Json)
		} else {
			self.format
		}
	}

	pub fn validate(&self) -> tg::Result<()> {
		if self.tgon.is_explicit()
			&& matches!(self.format(), Some(ValueFormat::Json | ValueFormat::String))
		{
			return Err(tg::error!("--blobs and --depth require TGON output"));
		}
		Ok(())
	}

	pub fn string_options(&self) -> tg::Result<StringOptions> {
		if self.tgon.is_explicit() || self.format == Some(ValueFormat::Tgon) {
			return Err(tg::error!(
				"a process ID requires string or JSON output without --depth or --blobs"
			));
		}
		Ok(StringOptions {
			json: self.json || self.format == Some(ValueFormat::Json),
			raw: self.raw,
			style: self.style.clone(),
			..Default::default()
		})
	}
}

impl StyleArgs {
	#[must_use]
	pub fn pretty_table(&self) -> bool {
		self.pretty
	}

	#[must_use]
	pub fn resolve(&self) -> Style {
		if self.pretty || (!self.plain && std::io::stdout().is_terminal()) {
			Style::Pretty
		} else {
			Style::Plain
		}
	}

	fn pretty(&self) -> bool {
		self.resolve() == Style::Pretty
	}
}

impl TgonArgs {
	#[must_use]
	fn is_explicit(&self) -> bool {
		self.blobs || self.depth.is_some()
	}
}

impl Style {
	#[must_use]
	pub fn toggled(self) -> Self {
		match self {
			Self::Plain => Self::Pretty,
			Self::Pretty => Self::Plain,
		}
	}

	#[must_use]
	pub fn name(self) -> &'static str {
		match self {
			Self::Plain => "plain",
			Self::Pretty => "pretty",
		}
	}
}

impl Cli {
	pub fn print_string(value: impl std::fmt::Display, options: &StringOptions) -> tg::Result<()> {
		if options.json || options.format == Some(StringFormat::Json) {
			println!("{}", json(&value.to_string(), options.style.pretty())?);
		} else {
			println!("{value}");
		}
		Ok(())
	}

	pub fn print_strings(
		values: impl Iterator<Item = impl std::fmt::Display>,
		options: &StringOptions,
	) -> tg::Result<()> {
		if options.json || options.format == Some(StringFormat::Json) {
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

	pub async fn print_json<T: deser::Serialize + ?Sized>(
		&self,
		value: &T,
		options: JsonOptions,
	) -> tg::Result<()> {
		write_json(value, options.style.pretty()).await?;
		Ok(())
	}

	pub async fn print_raw<T: deser::Serialize + ?Sized>(value: &T) -> tg::Result<()> {
		write_json(value, StyleArgs::default().pretty()).await?;
		Ok(())
	}

	pub async fn print_raw_stream<T: deser::Serialize>(
		stream: impl Stream<Item = tg::Result<T>>,
	) -> tg::Result<()> {
		let mut stream = pin!(stream);
		while let Some(item) = stream.try_next().await? {
			Self::print_raw(&item).await?;
		}
		Ok(())
	}

	pub async fn print_record<T: record::Record + deser::Serialize>(
		&self,
		value: &T,
		options: Options,
	) -> tg::Result<()> {
		let selection = &options.selection;
		match options.table_format() {
			Format::Json => {
				if let Some(names) = selection.names() {
					let fields = selection.properties(value, names)?;
					options.write_json(&fields).await?;
				} else {
					options.write_json(value).await?;
				}
			},
			Format::Table => {
				let fields = value.fields(options.style.pretty)?;

				let mut table = Table::from_fields(fields, selection.names());
				if selection.names().is_none() {
					table.sort();
				}
				write_output(&options.render(table)).await?;
			},
		}
		Ok(())
	}

	pub async fn print_resources<T: record::Record + deser::Serialize>(
		&self,
		items: &[T],
		options: Options,
		defaults: &[&'static str],
	) -> tg::Result<()> {
		if options.table_format() == Format::Json {
			let names = options.selection.table_names().unwrap_or(defaults);
			let rows = options.selection.project(&items, names)?;
			options.write_json(&rows).await?;
			return Ok(());
		}
		self.print_records(items, options, defaults).await?;
		Ok(())
	}

	pub async fn print_records<T: record::Record + deser::Serialize>(
		&self,
		items: &[T],
		options: Options,
		defaults: &[&str],
	) -> tg::Result<()> {
		self.print_list(&items, options, |items, options| {
			let names = options.selection.table_names().unwrap_or(defaults);
			Table::from_records(
				names,
				items.iter().map(|item| item.fields(options.style.pretty)),
			)
		})
		.await?;
		Ok(())
	}

	/// Keep the client response intact unless the user asks for a tabular projection.
	pub async fn print_rows<T: deser::Serialize + ?Sized, R: deser::Serialize>(
		&self,
		value: &T,
		options: Options,
		rows: &[R],
		render: impl FnOnce(&[R]) -> Table,
	) -> tg::Result<()> {
		if options.table_format() == Format::Json && !options.selection.is_explicit() {
			options.write_json(value).await?;
		} else {
			self.print_table(&rows, options, |rows| Ok(render(rows)))
				.await?;
		}
		Ok(())
	}

	/// Preserve the original JSON response unless the caller requests specific properties.
	pub async fn print_table<T: deser::Serialize + ?Sized>(
		&self,
		value: &T,
		options: Options,
		render: impl FnOnce(&T) -> tg::Result<Table>,
	) -> tg::Result<()> {
		self.print_list(value, options, |value, options| {
			let mut table = render(value)?;
			if let Some(names) = options.selection.table_names() {
				table.select(names)?;
			}
			Ok(table)
		})
		.await?;
		Ok(())
	}

	async fn print_list<T: deser::Serialize + ?Sized>(
		&self,
		value: &T,
		options: Options,
		render: impl FnOnce(&T, &Options) -> tg::Result<Table>,
	) -> tg::Result<()> {
		let selection = &options.selection;
		let output = match options.table_format() {
			Format::Json => {
				let Some(names) = selection.table_names() else {
					return options.write_json(value).await;
				};
				let rows = selection.project(value, names)?;
				options.write_json(&rows).await?;
				return Ok(());
			},
			Format::Table => {
				let mut table = render(value, &options)?;
				if selection.names().is_none() {
					table.sort();
				}
				options.render(table)
			},
		};
		write_output(&output).await?;
		Ok(())
	}

	/// Use fixed column widths so that each row can be written as soon as it arrives.
	pub async fn print_stream<
		T: deser::Serialize,
		S: Stream<Item = tg::Result<T>>,
		const N: usize,
	>(
		&self,
		stream: S,
		options: Options,
		columns: [(&'static str, usize); N],
		render: impl Fn(&T) -> Row,
	) -> tg::Result<()> {
		if options.raw {
			return Self::print_raw_stream(stream).await;
		}
		let mut stdout = tokio::io::BufWriter::new(tokio::io::stdout());
		let mut stream = pin!(stream);
		match options.table_format() {
			Format::Json => {
				let pretty = options.style.pretty();
				let defaults = columns.map(|(name, _)| name);
				let names = options.selection.table_names().unwrap_or(&defaults);
				stdout.write_all(b"[").await.map_err(write_error)?;
				let mut first = true;
				while let Some(value) = stream.try_next().await? {
					let fields = options.selection.properties(&value, names)?;
					let mut text = json(&fields, pretty)?;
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
				let indices = if let Some(names) = options.selection.table_names() {
					names
						.iter()
						.map(|name| {
							columns
								.iter()
								.position(|(column, _)| column.eq_ignore_ascii_case(name))
								.ok_or_else(|| tg::error!(%name, "unknown column"))
						})
						.collect::<tg::Result<Vec<_>>>()?
				} else {
					(0..N).collect()
				};
				let header = Row(indices
					.iter()
					.map(|&i| Cell::header(columns[i].0))
					.collect());

				let widths = indices.iter().map(|&i| columns[i].1).collect();
				let layout = table::Layout::new(widths, color(), width());
				stdout
					.write_all(
						layout
							.start(Some(&header), options.pagination.previous)
							.as_bytes(),
					)
					.await
					.map_err(write_error)?;
				while let Some(value) = stream.try_next().await? {
					let row = render(&value);
					let row = Row(indices.iter().map(|&i| row.0[i].clone()).collect());
					let row = layout.data_row(row, false);
					stdout
						.write_all(row.as_bytes())
						.await
						.map_err(write_error)?;
					stdout.flush().await.map_err(write_error)?;
				}
				stdout
					.write_all(layout.end(options.pagination.next).as_bytes())
					.await
					.map_err(write_error)?;
			},
		}
		stdout.flush().await.map_err(write_error)?;
		Ok(())
	}

	pub fn print_referent<T: std::fmt::Display>(
		referent: &tg::Referent<T>,
		options: &ReferentOptions,
	) -> tg::Result<()> {
		let format = if options.json {
			ReferentFormat::Json
		} else {
			options.format.unwrap_or(ReferentFormat::Tgon)
		};
		let string = Self::format_referent(referent, format == ReferentFormat::Tgon && color());
		match format {
			ReferentFormat::Json => println!("{}", json(&string, options.style.pretty())?),
			ReferentFormat::Tgon => println!("{string}"),
		}
		Ok(())
	}

	pub async fn print_id(
		id: impl std::fmt::Display,
		output: &impl deser::Serialize,
		options: &StringOptions,
	) -> tg::Result<()> {
		if options.raw {
			return Self::print_raw(output).await;
		}
		Self::print_string(id, options)?;
		Ok(())
	}

	pub fn print_verbose_referent<T>(&self, referent: &tg::Referent<T>)
	where
		T: std::fmt::Display,
	{
		if !self.args.verbosity.verbose() {
			return;
		}
		eprintln!("{}", Self::format_resolved_referent(referent));
	}

	pub(crate) fn format_resolved_referent<T: std::fmt::Display>(
		referent: &tg::Referent<T>,
	) -> String {
		let color = std::io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none();
		let referent = Self::format_referent(referent, color);
		format!("{} resolved {referent}", "info".blue().bold())
	}

	#[must_use]
	pub fn format_referent<T>(referent: &tg::Referent<T>, color: bool) -> String
	where
		T: std::fmt::Display,
	{
		let options = tg::value::print::Options {
			color,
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
		options: ValueOptions,
		location: Option<tg::location::Arg>,
	) -> tg::Result<()> {
		match options.format().unwrap_or(ValueFormat::Tgon) {
			ValueFormat::Json => {
				let data = value.to_data();
				println!("{}", json(&data, options.style.pretty())?);
				return Ok(());
			},
			ValueFormat::String => {
				let tg::Value::String(value) = value else {
					return Err(tg::error!("expected a string value"));
				};
				println!("{value}");
				return Ok(());
			},
			ValueFormat::Tgon => (),
		}

		// Load the objects requested for TGON output.
		let depth = options.tgon.depth.unwrap_or(Depth::Finite(0)).limit();
		if depth != Some(0) && !value.objects().is_empty() {
			let client = self.client().await?;
			let load = tg::value::load::Options {
				blobs: options.tgon.blobs,
				depth,
				location,
			};
			value.load_with_instance(&client, load).await?;
		}

		// Print the value.
		let options = tg::value::print::Options {
			blobs: options.tgon.blobs,
			color: color(),
			depth,
			indent: 0,
			indentation: options.style.pretty().then_some(INDENTATION),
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

	pub fn print_info_message(&self, string: &str) {
		if self.args.verbosity.quiet() {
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

async fn write_json<T: deser::Serialize + ?Sized>(value: &T, pretty: bool) -> tg::Result<()> {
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

fn json<T: deser::Serialize + ?Sized>(value: &T, pretty: bool) -> tg::Result<String> {
	let text = plain_json(value, pretty)?;
	let output = if color() { color_json(&text) } else { text };
	Ok(output)
}

fn plain_json<T: deser::Serialize + ?Sized>(value: &T, pretty: bool) -> tg::Result<String> {
	let result = if pretty {
		tangram_util::json::to_string_pretty(value)
	} else {
		deser_json::to_string(value)
	};
	let text = result.map_err(|error| tg::error!(!error, "failed to serialize the value"))?;
	Ok(text)
}

// Color the serialized tokens without changing the escaping, whitespace, or number formatting.
fn color_json(text: &str) -> String {
	let mut output = String::with_capacity(text.len());
	for (token, color) in json_tokens(text) {
		if let Some(color) = color {
			write!(output, "{}", token.with(color)).unwrap();
		} else {
			output.push_str(token);
		}
	}
	output
}

fn json_tokens(mut text: &str) -> impl Iterator<Item = (&str, Option<Color>)> {
	std::iter::from_fn(move || {
		let first = *text.as_bytes().first()?;
		let (length, color) = match first {
			b'"' => {
				let mut bytes = text[1..].bytes();
				while let Some(byte) = bytes.next() {
					match byte {
						b'"' => break,
						b'\\' => {
							bytes.next();
						},
						_ => (),
					}
				}
				let length = text.len() - bytes.len();
				let color = if text[length..].starts_with(':') {
					Color::Blue
				} else {
					Color::DarkGreen
				};
				(length, Some(color))
			},
			b'-' | b'0'..=b'9' | b'f' | b'n' | b't' => {
				let length = text
					.find([',', ']', '}', ' ', '\n', '\r', '\t'])
					.unwrap_or(text.len());
				let color = if first == b'n' {
					Color::DarkGrey
				} else {
					Color::Yellow
				};
				(length, Some(color))
			},
			_ => (text.chars().next()?.len_utf8(), None),
		};
		let (token, rest) = text.split_at(length);
		text = rest;
		Some((token, color))
	})
}

fn write_error(error: std::io::Error) -> tg::Error {
	tg::error!(!error, "failed to write to stdout")
}
