use {
	crossterm::style::{Color, Stylize as _},
	std::fmt::Display,
	tangram_client::prelude::*,
	unicode_segmentation::UnicodeSegmentation as _,
	unicode_width::UnicodeWidthStr as _,
};

/// A command chooses the fields, column order, and meaning of each cell.
#[derive(Default)]
pub struct Table {
	header: Option<Row>,
	rows: Vec<Row>,
}

pub struct Row(Vec<Cell>);

#[derive(Clone)]
pub struct Cell {
	bold: bool,
	color: Option<Color>,
	right: bool,
	text: String,
}

pub(super) struct Layout {
	color: bool,
	widths: Vec<usize>,
}

impl Table {
	#[must_use]
	pub fn new<const N: usize>(headers: [&str; N]) -> Self {
		let header = Row::new(headers.map(Cell::header));
		Self {
			header: Some(header),
			rows: Vec::new(),
		}
	}

	#[must_use]
	pub fn record<K: Display>(fields: impl IntoIterator<Item = (K, Cell)>) -> Self {
		let rows = fields
			.into_iter()
			.map(|(key, mut value)| {
				let mut label = Cell::muted(key);
				label.bold = true;
				value.right = false;
				Row::new([label, value])
			})
			.collect();
		Self { header: None, rows }
	}

	pub fn rows(&self) -> impl Iterator<Item = &[Cell]> {
		self.header
			.iter()
			.chain(&self.rows)
			.map(|row| row.0.as_slice())
	}

	pub fn push(&mut self, row: Row) {
		self.rows.push(row);
	}

	/// Show every field of a verbose response or a value with a dynamic schema.
	pub fn fields<T: serde::Serialize + ?Sized>(value: &T) -> tg::Result<Self> {
		let value = serde_json::to_value(value)
			.map_err(|error| tg::error!(!error, "failed to serialize the fields"))?;
		let mut fields = Vec::new();
		collect_fields(&mut fields, "", "", &value);
		Ok(Self::record(fields))
	}

	pub(super) fn render(&self, color: bool, width: usize) -> String {
		let mut widths = Vec::new();
		for row in self.header.iter().chain(&self.rows) {
			widths.resize(row.0.len(), 1);
			for (width, cell) in widths.iter_mut().zip(&row.0) {
				*width = (*width).max(cell.text.width());
			}
		}
		if widths.is_empty() {
			return String::new();
		}
		let layout = Layout::new(widths, color, width);
		let mut output = layout.start(self.header.as_ref());
		for row in &self.rows {
			if self.header.is_none() {
				layout.record_row(row, &mut output);
			} else {
				output.push_str(&layout.row(row));
			}
		}
		output.push_str(&layout.end());
		output
	}
}

impl Row {
	#[must_use]
	pub fn new<const N: usize>(cells: [Cell; N]) -> Self {
		Self(cells.into())
	}
}

impl Cell {
	#[must_use]
	pub fn contents(&self) -> &str {
		&self.text
	}

	#[must_use]
	pub fn foreground(&self) -> Option<Color> {
		self.color
	}

	#[must_use]
	pub fn is_right(&self) -> bool {
		self.right
	}

	#[must_use]
	pub fn bold(&self) -> bool {
		self.bold
	}

	#[must_use]
	pub fn text(value: impl Display) -> Self {
		let text = value.to_string().replace(char::is_control, " ");
		Self {
			bold: false,
			color: None,
			right: false,
			text,
		}
	}

	pub(super) fn header(name: &str) -> Self {
		let mut cell = Self::text(name.to_uppercase());
		cell.bold = true;
		cell
	}

	#[must_use]
	pub fn id(value: impl Display) -> Self {
		Self::text(value).color(Color::DarkCyan)
	}

	#[must_use]
	pub fn boolean(value: bool) -> Self {
		Self::info(value)
	}

	#[must_use]
	pub fn number(value: impl Display) -> Self {
		let mut cell = Self::text(value);
		cell.right = true;
		cell
	}

	#[must_use]
	pub fn timestamp(seconds: i64) -> Self {
		jiff::Timestamp::from_second(seconds).map_or_else(
			|_| Self::muted(seconds),
			|time| Self::muted(time.strftime("%F %T UTC")),
		)
	}

	#[must_use]
	pub fn age(seconds: i64) -> Self {
		let age = jiff::Timestamp::now().as_second().saturating_sub(seconds);
		if age < 0 {
			return Self::timestamp(seconds);
		}
		let (amount, unit) = match age {
			0..60 => (age, "sec"),
			60..3600 => (age / 60, "min"),
			3600..86400 => (age / 3600, "hr"),
			_ => (age / 86400, "d"),
		};
		Self::muted(format!("{amount} {unit} ago"))
	}

	#[must_use]
	pub fn duration(duration: std::time::Duration) -> Self {
		Self::muted(format!("{duration:?}"))
	}

	#[must_use]
	pub fn success(value: impl Display) -> Self {
		Self::text(value).color(Color::DarkGreen)
	}

	#[must_use]
	pub fn warning(value: impl Display) -> Self {
		Self::text(value).color(Color::DarkYellow)
	}

	#[must_use]
	pub fn error(value: impl Display) -> Self {
		Self::text(value).color(Color::DarkRed)
	}

	#[must_use]
	pub fn info(value: impl Display) -> Self {
		Self::text(value).color(Color::DarkBlue)
	}

	#[must_use]
	pub fn muted(value: impl Display) -> Self {
		Self::text(value).color(Color::DarkGrey)
	}

	#[must_use]
	pub fn empty() -> Self {
		Self::muted("–")
	}

	#[must_use]
	pub fn right(mut self) -> Self {
		self.right = true;
		self
	}

	fn color(mut self, color: Color) -> Self {
		self.color = Some(color);
		self
	}

	fn json(key: &str, value: &serde_json::Value) -> Self {
		match value {
			serde_json::Value::Bool(value) => Self::boolean(*value),
			serde_json::Value::Null => Self::empty(),
			serde_json::Value::Number(value) if key.ends_with("_at") && value.is_i64() => {
				Self::timestamp(value.as_i64().unwrap())
			},
			serde_json::Value::Number(value) => Self::number(value),
			serde_json::Value::String(value) if key == "id" || key.ends_with("_id") => {
				Self::id(value)
			},
			serde_json::Value::String(value) => Self::text(value),
			_ => Self::text(value),
		}
	}
}

impl Layout {
	pub(super) fn new(mut widths: Vec<usize>, color: bool, width: usize) -> Self {
		let available = width.saturating_sub(3 * widths.len() + 1);

		// Bound the work by the terminal width even when a value is very large.
		for column in &mut widths {
			*column = (*column).clamp(1, available.max(1));
		}
		let mut excess = widths.iter().sum::<usize>().saturating_sub(available);
		while excess > 0 {
			let Some(largest) = widths.iter_mut().max() else {
				break;
			};
			if *largest <= 1 {
				break;
			}
			*largest -= 1;
			excess -= 1;
		}
		Self { color, widths }
	}

	pub(super) fn start(&self, header: Option<&Row>) -> String {
		let mut output = self.border("╭", "┬", "╮");
		if let Some(header) = header {
			output.push_str(&self.row(header));
			output.push_str(&self.border("├", "┼", "┤"));
		}
		output
	}

	pub(super) fn end(&self) -> String {
		self.border("╰", "┴", "╯")
	}

	fn border(&self, left: &str, middle: &str, right: &str) -> String {
		let line = self
			.widths
			.iter()
			.map(|width| "─".repeat(width + 2))
			.collect::<Vec<_>>()
			.join(middle);
		self.dim(&format!("{left}{line}{right}\n"))
	}

	fn dim(&self, text: &str) -> String {
		if self.color {
			text.dark_grey().to_string()
		} else {
			text.to_owned()
		}
	}

	// Wrap long field values so a record always shows its complete contents.
	fn record_row(&self, row: &Row, output: &mut String) {
		let width = self.widths[1];
		let value = &row.0[1];
		if value.text.width() <= width || width < 2 {
			output.push_str(&self.row(row));
			return;
		}
		let mut label = row.0[0].clone();
		let mut chunk = Cell {
			bold: value.bold,
			color: value.color,
			right: false,
			text: String::new(),
		};
		let mut used = 0;
		for part in value.text.graphemes(true) {
			if used + part.width() > width {
				output.push_str(&self.row(&Row::new([label, chunk.clone()])));
				label = Cell::text("");
				chunk.text.clear();
				used = 0;
			}
			chunk.text.push_str(part);
			used += part.width();
		}
		output.push_str(&self.row(&Row::new([label, chunk])));
	}

	pub(super) fn row(&self, row: &Row) -> String {
		let separator = self.dim("│");
		let mut output = separator.clone();
		for (cell, &width) in row.0.iter().zip(&self.widths) {
			let mut text = cell.text.clone();
			if text.width() > width {
				let mut used = 0;
				text = text
					.graphemes(true)
					.take_while(|part| {
						used += part.width();
						used < width
					})
					.collect();
				text.push('…');
			}
			let padding = " ".repeat(width.saturating_sub(text.width()));
			if self.color {
				if let Some(color) = cell.color {
					text = text.with(color).to_string();
				}
				if cell.bold {
					text = text.bold().to_string();
				}
			}
			output.push(' ');
			if cell.right {
				output.push_str(&padding);
			}
			output.push_str(&text);
			if !cell.right {
				output.push_str(&padding);
			}
			output.push(' ');
			output.push_str(&separator);
		}
		output.push('\n');
		output
	}
}

fn label(key: &str) -> String {
	if key == "id" {
		return "ID".into();
	}
	let mut label = key.replace('_', " ");
	if let Some(first) = label.get_mut(..1) {
		first.make_ascii_uppercase();
	}
	label
}

fn collect_fields(
	fields: &mut Vec<(String, Cell)>,
	path: &str,
	key: &str,
	value: &serde_json::Value,
) {
	match value {
		serde_json::Value::Array(items) if !items.is_empty() => {
			for (index, item) in items.iter().enumerate() {
				let path = format!("{path}[{index}]");
				collect_fields(fields, &path, key, item);
			}
		},
		serde_json::Value::Object(object) if !object.is_empty() => {
			for (name, item) in object {
				let path = if path.is_empty() {
					label(name)
				} else {
					format!("{path} / {}", label(name))
				};
				collect_fields(fields, &path, name, item);
			}
		},
		_ => {
			let path = if path.is_empty() { "Value" } else { path };
			fields.push((path.to_owned(), Cell::json(key, value)));
		},
	}
}
