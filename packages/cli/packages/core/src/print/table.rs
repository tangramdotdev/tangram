use {
	super::record::Fields,
	console::{AnsiCodeIterator, measure_text_width},
	crossterm::style::{Color, Stylize as _},
	std::fmt::Display,
	tangram_client::prelude::*,
	unicode_segmentation::UnicodeSegmentation as _,
	unicode_width::UnicodeWidthStr as _,
};

/// A table contains a single record or a list with a header.
#[derive(Default)]
pub struct Table {
	header: Option<Row>,
	row_headers: bool,
	rows: Vec<Row>,
}

pub struct Row(pub(super) Vec<Cell>);

#[derive(Clone, Debug)]
pub struct Cell {
	bold: bool,
	color: Option<Color>,
	json: bool,
	right: bool,
	text: String,
	value: Option<Box<tg::Value>>,
}

pub(super) struct Layout {
	color: bool,
	widths: Vec<usize>,
}

impl Table {
	pub(super) fn sort(&mut self) {
		if let Some(header) = &mut self.header {
			let mut indices = (0..header.0.len()).collect::<Vec<_>>();
			indices[usize::from(self.row_headers)..]
				.sort_by_key(|&i| (header.0[i].text != "ID", &header.0[i].text));
			if indices.iter().copied().eq(0..indices.len()) {
				return;
			}
			for row in std::iter::once(header).chain(&mut self.rows) {
				row.0 = indices.iter().map(|&i| row.0[i].clone()).collect();
			}
		} else {
			self.rows.sort_by_cached_key(|row| {
				let label = row.0[0].contents();
				(label != "ID", label.to_ascii_lowercase())
			});
		}
	}

	pub(super) fn from_fields(mut fields: Fields, names: Option<&[&str]>) -> Self {
		if let Some(names) = names {
			return Self::record(
				names
					.iter()
					.filter_map(|&name| fields.shift_remove(name).map(|cell| (title(name), cell))),
			);
		}
		Self::record(fields.into_iter().map(|(name, cell)| (title(name), cell)))
	}

	pub(super) fn from_records(
		names: &[&str],
		records: impl Iterator<Item = tg::Result<Fields>>,
	) -> tg::Result<Self> {
		let header = Row(names.iter().map(|name| Cell::header(name)).collect());
		let rows = records
			.map(|fields| {
				let mut fields = fields?;
				let cells = names
					.iter()
					.map(|&name| fields.swap_remove(name).unwrap_or_else(Cell::empty))
					.collect();
				Ok(Row(cells))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		Ok(Self {
			header: Some(header),
			row_headers: false,
			rows,
		})
	}

	pub(super) fn select(&mut self, names: &[&str]) -> tg::Result<()> {
		let Some(header) = &mut self.header else {
			return Ok(());
		};
		let mut indices = Vec::with_capacity(names.len() + usize::from(self.row_headers));
		if self.row_headers {
			indices.push(0);
		}
		for &name in names {
			let title = title(name);
			let index = header
				.0
				.iter()
				.position(|cell| cell.text.eq_ignore_ascii_case(&title))
				.ok_or_else(|| tg::error!(%name, "unknown column"))?;
			indices.push(index);
		}
		for row in std::iter::once(header).chain(&mut self.rows) {
			row.0 = indices.iter().map(|&i| row.0[i].clone()).collect();
		}
		Ok(())
	}

	#[must_use]
	pub fn new<const N: usize>(headers: [&str; N]) -> Self {
		let header = Row::new(headers.map(Cell::header));
		Self {
			header: Some(header),
			row_headers: false,
			rows: Vec::new(),
		}
	}

	#[must_use]
	pub(super) fn with_row_headers<const N: usize, K: Display>(
		headers: [&str; N],
		rows: impl IntoIterator<Item = (K, [Cell; N])>,
	) -> Self {
		let header = Row(std::iter::once(Cell::label(""))
			.chain(headers.map(Cell::header))
			.collect());
		let rows = rows
			.into_iter()
			.map(|(label, cells)| Row(std::iter::once(Cell::label(label)).chain(cells).collect()))
			.collect();
		Self {
			header: Some(header),
			row_headers: true,
			rows,
		}
	}

	#[must_use]
	pub fn record<K: Display>(fields: impl IntoIterator<Item = (K, Cell)>) -> Self {
		let rows = fields
			.into_iter()
			.map(|(key, mut value)| {
				let label = Cell::label(key);
				value.right = false;
				Row::new([label, value])
			})
			.collect();
		Self {
			header: None,
			row_headers: false,
			rows,
		}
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

	pub(super) fn render(
		mut self,
		color: bool,
		pretty: bool,
		width: usize,
		pagination: super::Pagination,
	) -> String {
		let mut widths = Vec::new();
		for row in self.header.iter_mut().chain(&mut self.rows) {
			widths.resize(row.0.len(), 1);
			for (width, cell) in widths.iter_mut().zip(&mut row.0) {
				if let Some(value) = cell.value.take() {
					let options = tg::value::print::Options {
						color,
						depth: Some(1),
						indentation: pretty.then_some(super::INDENTATION),
						..Default::default()
					};
					cell.text = value.print(options);
				}
				for line in cell.text.lines() {
					*width = (*width).max(measure_text_width(line));
				}
			}
		}
		if widths.is_empty() {
			return String::new();
		}

		// Keep the headers readable when the requested columns exceed the terminal width.
		let minimum = widths
			.iter()
			.map(|width| (*width).min(8))
			.collect::<Vec<_>>();
		let mut layout = Layout::new(widths, color, width);
		if let Some(header) = &self.header {
			for ((width, cell), minimum) in layout.widths.iter_mut().zip(&header.0).zip(minimum) {
				*width = (*width).max(measure_text_width(&cell.text)).max(minimum);
			}
		}
		if layout.widths.len() == 1 && (pagination.previous || pagination.next) {
			layout.widths[0] = layout.widths[0].max(3);
		}
		let mut output = layout.start(self.header.as_ref(), pagination.previous);
		for row in self.rows {
			output.push_str(&layout.data_row(row, self.header.is_none()));
		}
		output.push_str(&layout.end(pagination.next));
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
		let text = value
			.to_string()
			.replace(|c: char| c.is_control() && c != '\n', " ");
		Self {
			bold: false,
			color: None,
			json: false,
			right: false,
			text,
			value: None,
		}
	}

	#[must_use]
	pub fn tgon(value: tg::Value) -> Self {
		let mut cell = Self::text("");
		cell.value = Some(Box::new(value));
		cell
	}

	#[must_use]
	pub fn value(&self) -> Option<&tg::Value> {
		self.value.as_deref()
	}

	pub(super) fn header(name: &str) -> Self {
		Self::label(title(name).to_uppercase())
	}

	fn label(name: impl Display) -> Self {
		let mut cell = Self::text(name);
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

	pub fn structured(value: &impl deser::Serialize, pretty: bool) -> tg::Result<Self> {
		let text = super::plain_json(value, pretty)?;
		let mut cell = Self::text(text);
		cell.json = true;
		Ok(cell)
	}

	#[must_use]
	pub fn json_lines(
		&self,
	) -> Option<impl Iterator<Item = impl Iterator<Item = (&str, Option<Color>)>>> {
		self.json.then(|| self.text.lines().map(super::json_tokens))
	}

	// Wrap record values without splitting graphemes or ANSI escape sequences.
	fn wrap(&mut self, width: usize) {
		if width < 2
			|| self
				.text
				.lines()
				.all(|line| measure_text_width(line) <= width)
		{
			return;
		}
		let mut text = String::new();
		let mut used = 0;
		let mut style = String::new();
		for (part, escape) in AnsiCodeIterator::new(&self.text) {
			if escape {
				if matches!(part, "\x1b[0m" | "\x1b[39m") {
					style.clear();
				} else if part.ends_with('m') {
					style.push_str(part);
				}
				text.push_str(part);
				continue;
			}
			for grapheme in part.graphemes(true) {
				if grapheme == "\n" || used + grapheme.width() > width {
					if !style.is_empty() {
						text.push_str("\x1b[0m");
					}
					text.push('\n');
					text.push_str(&style);
					used = 0;
					if grapheme == "\n" {
						continue;
					}
				}
				text.push_str(grapheme);
				used += grapheme.width();
			}
		}
		self.text = text;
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

	pub(super) fn start(&self, header: Option<&Row>, previous: bool) -> String {
		let mut output = self.border("╭", "┬", "╮");
		if let Some(header) = header {
			output.push_str(&self.row(header));
			if previous {
				output.push_str(&self.continuation());
				output.push_str(&self.border("├", "┬", "┤"));
			} else {
				output.push_str(&self.border("├", "┼", "┤"));
			}
		}
		output
	}

	pub(super) fn end(&self, next: bool) -> String {
		if next {
			let mut output = self.continuation();
			output.push_str(&self.border("╰", "─", "╯"));
			output
		} else {
			self.border("╰", "┴", "╯")
		}
	}

	fn continuation(&self) -> String {
		let width = self.widths.iter().sum::<usize>() + 3 * (self.widths.len() - 1);
		let mut output = self.border("├", "┴", "┤");
		output.push_str(&self.dim(&format!("│ {:width$} │\n", "...")));
		output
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

	pub(super) fn data_row(&self, mut row: Row, wrap: bool) -> String {
		if self.color {
			for cell in &mut row.0 {
				if cell.json {
					cell.text = super::color_json(&cell.text);
				}
			}
		}
		if wrap {
			row.0[1].wrap(self.widths[1]);
		}
		self.row(&row)
	}

	fn row(&self, row: &Row) -> String {
		let separator = self.dim("│");
		let mut output = String::new();
		let mut columns = row
			.0
			.iter()
			.take(self.widths.len())
			.map(|cell| cell.text.split('\n').peekable())
			.collect::<Vec<_>>();
		while columns.iter_mut().any(|column| column.peek().is_some()) {
			output.push_str(&separator);
			for ((column, cell), &width) in columns.iter_mut().zip(&row.0).zip(&self.widths) {
				let line = column.next().unwrap_or_default();
				let mut text = console::truncate_str(line, width, "…").into_owned();
				let padding = " ".repeat(width.saturating_sub(measure_text_width(&text)));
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
		}
		output
	}
}

fn humanize(name: &str) -> String {
	let mut words = name
		.split('_')
		.map(|word| match word {
			"cpu" | "id" | "pid" | "ttl" | "tty" | "url" => word.to_ascii_uppercase(),
			_ => word.to_owned(),
		})
		.collect::<Vec<_>>()
		.join(" ");
	if let Some(first) = words.get_mut(..1) {
		first.make_ascii_uppercase();
	}
	words
}

fn title(name: &str) -> String {
	match name {
		"new" => "To",
		"object_count" => "Object-hours",
		"object_size" => "Byte-hours",
		"old" => "From",
		"pattern" => "Required by",
		"process_count" => "Process-hours",
		"sandbox_count" => "Sandboxes",
		"sandbox_cpu_consumption" => "CPU consumption",
		"sandbox_cpu_reservation" => "CPU reservation",
		"sandbox_memory_consumption" => "Memory consumption",
		"sandbox_memory_reservation" => "Memory reservation",
		"sandbox_storage_consumption" => "Storage consumption",
		"sandbox_storage_reservation" => "Storage reservation",
		"time_to_live" => "TTL",
		_ => return humanize(name),
	}
	.to_owned()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn structured_cell_colors_survive_wrapping() {
		let cell = Cell::structured(&[12345, 67890], false).unwrap();
		assert_eq!(cell.contents(), "[12345,67890]");
		let render = |color| {
			Table::record([("Data", cell.clone())]).render(
				color,
				false,
				19,
				crate::print::Pagination::default(),
			)
		};
		let colored = render(true);
		assert!(colored.contains(&"12345".with(Color::Yellow).to_string()));
		assert_eq!(console::strip_ansi_codes(&colored), render(false));
	}
}
