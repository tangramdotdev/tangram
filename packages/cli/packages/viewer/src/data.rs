use {
	super::{Item, search::Search},
	num::ToPrimitive as _,
	ratatui::{self as tui, prelude::*},
	tangram_cli_core::print::{Cell as Field, Table, metadata, record::Record as _},
	tangram_client::prelude::*,
	unicode_segmentation::UnicodeSegmentation as _,
	unicode_width::UnicodeWidthStr as _,
};

mod tgon;

#[derive(Default)]
pub struct Contents {
	metadata: Option<Table>,
	raw: String,
	table: Option<Table>,
	value: Option<tg::Value>,
}

pub struct Data {
	contents: Contents,
	hits: Vec<(usize, usize)>,
	lines: Vec<Line<'static>>,
	num_columns: usize,
	num_lines: usize,
	raw: bool,
	rect: Option<Rect>,
	scroll: (usize, usize),
	pub(super) search: Option<Search>,
	table_format: tgon::Format,
	value_format: tgon::Format,
}

impl Contents {
	pub async fn load(client: &tg::Client, item: Item, limit: u64) -> tg::Result<Self> {
		let contents = match item {
			Item::Group(group) => Contents::new(
				serde_json::to_string_pretty(&group.data).unwrap(),
				group.data.table()?,
			),
			Item::Organization(org) => Contents::new(
				serde_json::to_string_pretty(&org.data).unwrap(),
				org.data.table()?,
			),
			Item::Process(process) => {
				let options = tg::process::get::Options {
					availability: false,
					location: None,
					metadata: true,
				};
				let output = process
					.try_get_with_instance(client, options)
					.await?
					.ok_or_else(|| tg::error!("failed to find the process"))?;
				Contents::new(
					serde_json::to_string_pretty(&output.data).unwrap(),
					output.data.table()?,
				)
				.with_metadata(output.metadata.as_ref().map(metadata::process))
			},
			Item::Sandbox(sandbox) => {
				let output = sandbox.load_with_instance(client).await?;
				Contents::new(
					serde_json::to_string_pretty(output.as_ref()).unwrap(),
					output.data.table()?,
				)
			},
			Item::Tag(tag) => {
				let arg = tg::tag::get::Arg {
					cached: false,
					location: tag.location.clone().map(Into::into),
					time_to_live: tg::remote::cache::TimeToLive::default(),
				};
				let output = client
					.try_get_tag(&tg::tag::Selector::Id(tag.id), arg)
					.await?
					.ok_or_else(|| tg::error!("failed to find the tag"))?;
				Contents::new(
					serde_json::to_string_pretty(&output.data).unwrap(),
					output.data.table()?,
				)
			},
			Item::User(user) => Contents::new(
				serde_json::to_string_pretty(&user.data).unwrap(),
				user.data.table()?,
			),
			Item::Value(tg::Value::Object(object)) => {
				let metadata = object
					.try_get_metadata_with_instance(
						client,
						tg::object::metadata::Options::default(),
					)
					.await
					.ok()
					.flatten();
				let table = metadata.as_ref().map(metadata::object);
				if let tg::Object::Blob(blob) = &object {
					let text = super::util::format_blob(client, blob, limit)
						.await
						.unwrap_or_else(|error| error.to_string());
					Self::text(text).with_metadata(table)
				} else {
					object.load_with_instance(client).await?;
					Self::value(tg::Value::Object(object)).with_metadata(table)
				}
			},
			Item::Value(value) => Self::value(value),
		};
		Ok(contents)
	}

	fn has_tgon(&self) -> bool {
		self.value.is_some()
			|| self
				.table
				.as_ref()
				.is_some_and(|table| table.rows().flatten().any(|cell| cell.value().is_some()))
	}

	fn with_metadata(mut self, metadata: Option<Table>) -> Self {
		self.metadata = metadata;
		self
	}

	fn value(value: tg::Value) -> Self {
		let options = tg::value::print::Options {
			depth: Some(1),
			indentation: Some("  "),
			..Default::default()
		};
		Self {
			raw: value.print(options),
			value: Some(value),
			..Self::default()
		}
	}

	pub fn new(raw: String, table: Table) -> Self {
		Self {
			raw,
			table: Some(table),
			..Self::default()
		}
	}

	pub fn text(raw: String) -> Self {
		let raw = if raw.contains('\t') {
			raw.replace('\t', "    ")
		} else {
			raw
		};
		Self {
			raw,
			..Self::default()
		}
	}
}

impl Data {
	fn calculate_size(contents: &str) -> (usize, usize) {
		let mut num_lines = 0;
		let mut num_columns = 0;
		for line in contents.split('\n') {
			num_lines += 1;
			let line = line.trim_suffix('\r');
			let mut c = 0;
			for grapheme in line.graphemes(false) {
				c += grapheme.width();
			}
			num_columns = num_columns.max(c);
		}
		(num_lines, num_columns)
	}

	pub fn down(&mut self) {
		let max = self
			.num_lines
			.saturating_sub(self.rect.map_or(0, |r| r.height.to_usize().unwrap()));
		self.scroll.0 = (self.scroll.0 + 1).min(max);
	}

	pub fn left(&mut self) {
		self.scroll.1 = self.scroll.1.saturating_sub(1);
	}

	pub fn new() -> Self {
		Self {
			contents: Contents::default(),
			hits: Vec::new(),
			lines: Vec::new(),
			num_columns: 0,
			num_lines: 1,
			raw: false,
			rect: None,
			scroll: (0, 0),
			search: None,
			table_format: tgon::Format::Compact,
			value_format: tgon::Format::Pretty,
		}
	}

	pub fn render(&mut self, rect: Rect, buffer: &mut Buffer) {
		if self
			.rect
			.replace(rect)
			.is_none_or(|old| old.width != rect.width)
		{
			self.layout();
		}
		self.scroll.0 = self
			.scroll
			.0
			.min(self.num_lines.saturating_sub(usize::from(rect.height)));
		self.scroll.1 = self
			.scroll
			.1
			.min(self.num_columns.saturating_sub(usize::from(rect.width)));
		let column = self.scroll.1.to_u16().unwrap_or(u16::MAX);
		if self.formatted() {
			for (y, line) in rect.rows().zip(self.lines.iter().skip(self.scroll.0)) {
				tui::widgets::Paragraph::new(line.clone())
					.scroll((0, column))
					.render(y, buffer);
			}
		} else {
			let row = self.scroll.0.to_u16().unwrap_or(u16::MAX);
			tui::widgets::Paragraph::new(self.contents.raw.as_str())
				.scroll((row, column))
				.render(rect, buffer);
		}
		if let Some(search) = &self.search {
			let current = self.hits.get(search.current).and_then(|(row, _)| {
				let index = u16::try_from(row.checked_sub(self.scroll.0)?).ok()?;
				rect.y.checked_add(index)
			});
			search.highlight(rect, buffer, current);
		}
	}

	pub fn title(&self) -> String {
		if self.raw {
			"Raw".into()
		} else if !self.contents.has_tgon() {
			"Data".into()
		} else {
			format!("Data ({})", self.format().name())
		}
	}

	pub fn start_search(&mut self, search: Option<Search>) {
		self.search = search;
		self.scroll.1 = 0;
		self.layout();
		self.show_match();
	}

	pub fn find(&mut self, backwards: bool) {
		if let Some(search) = &mut self.search {
			search.step(backwards);
			self.show_match();
		}
	}

	fn show_match(&mut self) {
		let Some(search) = &self.search else { return };
		if let Some(&(row, column)) = self.hits.get(search.current) {
			let height = self.rect.map_or(1, |rect| usize::from(rect.height));
			let width = self.rect.map_or(1, |rect| usize::from(rect.width));
			self.scroll.0 = row.saturating_sub(height / 2);
			self.scroll.1 = column.saturating_sub(width / 3);
		}
	}

	pub fn right(&mut self) {
		let max = self
			.num_columns
			.saturating_sub(self.rect.map_or(0, |r| r.width.to_usize().unwrap()));
		self.scroll.1 = (self.scroll.1 + 1).min(max);
	}

	pub fn raw(&self) -> bool {
		self.raw
	}

	pub fn toggle(&mut self) {
		self.raw = !self.raw;
		self.scroll = (0, 0);
		self.layout();
	}

	pub fn set_contents(&mut self, contents: Contents) {
		self.search = None;
		self.scroll = (0, 0);
		self.update_contents(contents);
	}

	pub fn update_contents(&mut self, contents: Contents) {
		// Keep the first visible row in place when new fields appear above it.
		let row = self.scroll.0;
		let anchor = self
			.lines
			.get(..=row)
			.filter(|_| row > 0)
			.and_then(|lines| {
				lines.iter().rev().enumerate().find_map(|(offset, line)| {
					let label = line.spans.first()?;
					(!label.content.trim().is_empty()).then(|| (offset, label.clone()))
				})
			});
		self.contents = contents;
		self.layout();
		if let Some((offset, anchor)) = anchor
			&& let Some(index) = self
				.lines
				.iter()
				.position(|line| line.spans.first() == Some(&anchor))
		{
			self.scroll.0 = index + offset;
		}
	}

	fn layout(&mut self) {
		self.lines.clear();
		if self.formatted() {
			let width = self.rect.map_or(80, |rect| usize::from(rect.width));
			self.lines = self.formatted_lines(width, self.search.is_none());
			self.num_lines = self.lines.len();
			self.num_columns = self.lines.iter().map(Line::width).max().unwrap_or_default();
		} else {
			(self.num_lines, self.num_columns) = Self::calculate_size(&self.contents.raw);
		}
		self.hits.clear();
		let formatted = self.formatted();
		if let Some(search) = &mut self.search {
			let mut scan = |index, text: &str| {
				if let Some(hit) = search.pattern.find(text.as_bytes()) {
					self.hits.push((index, text[..hit.start()].width()));
				}
			};
			if formatted {
				for (index, line) in self.lines.iter().enumerate() {
					scan(index, &line.to_string());
				}
			} else {
				for (index, line) in self.contents.raw.lines().enumerate() {
					scan(index, line);
				}
			}
			search.total = self.hits.len();
			search.current = search.current.min(search.total.saturating_sub(1));
		}
	}

	fn formatted(&self) -> bool {
		!self.raw
			&& (self.contents.table.is_some()
				|| self.contents.metadata.is_some()
				|| self.contents.value.is_some())
	}

	fn formatted_lines(&self, width: usize, wrap: bool) -> Vec<Line<'static>> {
		let mut lines = if let Some(table) = &self.contents.table {
			record_lines(table, self.table_format, width, wrap)
		} else if let Some(value) = &self.contents.value {
			tgon::render(value, self.value_format, wrap.then_some(width)).lines
		} else {
			self.contents
				.raw
				.lines()
				.map(|line| Line::raw(line.to_owned()))
				.collect()
		};
		if let Some(metadata) = &self.contents.metadata {
			lines.push(Line::default());
			lines.push(Line::from("Metadata".bold().dim()));
			lines.extend(metadata_lines(metadata));
		}

		lines
	}

	fn clipboard_text(&self) -> &str {
		&self.contents.raw
	}

	fn format(&self) -> tgon::Format {
		if self.contents.table.is_some() {
			self.table_format
		} else {
			self.value_format
		}
	}

	pub fn format_hint(&self) -> Option<&'static str> {
		(!self.raw && self.contents.has_tgon()).then(|| self.format().next().name())
	}

	pub fn handle(&mut self, code: crossterm::event::KeyCode) {
		use crossterm::event::KeyCode as Key;
		let height = self.rect.map_or(1, |rect| usize::from(rect.height));
		match code {
			Key::Char('j') | Key::Down => self.down(),
			Key::Char('k') | Key::Up => self.up(),
			Key::Char('h') | Key::Left => self.left(),
			Key::Char('l') | Key::Right => self.right(),
			Key::Char('p') if self.format_hint().is_some() => {
				if self.contents.table.is_some() {
					self.table_format = self.table_format.next();
				} else {
					self.value_format = self.value_format.next();
				}
				self.scroll = (0, 0);
				self.layout();
			},
			Key::Char('y') => super::yank(self.clipboard_text()),
			Key::PageDown => self.scroll.0 = self.scroll.0.saturating_add(height),
			Key::PageUp => self.scroll.0 = self.scroll.0.saturating_sub(height),
			Key::Char('g') | Key::Home => self.scroll.0 = 0,
			Key::Char('G') | Key::End => self.scroll.0 = self.num_lines.saturating_sub(height),
			_ => (),
		}
	}

	pub fn up(&mut self) {
		self.scroll.0 = self.scroll.0.saturating_sub(1);
	}
}

fn metadata_lines(table: &Table) -> Vec<Line<'static>> {
	let mut widths = Vec::new();
	for row in table.rows() {
		widths.resize(row.len(), 0);
		for (width, field) in widths.iter_mut().zip(row) {
			*width = (*width).max(field.contents().width());
		}
	}
	table
		.rows()
		.enumerate()
		.map(|(row_index, row)| {
			let mut line = Line::default();
			for (index, field) in row.iter().enumerate() {
				let width = widths[index];
				let padding = " ".repeat(width - field.contents().width());
				if index > 0 {
					line.push_span(" ");
				}
				if field.is_right() {
					line.push_span(padding.clone());
				}
				let mut style = style(field);
				if row_index == 0 || (field.foreground().is_none() && !field.is_right()) {
					style = style.dim();
				}
				line.push_span(Span::styled(field.contents().to_owned(), style));
				if !field.is_right() && index + 1 < row.len() {
					line.push_span(padding);
				}
			}
			line
		})
		.collect()
}

pub(super) fn compact_value(value: &tg::Value) -> String {
	let options = tg::value::print::Options {
		depth: Some(0),
		..Default::default()
	};
	value.print(options)
}

fn record_lines(
	table: &Table,
	format: tgon::Format,
	width: usize,
	wrap: bool,
) -> Vec<Line<'static>> {
	let labels = table
		.rows()
		.filter_map(|row| row.first())
		.map(|cell| cell.contents().width())
		.max()
		.unwrap_or_default();
	let labels = if wrap {
		labels.min((width / 3).max(1))
	} else {
		labels
	};
	let available = width.saturating_sub(labels + 2).max(2);
	let mut lines = Vec::new();
	for row in table.rows() {
		let [label, value] = row else { continue };
		let label_text = if label.contents().width() > labels {
			format!(
				"{}…",
				tangram_cli_core::progress::clip(label.contents(), labels - 1)
			)
		} else {
			label.contents().to_owned()
		};
		let mut line = Line::from(vec![
			Span::styled(label_text.clone(), style(label).bold()),
			Span::raw(" ".repeat(labels + 2 - label_text.width())),
		]);
		let continuation = || Line::raw(" ".repeat(labels + 2));
		let text = if let Some(value) = value.value() {
			tgon::render(value, format, wrap.then_some(available))
		} else {
			Text::styled(value.contents().to_owned(), style(value))
		};
		for (index, row) in text.lines.into_iter().enumerate() {
			if index > 0 {
				lines.push(line);
				line = continuation();
			}
			let mut used = 0;
			for span in row.spans {
				if !wrap || used + span.width() <= available {
					used += span.width();
					line.push_span(span);
					continue;
				}
				let mut start = 0;
				for (offset, part) in span.content.grapheme_indices(true) {
					if used + part.width() > available {
						if start < offset {
							line.push_span(Span::styled(
								span.content[start..offset].to_owned(),
								span.style,
							));
						}
						lines.push(line);
						line = continuation();
						start = offset;
						used = 0;
					}
					used += part.width();
				}
				line.push_span(Span::styled(span.content[start..].to_owned(), span.style));
			}
		}
		lines.push(line);
	}
	lines
}

fn style(cell: &Field) -> Style {
	use crossterm::style::Color as Ansi;
	let style = match cell.foreground() {
		Some(Ansi::DarkBlue) => Style::default().blue(),
		Some(Ansi::DarkCyan) => Style::default().cyan(),
		Some(Ansi::DarkGreen) => Style::default().green(),
		Some(Ansi::DarkGrey) => Style::default().dim(),
		Some(Ansi::DarkRed) => Style::default().red(),
		Some(Ansi::DarkYellow) => Style::default().yellow(),
		_ => Style::default(),
	};
	if cell.bold() { style.bold() } else { style }
}

#[cfg(test)]
mod tests {
	use {
		super::{Contents, Data, Field, Table, metadata},
		ratatui::prelude::*,
		tangram_client::prelude::*,
	};

	#[test]
	fn searching_and_toggling_tgon_preserve_the_full_value() {
		let value = tg::Value::Array(vec![
			tg::Value::String("hello".into()),
			tg::Value::Bool(true),
		]);
		let contents = Contents::value(value.clone());
		let raw = contents.raw.clone();
		let mut data = Data::new();
		data.set_contents(contents);
		let key = crossterm::event::KeyCode::Char('p');
		assert_eq!(data.format_hint(), Some("compact"));
		data.handle(key);
		assert_eq!(data.clipboard_text(), raw);
		let table = Table::record([("Output", Field::tgon(value.clone()))]);
		data.set_contents(Contents::new(raw.clone(), table));
		let area = Rect::new(0, 0, 10, 6);
		data.render(area, &mut Buffer::empty(area));
		assert_eq!(data.clipboard_text(), raw);
		data.start_search(super::Search::new("true".into()));
		assert_eq!(data.hits.len(), 1);
		data.start_search(None);

		assert_eq!(data.format_hint(), Some("pretty"));
		data.handle(key);
		assert_eq!(data.format_hint(), Some("compact"));
		assert_eq!(data.clipboard_text(), raw);
		data.set_contents(Contents::value(value));
		assert_eq!(data.format_hint(), Some("pretty"));
		assert_eq!(data.clipboard_text(), raw);
	}

	#[test]
	fn copies_raw_text_in_both_views() {
		let value = "a".repeat(120);
		let table = Table::record([("ID", Field::id(&value))]);
		let mut data = Data::new();
		data.set_contents(Contents::new("raw\n".into(), table));
		data.down();
		assert_eq!(data.clipboard_text(), "raw\n");
		data.toggle();
		assert_eq!(data.clipboard_text(), "raw\n");
	}

	#[test]
	fn search_highlights_matches_and_wraps_in_both_directions() {
		let mut data = Data::new();
		data.set_contents(Contents::text("界 Test.\nother\nTEST.\ntest?".into()));
		let area = Rect::new(0, 0, 12, 1);
		data.render(area, &mut Buffer::empty(area));
		data.start_search(super::Search::new("test.".into()));
		assert_eq!(data.search.as_ref().unwrap().status(), "1/2 /test.");
		let mut buffer = Buffer::empty(area);
		data.render(area, &mut buffer);
		assert_eq!(buffer[(3, 0)].bg, Color::Yellow);
		data.find(true);
		assert_eq!(data.scroll.0, 2);
		data.find(false);
		assert_eq!(data.scroll.0, 0);
		data.start_search(None);
		assert!(data.search.is_none());
	}

	#[test]
	fn process_updates_preserve_the_visible_row_and_raw_scroll() {
		let mut data = Data::new();
		let initial = Table::record([
			("Status", Field::info("started")),
			("ID", Field::id("test")),
			("Host", Field::text("local")),
		]);
		data.set_contents(Contents::new("started".into(), initial));
		let area = Rect::new(0, 0, 40, 2);
		data.render(area, &mut Buffer::empty(area));
		data.down();
		let finished = Table::record([
			("Status", Field::success("finished")),
			("Duration", Field::muted("1s")),
			("ID", Field::id("test")),
			("Host", Field::text("local")),
		]);
		data.update_contents(Contents::new("finished".into(), finished));
		data.render(area, &mut Buffer::empty(area));
		assert!(data.lines[data.scroll.0].to_string().starts_with("ID"));
		assert!(data.lines[0].to_string().contains("finished"));

		data.toggle();
		data.set_contents(Contents::text("a\nb\nc".into()));
		data.down();
		data.update_contents(Contents::text("a\nb\nc\nd".into()));
		assert_eq!(data.scroll.0, 1);
		data.set_contents(Contents::text("next".into()));
		assert_eq!(data.scroll.0, 0);
	}

	#[test]
	fn renders_metadata_below_data_and_preserves_raw_output() {
		let table = Table::record([("ID", Field::id("test"))]);
		let metadata = metadata::process(&tg::process::Metadata::default());
		let contents = Contents::new("raw".into(), table).with_metadata(Some(metadata));
		let mut data = Data::new();
		data.set_contents(contents);
		assert_eq!(data.lines[0].to_string(), "ID  test");
		assert_eq!(data.lines[2].to_string(), "Metadata");
		assert!(data.lines[3].to_string().contains("OBJECTS"));
		assert!(
			data.lines[3].spans[0]
				.style
				.add_modifier
				.contains(Modifier::DIM)
		);
		assert!(
			data.lines[4].spans[0]
				.style
				.add_modifier
				.contains(Modifier::DIM)
		);
		assert!(data.lines[4].to_string().contains("Processes"));
		assert_eq!(data.clipboard_text(), "raw");
		data.toggle();
		assert_eq!(data.num_lines, 1);
		data.toggle();
		assert_eq!(data.lines[2].to_string(), "Metadata");
	}

	#[test]
	fn preserves_blob_previews_above_metadata() {
		let metadata = metadata::object(&tg::object::Metadata::default());
		let contents = Contents::text("hello\nworld".into()).with_metadata(Some(metadata));
		let mut data = Data::new();
		data.set_contents(contents);
		assert_eq!(data.lines[1].to_string(), "world");
		assert_eq!(data.lines[3].to_string(), "Metadata");
		let header = data.lines[4].to_string();
		let row = data.lines.last().unwrap().to_string();
		assert_eq!(header.split_whitespace().nth(2), Some("SCOPE"));
		assert_eq!(row.split_whitespace().nth(2), Some("Subtree"));
	}
}
