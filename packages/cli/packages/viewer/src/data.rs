use {
	super::{Item, search::Search, tree::Selection},
	num::ToPrimitive as _,
	ratatui::{self as tui, prelude::*},
	std::{
		pin::pin,
		sync::{Arc, mpsc},
	},
	tangram_cli_core::print::{
		Cell as Field, Style as PrintStyle, Table, metadata, record::Record as _,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tokio::sync::Notify,
	unicode_segmentation::UnicodeSegmentation as _,
	unicode_width::UnicodeWidthStr as _,
};

mod tgon;

pub struct Data {
	pub display: Display,
	receiver: mpsc::Receiver<Contents>,
	task: Task<(), Arc<Notify>>,
}

#[derive(Default)]
struct Contents {
	metadata: Option<Table>,
	raw: String,
	table: Option<Table>,
	value: Option<tg::Value>,
}

pub struct Display {
	contents: Contents,
	hits: Vec<(usize, usize)>,
	lines: Vec<Line<'static>>,
	metadata: Option<MetadataLayout>,
	num_columns: usize,
	num_lines: usize,
	rect: Option<Rect>,
	scroll: (usize, usize),
	pub(super) search: Option<Search>,
	pub settings: Settings,
}

#[derive(Clone, Copy)]
struct MetadataLayout {
	column: usize,
	row: usize,
}

#[derive(Clone, Copy)]
pub struct Settings {
	pub raw: bool,
	table_format: PrintStyle,
	value_format: PrintStyle,
}

impl Data {
	pub fn new(
		client: &tg::Client,
		selection: Selection,
		config: tangram_cli_core::config::Viewer,
		settings: Settings,
	) -> Self {
		let (sender, receiver) = mpsc::channel();
		let refresh = Arc::new(Notify::new());
		let client = client.clone();
		let task = Task::spawn_local_with_context(refresh.clone(), move |_| async move {
			let process = match &selection {
				Selection::Item(Item::Process(process)) => Some(process.clone()),
				_ => None,
			};

			// Show the loading indicator only for the initial request.
			let mut load = pin!(Contents::load(&client, selection, config.blob_length_limit));
			let contents =
				if let Ok(result) = tokio::time::timeout(config.loading_delay, &mut load).await {
					result
				} else {
					sender.send(Contents::text("Loading…".to_owned())).ok();
					load.await
				};
			let contents = contents.unwrap_or_else(|error| Contents::text(error.to_string()));
			sender.send(contents).ok();

			// Refresh the record without resetting the scroll position or search.
			let Some(process) = process else {
				return;
			};
			loop {
				refresh.notified().await;
				let selection = Selection::Item(Item::Process(process.clone()));
				if let Ok(contents) =
					Contents::load(&client, selection, config.blob_length_limit).await
				{
					sender.send(contents).ok();
				}
			}
		});

		let display = Display::new(settings);
		Self {
			display,
			receiver,
			task,
		}
	}

	pub fn refresh(&self) {
		self.task.context().notify_one();
	}

	pub fn update(&mut self) -> bool {
		let Some(contents) = self.receiver.try_iter().last() else {
			return false;
		};
		self.display.update_contents(contents);
		true
	}
}

impl Contents {
	async fn load(client: &tg::Client, selection: Selection, limit: u64) -> tg::Result<Self> {
		let item = match selection {
			Selection::Children(_) => return Ok(Self::default()),
			Selection::Item(item) => item,
		};
		let contents = match item {
			Item::Group(group) => Contents::new(
				tangram_util::json::to_string_pretty(&group.data).unwrap(),
				group.data.table()?,
			),
			Item::Id(id) => Contents::text(id.to_string()),
			Item::Organization(org) => Contents::new(
				tangram_util::json::to_string_pretty(&org.data).unwrap(),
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
					.ok_or_else(|| {
						tg::error!("failed to find the process, or to prove permission to it")
					})?;
				Contents::new(
					tangram_util::json::to_string_pretty(&output.data).unwrap(),
					output.data.table()?,
				)
				.with_metadata(output.metadata.as_ref().map(metadata::process))
			},
			Item::Sandbox(sandbox) => {
				let output = sandbox.load_with_instance(client).await?;
				Contents::new(
					tangram_util::json::to_string_pretty(output.as_ref()).unwrap(),
					output.data.table()?,
				)
			},
			Item::Tag(tag) => {
				let arg = tg::tag::get::Arg {
					cached: false,
					location: tag.location.clone().map(Into::into),
					time_to_live: tg::response::TimeToLive::default(),
				};
				let output = client
					.try_get_tag(&tg::tag::Selector::Id(tag.id), arg)
					.await?
					.ok_or_else(|| tg::error!("failed to find the tag"))?;
				Contents::new(
					tangram_util::json::to_string_pretty(&output.data).unwrap(),
					output.data.table()?,
				)
			},
			Item::User(user) => Contents::new(
				tangram_util::json::to_string_pretty(&user.data).unwrap(),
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

impl Display {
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

	pub fn new(settings: Settings) -> Self {
		Self {
			contents: Contents::default(),
			hits: Vec::new(),
			lines: Vec::new(),
			metadata: None,
			num_columns: 0,
			num_lines: 1,
			rect: None,
			scroll: (0, 0),
			search: None,
			settings,
		}
	}

	pub fn render(&mut self, frame: Rect, buffer: &mut Buffer) {
		let area = frame.inner(Margin::new(1, 1));
		self.render_contents(area, buffer);

		// Join the header rule to the pane border.
		if let Some(MetadataLayout { column, row }) = self.metadata {
			if let Some(offset) = (row + 1).checked_sub(self.scroll.0)
				&& offset < usize::from(area.height)
			{
				let y = area.y + u16::try_from(offset).unwrap();
				buffer[(frame.x, y)].set_symbol("├");
				buffer[(area.right(), y)].set_symbol("┤");
			}

			// Join the label separator to the bottom border when a metadata row reaches it.
			let end = self.scroll.0 + usize::from(area.height);
			if end > row
				&& end <= self.num_lines
				&& end != row + 2
				&& let Some(rect) = self.rect
				&& let Some(offset) = column.checked_sub(self.scroll.1)
				&& offset < usize::from(rect.width)
			{
				let x = rect.x + u16::try_from(offset).unwrap();
				buffer[(x, area.bottom())].set_symbol("┴");
			}
		}
	}

	fn render_contents(&mut self, area: Rect, buffer: &mut Buffer) {
		// Leave a margin inside the frame for formatted records.
		let rect = if self.formatted() && area.width >= 12 {
			area.inner(Margin::new(1, 0))
		} else {
			area
		};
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
			for (offset, row) in rect.rows().enumerate() {
				let index = self.scroll.0 + offset;
				let Some(line) = self.lines.get(index) else {
					break;
				};
				if self.metadata.is_some_and(|layout| index == layout.row + 1) {
					let rule = Rect::new(area.x, row.y, area.width, 1);
					render_rule(rule, buffer);
				}
				tui::widgets::Paragraph::new(line.clone())
					.scroll((0, column))
					.render(row, buffer);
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
		if self.settings.raw {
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

	pub fn toggle(&mut self) {
		self.settings.raw = !self.settings.raw;
		self.scroll = (0, 0);
		self.layout();
	}

	fn update_contents(&mut self, contents: Contents) {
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
		self.metadata = None;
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
		!self.settings.raw
			&& (self.contents.table.is_some()
				|| self.contents.metadata.is_some()
				|| self.contents.value.is_some())
	}

	fn formatted_lines(&mut self, width: usize, wrap: bool) -> Vec<Line<'static>> {
		let label_width = self
			.contents
			.table
			.iter()
			.chain(&self.contents.metadata)
			.flat_map(Table::rows)
			.filter_map(|row| row.first())
			.map(|cell| cell.contents().width())
			.max()
			.unwrap_or_default();
		// Align the record and metadata when there is room for a value column.
		let labels = if wrap && (self.contents.metadata.is_none() || width < label_width + 11) {
			label_width.min((width / 3).max(1))
		} else {
			label_width
		};
		let mut lines = if let Some(table) = &self.contents.table {
			record_lines(table, self.settings.table_format, width, wrap, labels)
		} else if let Some(value) = &self.contents.value {
			tgon::render(value, self.settings.value_format, wrap.then_some(width)).lines
		} else {
			self.contents
				.raw
				.lines()
				.map(|line| Line::raw(line.to_owned()))
				.collect()
		};
		if let Some(metadata) = &self.contents.metadata {
			let spacer = if self.contents.table.is_some() && labels == label_width {
				record_continuation(labels)
			} else {
				Line::default()
			};
			lines.push(spacer);
			self.metadata = Some(MetadataLayout {
				column: label_width + 1,
				row: lines.len(),
			});
			lines.extend(metadata_lines(metadata, label_width));
		}

		lines
	}

	pub fn section_hint(&self) -> Option<&'static str> {
		self.section_target()
			.map(|row| if row == 0 { "data" } else { "metadata" })
	}

	fn section_target(&self) -> Option<usize> {
		let row = self.metadata?.row;
		let height = self.rect.map_or(1, |rect| usize::from(rect.height));
		let target = row.min(self.num_lines.saturating_sub(height));
		(target > 0).then_some(if self.scroll.0 >= target { 0 } else { target })
	}

	fn clipboard_text(&self) -> &str {
		&self.contents.raw
	}

	fn format(&self) -> PrintStyle {
		if self.contents.table.is_some() {
			self.settings.table_format
		} else {
			self.settings.value_format
		}
	}

	pub fn format_hint(&self) -> Option<&'static str> {
		(!self.settings.raw && self.contents.has_tgon()).then(|| self.format().toggled().name())
	}

	pub fn handle(&mut self, code: crossterm::event::KeyCode) {
		use crossterm::event::KeyCode as Key;
		let height = self.rect.map_or(1, |rect| usize::from(rect.height));
		match code {
			Key::Char('j') | Key::Down => self.down(),
			Key::Char('k') | Key::Up => self.up(),
			Key::Char('h') | Key::Left => self.left(),
			Key::Char('l') | Key::Right => self.right(),
			Key::Char('m') => {
				if let Some(row) = self.section_target() {
					self.scroll = (row, 0);
				}
			},
			Key::Char('p') if self.format_hint().is_some() => {
				if self.contents.table.is_some() {
					self.settings.table_format = self.settings.table_format.toggled();
				} else {
					self.settings.value_format = self.settings.value_format.toggled();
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

impl Default for Settings {
	fn default() -> Self {
		Self {
			raw: false,
			table_format: PrintStyle::Plain,
			value_format: PrintStyle::Pretty,
		}
	}
}

fn render_rule(area: Rect, buffer: &mut Buffer) {
	for column in area.columns() {
		buffer[(column.x, area.y)]
			.set_symbol("─")
			.set_style(Style::default().dim());
	}
}

fn metadata_lines(table: &Table, labels: usize) -> Vec<Line<'static>> {
	let mut widths = Vec::new();
	for row in table.rows() {
		widths.resize(row.len(), 0);
		for (width, field) in widths.iter_mut().zip(row) {
			*width = (*width).max(field.contents().width());
		}
	}
	widths[0] = labels;
	let mut lines = Vec::new();
	for (row_index, row) in table.rows().enumerate() {
		let mut line = Line::default();
		for (index, field) in row.iter().enumerate() {
			let width = widths[index];
			let padding = " ".repeat(width - field.contents().width());
			if index == 1 {
				line.push_span(" │ ".dim());
			} else if index > 1 {
				line.push_span("  ");
			}
			if field.is_right() {
				line.push_span(padding.clone());
			}
			let mut style = style(field);
			if index == 0 && row_index > 0 {
				style = style.bold();
			} else if row_index == 0 || (field.foreground().is_none() && !field.is_right()) {
				style = style.dim();
			}
			line.push_span(Span::styled(field.contents().to_owned(), style));
			if !field.is_right() && index + 1 < row.len() {
				line.push_span(padding);
			}
		}
		lines.push(line);
		if row_index == 0 {
			lines.push(Line::from(format!("{}┼", "─".repeat(widths[0] + 1)).dim()));
		}
	}
	lines
}

pub(super) fn compact_value(value: &tg::Value) -> String {
	let options = tg::value::print::Options {
		depth: Some(0),
		..Default::default()
	};
	value.print(options)
}

fn record_continuation(labels: usize) -> Line<'static> {
	Line::from(vec![Span::raw(" ".repeat(labels)), " │ ".dim()])
}

fn record_lines(
	table: &Table,
	format: PrintStyle,
	width: usize,
	wrap: bool,
	labels: usize,
) -> Vec<Line<'static>> {
	let available = width.saturating_sub(labels + 3).max(2);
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
			Span::raw(" ".repeat(labels - label_text.width())),
			" │ ".dim(),
		]);
		let text = if let Some(value) = value.value() {
			tgon::render(value, format, wrap.then_some(available))
		} else if let Some(lines) = value.json_lines() {
			lines
				.map(|tokens| {
					tokens
						.map(|(token, color)| Span::styled(token.to_owned(), color_style(color)))
						.collect::<Line>()
				})
				.collect::<Text>()
		} else {
			Text::styled(value.contents().to_owned(), style(value))
		};
		for (index, row) in text.lines.into_iter().enumerate() {
			if index > 0 {
				lines.push(line);
				line = record_continuation(labels);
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
						line = record_continuation(labels);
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
	let style = color_style(cell.foreground());
	if cell.bold() { style.bold() } else { style }
}

fn color_style(color: Option<crossterm::style::Color>) -> Style {
	use crossterm::style::Color as Ansi;
	match color {
		Some(Ansi::Blue | Ansi::DarkBlue) => Style::default().blue(),
		Some(Ansi::DarkCyan) => Style::default().cyan(),
		Some(Ansi::DarkGreen) => Style::default().green(),
		Some(Ansi::DarkGrey) => Style::default().dim(),
		Some(Ansi::DarkRed) => Style::default().red(),
		Some(Ansi::DarkYellow | Ansi::Yellow) => Style::default().yellow(),
		_ => Style::default(),
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{Contents, Display, Field, Table, metadata},
		ratatui::prelude::*,
		tangram_client::prelude::*,
	};

	#[test]
	fn colors_wrapped_json_fields() {
		let value = std::collections::BTreeMap::from([("cpu", 12345)]);
		let cell = Field::structured(&value, false).unwrap();
		let table = Table::record([("Data", cell)]);
		let lines = super::record_lines(&table, super::PrintStyle::Plain, 15, true, 4);
		assert_eq!(lines.len(), 2);
		assert!(
			lines[0]
				.spans
				.iter()
				.any(|span| span.content == "\"cpu\"" && span.style.fg == Some(Color::Blue))
		);
		assert!(
			lines[1]
				.spans
				.iter()
				.any(|span| span.content == "2345" && span.style.fg == Some(Color::Yellow))
		);
	}

	#[tokio::test]
	async fn dropping_the_data_view_cancels_the_process_load() {
		let local = tokio::task::LocalSet::new();
		let client = tg::Client::new(tg::Arg::default()).unwrap();
		let process = tg::Process::new(tg::process::Id::new(), tg::process::Options::default());
		let selection = super::Selection::Item(super::Item::Process(process));
		let refresh = {
			let _guard = local.enter();
			let data = super::Data::new(
				&client,
				selection,
				tangram_cli_core::config::Viewer::default(),
				super::Settings::default(),
			);
			std::sync::Arc::downgrade(data.task.context())
		};
		local.await;
		assert!(refresh.upgrade().is_none());
	}

	#[test]
	fn searching_and_toggling_tgon_preserve_the_full_value() {
		let value = tg::Value::Array(vec![
			tg::Value::String("hello".into()),
			tg::Value::Bool(true),
		]);
		let contents = Contents::value(value.clone());
		let raw = contents.raw.clone();
		let mut data = Display::new(super::Settings::default());
		data.update_contents(contents);
		let key = crossterm::event::KeyCode::Char('p');
		assert_eq!(data.format_hint(), Some("plain"));
		data.handle(key);
		assert_eq!(data.clipboard_text(), raw);
		let table = Table::record([("Output", Field::tgon(value.clone()))]);
		data.update_contents(Contents::new(raw.clone(), table));
		let area = Rect::new(0, 0, 10, 6);
		data.render_contents(area, &mut Buffer::empty(area));
		assert_eq!(data.clipboard_text(), raw);
		data.start_search(super::Search::new("true".into()));
		assert_eq!(data.hits.len(), 1);
		data.start_search(None);

		assert_eq!(data.format_hint(), Some("pretty"));
		data.handle(key);
		assert_eq!(data.format_hint(), Some("plain"));
		assert_eq!(data.clipboard_text(), raw);
		data.update_contents(Contents::value(value));
		assert_eq!(data.format_hint(), Some("pretty"));
		assert_eq!(data.clipboard_text(), raw);
	}

	#[test]
	fn copies_raw_text_in_both_views() {
		let value = "a".repeat(120);
		let table = Table::record([("ID", Field::id(&value))]);
		let mut data = Display::new(super::Settings::default());
		data.update_contents(Contents::new("raw\n".into(), table));
		data.down();
		assert_eq!(data.clipboard_text(), "raw\n");
		data.toggle();
		assert_eq!(data.clipboard_text(), "raw\n");
	}

	#[test]
	fn search_highlights_matches_and_wraps_in_both_directions() {
		let mut data = Display::new(super::Settings::default());
		data.update_contents(Contents::text("界 Test.\nother\nTEST.\ntest?".into()));
		let area = Rect::new(0, 0, 12, 1);
		data.render_contents(area, &mut Buffer::empty(area));
		data.start_search(super::Search::new("test.".into()));
		assert_eq!(data.search.as_ref().unwrap().status(), "1/2 /test.");
		let mut buffer = Buffer::empty(area);
		data.render_contents(area, &mut buffer);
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
		let mut data = Display::new(super::Settings::default());
		let initial = Table::record([
			("Status", Field::info("started")),
			("ID", Field::id("test")),
			("Host", Field::text("local")),
		]);
		data.update_contents(Contents::new("started".into(), initial));
		let area = Rect::new(0, 0, 40, 2);
		data.render_contents(area, &mut Buffer::empty(area));
		data.down();
		let finished = Table::record([
			("Status", Field::success("finished")),
			("Duration", Field::muted("1s")),
			("ID", Field::id("test")),
			("Host", Field::text("local")),
		]);
		data.update_contents(Contents::new("finished".into(), finished));
		data.render_contents(area, &mut Buffer::empty(area));
		assert!(data.lines[data.scroll.0].to_string().starts_with("ID"));
		assert!(data.lines[0].to_string().contains("finished"));

		data.toggle();
		data.update_contents(Contents::text("a\nb\nc".into()));
		data.down();
		data.update_contents(Contents::text("a\nb\nc\nd".into()));
		assert_eq!(data.scroll.0, 1);
		let mut data = Display::new(data.settings);
		data.update_contents(Contents::text("next".into()));
		assert_eq!(data.scroll.0, 0);
	}

	#[test]
	fn renders_metadata_below_data_and_preserves_raw_output() {
		let table = Table::record([("ID", Field::id("test"))]);
		let metadata = metadata::process(&tg::process::Metadata::default());
		let contents = Contents::new("raw".into(), table).with_metadata(Some(metadata));
		let mut data = Display::new(super::Settings::default());
		data.update_contents(contents);
		let frame = Rect::new(0, 0, 64, 7);
		let mut buffer = Buffer::empty(frame);
		crate::render_block_and_get_area("Data", true, frame, &mut buffer);
		data.render(frame, &mut buffer);
		let row = |y| {
			(0..frame.width)
				.map(|x| buffer[(x, y)].symbol())
				.collect::<String>()
		};
		assert!(row(1).starts_with("│ ID              │ test"));
		assert_eq!(row(2), format!("│{}│{}│", " ".repeat(17), " ".repeat(44)));
		assert!(row(3).contains("│ COUNT  DEPTH"));
		assert_eq!(row(4), format!("├{}┼{}┤", "─".repeat(17), "─".repeat(44)));
		assert!(row(5).starts_with("│ Process Subtree │"));
		assert_eq!(buffer[(18, 6)].symbol(), "┴");
		assert!(buffer[(18, 1)].modifier.contains(Modifier::DIM));
		assert!(buffer[(2, 5)].modifier.contains(Modifier::BOLD));
		assert_eq!(data.clipboard_text(), "raw");
		data.toggle();
		assert_eq!(data.num_lines, 1);
		assert_eq!(data.section_hint(), None);
		data.toggle();
		assert_eq!(data.section_hint(), Some("metadata"));
	}

	#[test]
	fn jumps_between_sections_after_wrapping_and_resizing() {
		let table = Table::record([("ID", Field::id("x".repeat(120)))]);
		let metadata = metadata::process(&tg::process::Metadata::default());
		let contents = Contents::new("raw".into(), table).with_metadata(Some(metadata));
		let mut data = Display::new(super::Settings::default());
		data.update_contents(contents);
		let key = crossterm::event::KeyCode::Char('m');
		for area in [Rect::new(0, 0, 30, 4), Rect::new(0, 0, 60, 14)] {
			data.render_contents(area, &mut Buffer::empty(area));
			assert!(data.lines[1].to_string().contains("│ "));
			let header = data.metadata.unwrap().row;
			for line in &data.lines[header - 2..=header] {
				assert_eq!(line.to_string().find('│'), Some(16));
			}
			data.right();
			data.handle(key);
			data.render_contents(area, &mut Buffer::empty(area));
			assert_eq!(data.scroll.1, 0);
			assert_eq!(data.section_hint(), Some("data"));
			let start = data.metadata.unwrap().row;
			assert!(data.lines[start].to_string().contains("COUNT"));
			assert!(data.scroll.0 <= start && start < data.scroll.0 + usize::from(area.height));
			data.handle(key);
			assert_eq!(data.scroll, (0, 0));
		}
	}

	#[test]
	fn preserves_blob_previews_above_metadata() {
		let metadata = metadata::object(&tg::object::Metadata::default());
		let contents = Contents::text("hello\nworld".into()).with_metadata(Some(metadata));
		let mut data = Display::new(super::Settings::default());
		data.update_contents(contents);
		assert_eq!(data.lines[1].to_string(), "world");
		assert_eq!(data.lines[2].to_string(), "");
		assert!(data.lines[3].to_string().contains("│ COUNT"));
		assert!(
			data.lines
				.last()
				.unwrap()
				.to_string()
				.starts_with("Subtree")
		);
	}
}
