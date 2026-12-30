use {
	crossterm::event::KeyCode as Key,
	ratatui::{prelude::*, widgets::Paragraph},
};

#[derive(Default)]
pub struct Help {
	height: u16,
	scroll: u16,
}

impl Help {
	pub fn handle(&mut self, key: Key) {
		match key {
			Key::Char('j') | Key::Down => self.scroll = self.scroll.saturating_add(1),
			Key::Char('k') | Key::Up => self.scroll = self.scroll.saturating_sub(1),
			Key::PageDown => self.scroll = self.scroll.saturating_add(self.height),
			Key::PageUp => self.scroll = self.scroll.saturating_sub(self.height),
			Key::Char('g') | Key::Home => self.scroll = 0,
			Key::Char('G') | Key::End => self.scroll = u16::MAX,
			_ => (),
		}
	}

	pub fn render(&mut self, area: Rect, buffer: &mut Buffer) {
		let [body, footer] =
			Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(area);
		let commands = [
			("", "Viewer"),
			("Tab / Shift+Tab", "Focus next or previous pane"),
			("1 / 2 / 3", "Show and focus Tree, Data or Log"),
			("H", "Hide the focused pane"),
			("z", "Zoom or restore the focused pane"),
			("s", "Rotate the split"),
			("Drag border", "Resize adjacent panes"),
			("/", "Search the focused pane"),
			("n / N", "Next or previous matching row"),
			("Esc", "Clear search, restore zoom or focus Tree"),
			("q / Ctrl+C", "Quit viewer / interrupt process"),
			("", "Tree"),
			("j / k", "Select next or previous row"),
			("h / l", "Collapse or expand"),
			("Click", "Select a row or toggle its arrow"),
			("g / G", "First or last row"),
			("Enter", "Push selection as root"),
			("⌫ / Delete", "Pop root"),
			("a", "Toggle ancestor mode and descendant mode"),
			("t", "Toggle processes and graph"),
			("S", "Show or hide successful processes in the process tree"),
			("f / F", "Next or previous failure in the expanded tree"),
			(
				"u / U",
				"Next or previous unfinished process in the expanded tree",
			),
			("y", "Copy selection"),
			("", "Data"),
			("h j k l", "Scroll horizontally or vertically"),
			("g / G", "Top or bottom"),
			("m", "Jump between Data and Metadata"),
			("p", "Toggle compact and pretty TGON"),
			("r", "Toggle raw data"),
			("y", "Copy data"),
			("", "Log"),
			("j / k", "Scroll down or up"),
			("g / G", "Jump to the beginning or follow output"),
			("PageUp / Down", "Scroll a page in Data or Log"),
		];
		let mut lines = Vec::new();
		let width = usize::from(area.width);
		for (key, action) in commands {
			if key.is_empty() {
				if !lines.is_empty() {
					lines.push(Line::default());
				}
				lines.push(Line::from(format!(" {action}").blue().bold()));
				continue;
			}
			let key = if width >= 60 {
				format!(" {key:<17}")
			} else {
				format!(" {key}  ")
			};
			let mut line = Line::from(key.cyan().bold());
			for word in action.split_whitespace() {
				if line.width() + word.len() > width {
					lines.push(line);
					line = Line::raw("   ");
				}
				line.push_span(format!("{word} "));
			}
			lines.push(line);
		}
		self.height = body.height;
		let count = u16::try_from(lines.len()).unwrap_or(u16::MAX);
		let paragraph = Paragraph::new(lines);
		self.scroll = self.scroll.min(count.saturating_sub(self.height));
		paragraph.scroll((self.scroll, 0)).render(body, buffer);
		Line::from(" ? / Esc close   ↑↓ scroll   PgUp/PgDn page".dim()).render(footer, buffer);
	}
}
