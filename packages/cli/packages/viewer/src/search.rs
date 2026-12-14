use {
	ratatui::prelude::*,
	regex::bytes::{Regex, RegexBuilder},
	unicode_width::UnicodeWidthStr as _,
};

pub(super) struct Search {
	pub current: usize,
	pub pattern: Regex,
	query: String,
	pub total: usize,
}

impl Search {
	pub fn new(query: String) -> Option<Self> {
		if query.is_empty() {
			return None;
		}
		let pattern = RegexBuilder::new(&regex::escape(&query))
			.case_insensitive(true)
			.build()
			.ok()?;
		Some(Self {
			current: 0,
			pattern,
			query,
			total: 0,
		})
	}

	pub fn status(&self) -> String {
		if self.total == 0 {
			format!("No matches for {}", self.query)
		} else {
			format!("{}/{}  /{}", self.current + 1, self.total, self.query)
		}
	}

	pub fn step(&mut self, backwards: bool) {
		if self.total > 0 {
			self.current = if backwards {
				(self.current + self.total - 1) % self.total
			} else {
				(self.current + 1) % self.total
			};
		}
	}

	pub fn highlight(&self, area: Rect, buffer: &mut Buffer, current: Option<u16>) {
		for row in area.rows() {
			let mut text = String::new();
			let mut x = row.x;
			while x < row.right() {
				let symbol = buffer[(x, row.y)].symbol();
				text.push_str(symbol);
				x = x.saturating_add(u16::try_from(symbol.width().max(1)).unwrap());
			}
			for hit in self.pattern.find_iter(text.as_bytes()) {
				let start = u16::try_from(text[..hit.start()].width()).unwrap();
				let width = u16::try_from(text[hit.range()].width()).unwrap();
				let rect = Rect::new(row.x + start, row.y, width, 1);
				let style = if current == Some(row.y) {
					Style::default().black().on_yellow().bold()
				} else {
					Style::default().yellow().on_black().underlined()
				};
				buffer.set_style(rect.intersection(row), style.not_dim());
			}
		}
	}
}
