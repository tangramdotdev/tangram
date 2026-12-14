use {
	ratatui::prelude::*,
	std::fmt,
	tangram_client::{
		prelude::*,
		value::print::{Color, Options, Printer},
	},
};

#[derive(Clone, Copy)]
pub(super) enum Format {
	Auto,
	Compact,
	Pretty,
}

#[derive(Default)]
struct Writer {
	style: Style,
	text: Text<'static>,
}

pub(super) fn render(value: &tg::Value, format: Format, width: usize) -> Text<'static> {
	let print = |pretty: bool| {
		let options = Options {
			color: true,
			depth: Some(1),
			indentation: pretty.then_some("  "),
			..Default::default()
		};
		let mut writer = Writer::default();
		Printer::new(&mut writer, options)
			.with_color_writer(|writer, color| {
				writer.style = match color {
					Some(Color::Blue) => Style::default().blue(),
					Some(Color::Gray) => Style::default().dim(),
					Some(Color::Green) => Style::default().green(),
					Some(Color::Yellow) => Style::default().yellow(),
					None => Style::default(),
				};
				Ok(())
			})
			.value(value)
			.unwrap();
		writer.text
	};
	match format {
		Format::Auto => {
			let compact = print(false);
			if compact.width() <= width {
				compact
			} else {
				print(true)
			}
		},
		Format::Compact => print(false),
		Format::Pretty => print(true),
	}
}

impl Format {
	pub fn next(self) -> Self {
		match self {
			Self::Auto => Self::Pretty,
			Self::Compact => Self::Auto,
			Self::Pretty => Self::Compact,
		}
	}

	pub fn name(self) -> &'static str {
		match self {
			Self::Auto => "auto",
			Self::Compact => "compact",
			Self::Pretty => "pretty",
		}
	}
}

impl fmt::Write for Writer {
	fn write_str(&mut self, string: &str) -> fmt::Result {
		for (index, part) in string.split('\n').enumerate() {
			if index > 0 || self.text.lines.is_empty() {
				self.text.lines.push(Line::default());
			}
			if part.is_empty() {
				continue;
			}
			let line = self.text.lines.last_mut().unwrap();
			if let Some(span) = line.spans.last_mut()
				&& span.style == self.style
			{
				span.content.to_mut().push_str(part);
			} else {
				line.push_span(Span::styled(part.to_owned(), self.style));
			}
		}
		Ok(())
	}
}
