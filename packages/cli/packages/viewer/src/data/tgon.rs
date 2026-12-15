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
	Compact,
	Pretty,
}

#[derive(Default)]
struct Writer {
	style: Style,
	text: Text<'static>,
}

pub(super) fn render(value: &tg::Value, format: Format, width: Option<usize>) -> Text<'static> {
	let options = Options {
		color: true,
		depth: Some(1),
		indentation: matches!(format, Format::Pretty).then_some("  "),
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

	if let (Format::Compact, Some(width)) = (format, width)
		&& let Some(line) = writer.text.lines.first_mut()
		&& line.width() > width
	{
		let mut remaining = width.saturating_sub(1);
		for (index, span) in line.spans.iter_mut().enumerate() {
			let size = span.width();
			if size > remaining {
				let text = tangram_cli_core::progress::clip(&span.content, remaining);
				span.content = text.to_owned().into();
				line.spans.truncate(index + 1);
				break;
			}
			remaining -= size;
		}
		line.push_span("…".dim());
	}

	writer.text
}

impl Format {
	pub fn next(self) -> Self {
		match self {
			Self::Compact => Self::Pretty,
			Self::Pretty => Self::Compact,
		}
	}

	pub fn name(self) -> &'static str {
		match self {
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
