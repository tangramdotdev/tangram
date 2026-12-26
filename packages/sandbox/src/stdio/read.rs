use {super::Chunk, tangram_client::prelude::*};

#[derive(Clone, Debug)]
pub enum Event {
	Chunk(Chunk),
	End,
}

impl TryFrom<Event> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: Event) -> Result<Self, Self::Error> {
		let event = match value {
			Event::Chunk(chunk) => Self::with_json(None, &chunk)?,
			Event::End => Self::new(Some("end"), String::new()),
		};

		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for Event {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.name() {
			None => Ok(Self::Chunk(value.json()?)),
			Some("end") => Ok(Self::End),
			Some("error") => Err(tg::Error::try_from(value)?),
			_ => Err(tg::error!("invalid event")),
		}
	}
}
