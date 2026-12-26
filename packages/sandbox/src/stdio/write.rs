use tangram_client::prelude::*;

#[derive(Clone, Debug)]
pub enum Event {
	End,
	Write(usize),
}

impl TryFrom<Event> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: Event) -> Result<Self, Self::Error> {
		let event = match value {
			Event::End => tangram_http::sse::Event::new(Some("end"), String::new()),
			Event::Write(length) => {
				let data = deser_json::to_string(&length)
					.map_err(|error| tg::error!(!error, "failed to serialize the event"))?;
				tangram_http::sse::Event::new(Some("write"), data)
			},
		};

		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for Event {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.name() {
			Some("end") => Ok(Self::End),
			Some("write") => Ok(Self::Write(value.json()?)),
			Some("error") => Err(tg::Error::try_from(value)?),
			_ => Err(tg::error!("invalid event")),
		}
	}
}
