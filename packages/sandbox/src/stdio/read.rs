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
			Event::Chunk(chunk) => {
				let data = deser_json::to_string(&chunk)
					.map_err(|error| tg::error!(!error, "failed to serialize the event"))?;
				tangram_http::sse::Event {
					data,
					..Default::default()
				}
			},
			Event::End => tangram_http::sse::Event {
				event: Some("end".to_owned()),
				..Default::default()
			},
		};

		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for Event {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		<Self as tg::frame::DecodeEvent>::decode_event(
			value,
			&deser_json::DeserializerConfig::default(),
		)
	}
}

impl tg::frame::DecodeEvent for Event {
	fn decode_event(
		value: tangram_http::sse::Event,
		json: &deser_json::DeserializerConfig,
	) -> tg::Result<Self> {
		match value.event.as_deref() {
			None => {
				let chunk = json
					.from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the event"))?;

				Ok(Self::Chunk(chunk))
			},
			Some("end") => Ok(Self::End),
			Some("error") => {
				let error = json
					.from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the error"))?;
				Err(error)
			},
			_ => Err(tg::error!("invalid event")),
		}
	}
}
