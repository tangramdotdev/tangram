use {
	crate::prelude::*, futures::Stream, std::ops::ControlFlow, std::time::Duration,
	tangram_http::request::builder::Ext as _, tangram_uri::Uri,
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.sandbox-status";

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	derive_more::Display,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
pub enum Status {
	#[tangram_serialize(id = 0)]
	Destroyed,

	#[tangram_serialize(id = 5)]
	Destroying,

	#[tangram_serialize(id = 1)]
	Started,

	#[tangram_serialize(id = 2)]
	Starting,

	#[tangram_serialize(id = 3)]
	Stopped,

	#[tangram_serialize(id = 4)]
	Stopping,
}

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	pub timeout: Option<Duration>,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub enum Event {
	#[tangram_serialize(id = 0)]
	End,

	#[tangram_serialize(id = 1)]
	Status(Status),
}

impl Status {
	/// Whether the sandbox is stopped or destroyed, so that it has no runner state and the index holds its complete state.
	#[must_use]
	pub fn is_stopped_or_destroyed(self) -> bool {
		matches!(self, Self::Destroyed | Self::Stopped)
	}
}

impl tg::Session {
	pub async fn try_get_sandbox_status_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::sandbox::status::Event, tg::Error>>>
			+ Send
			+ 'static
			+ use<>,
		>,
	> {
		let method = http::Method::GET;
		let path = format!("/sandboxes/{id}/status");
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.arg(&arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if response.status() == http::StatusCode::NOT_FOUND {
			return Ok(None);
		}
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		let stream = self.response_stream(response, TANGRAM_CONTENT_TYPE)?;
		Ok(Some(stream))
	}
}

impl std::str::FromStr for Status {
	type Err = tg::Error;

	fn from_str(value: &str) -> Result<Self, Self::Err> {
		match value {
			"destroyed" => Ok(Self::Destroyed),
			"destroying" => Ok(Self::Destroying),
			"started" => Ok(Self::Started),
			"starting" => Ok(Self::Starting),
			"stopped" => Ok(Self::Stopped),
			"stopping" => Ok(Self::Stopping),
			_ => Err(tg::error!(%value, "invalid sandbox status")),
		}
	}
}

impl TryFrom<Event> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: Event) -> Result<Self, Self::Error> {
		let event = match value {
			Event::Status(status) => Self::with_json(None, &status)?,
			Event::End => Self::new(Some("end"), String::new()),
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for Event {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.name() {
			None => Ok(Self::Status(value.json()?)),
			Some("end") => Ok(Self::End),
			Some("error") => Err(tg::Error::try_from(value)?),
			_ => Err(tg::error!("invalid event")),
		}
	}
}
