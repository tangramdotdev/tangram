use {
	crate::prelude::*, futures::Stream, std::ops::ControlFlow, std::time::Duration,
	tangram_http::request::builder::Ext as _, tangram_uri::Uri,
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.process-status";

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	derive_more::Display,
	derive_more::FromStr,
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
#[from_str(rename_all = "snake_case")]
pub enum Status {
	#[tangram_serialize(id = 1)]
	Finished,

	#[tangram_serialize(id = 2)]
	Queued,

	#[tangram_serialize(id = 0)]
	Started,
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

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub location: Option<tg::location::Arg>,
	pub timeout: Option<Duration>,
}

impl<O> tg::Process<O> {
	pub async fn status(
		&self,
		options: tg::process::status::Options,
	) -> tg::Result<impl Stream<Item = tg::Result<tg::process::Status>> + Send + 'static> {
		let instance = tg::instance()?;
		self.status_with_instance(instance, options).await
	}

	pub async fn status_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::status::Options,
	) -> tg::Result<impl Stream<Item = tg::Result<tg::process::Status>> + Send + 'static>
	where
		I: tg::Instance,
	{
		self.try_get_status_with_instance(instance, options)
			.await?
			.ok_or_else(|| tg::error!("failed to find the process, or to prove permission to it"))
	}

	pub async fn try_get_status(
		&self,
		options: tg::process::status::Options,
	) -> tg::Result<Option<impl Stream<Item = tg::Result<tg::process::Status>> + Send + 'static>>
	{
		let instance = tg::instance()?;
		self.try_get_status_with_instance(instance, options).await
	}

	pub async fn try_get_status_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::status::Options,
	) -> tg::Result<Option<impl Stream<Item = tg::Result<tg::process::Status>> + Send + 'static>>
	where
		I: tg::Instance,
	{
		let arg = tg::process::status::Arg {
			location: options.location.or_else(|| self.location()),
			timeout: options.timeout,
		};
		let Some(id) = self.id().right() else {
			return Err(tg::error!(
				"getting the process status is not supported for unsandboxed processes"
			));
		};
		instance
			.try_get_process_status(&tg::Either::Right(id.clone()), arg)
			.await
			.map(|option| option.map(futures::StreamExt::boxed))
	}
}

impl tg::Session {
	pub async fn try_get_process_status_stream(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::status::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>
			+ Send
			+ 'static
			+ use<>,
		>,
	> {
		// Send the request.
		let path = format!("/processes/{process}/status");
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(http::Method::GET)
			.uri(uri)
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.arg(&arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;

		// Read the response.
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
