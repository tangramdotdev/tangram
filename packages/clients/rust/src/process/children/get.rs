use {
	crate::prelude::*,
	futures::{Stream, StreamExt as _, TryStreamExt as _, stream},
	std::{ops::ControlFlow, time::Duration},
	tangram_http::request::builder::Ext as _,
	tangram_uri::Uri,
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.process-children";

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub length: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[deser(as = Option<deser::adapters::TryFromInto<crate::request::Position>>)]
	pub position: Option<std::io::SeekFrom>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub size: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	pub timeout: Option<Duration>,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub enum Event {
	#[tangram_serialize(id = 0)]
	Chunk(Chunk),

	#[tangram_serialize(id = 1)]
	End,
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub length: Option<u64>,
	pub location: Option<tg::location::Arg>,
	pub position: Option<std::io::SeekFrom>,
	pub size: Option<u64>,
	pub timeout: Option<Duration>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Chunk {
	#[tangram_serialize(id = 0)]
	pub data: Vec<tg::process::data::Child>,

	#[tangram_serialize(id = 1)]
	pub position: u64,
}

impl<O> tg::Process<O> {
	pub async fn children(
		&self,
		options: tg::process::children::get::Options,
	) -> tg::Result<impl Stream<Item = tg::Result<tg::Process>> + Send + 'static> {
		let instance = tg::instance()?;
		self.children_with_instance(instance, options).await
	}

	pub async fn children_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::children::get::Options,
	) -> tg::Result<impl Stream<Item = tg::Result<tg::Process>> + Send + 'static>
	where
		I: tg::Instance,
	{
		self.try_get_children_with_instance(instance, options)
			.await?
			.ok_or_else(|| tg::error!("failed to find the process, or to prove permission to it"))
	}

	pub async fn try_get_children(
		&self,
		options: tg::process::children::get::Options,
	) -> tg::Result<Option<impl Stream<Item = tg::Result<tg::Process>> + Send + 'static>> {
		let instance = tg::instance()?;
		self.try_get_children_with_instance(instance, options).await
	}

	pub async fn try_get_children_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::children::get::Options,
	) -> tg::Result<Option<impl Stream<Item = tg::Result<tg::Process>> + Send + 'static>>
	where
		I: tg::Instance,
	{
		let location = options.location.or_else(|| self.location());

		let arg = tg::process::children::get::Arg {
			length: options.length,
			location,
			position: options.position,
			size: options.size,
			timeout: options.timeout,
		};
		let Some(id) = self.id().right() else {
			return Err(tg::error!(
				"getting the process children is not supported for unsandboxed processes"
			));
		};
		Ok(instance
			.try_get_process_children(&tg::Either::Right(id.clone()), arg)
			.await?
			.map(|stream| {
				stream
					.map_ok(|chunk| {
						stream::iter(
							chunk
								.data
								.into_iter()
								.map(|data| Ok(tg::Process::from(data))),
						)
					})
					.try_flatten()
					.boxed()
			}))
	}
}

impl tg::Session {
	pub async fn try_get_process_children_stream(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>>
			+ Send
			+ 'static
			+ use<>,
		>,
	> {
		// Send the request.
		let path = format!("/processes/{process}/children");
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
