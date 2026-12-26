use {
	super::Stream,
	crate::prelude::*,
	futures::{TryStreamExt as _, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
};

mod all;

pub(crate) use all::all;
pub use all::resume;

pub mod stream;

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(
	deny_unknown_fields,
	content = "value",
	rename_all = "snake_case",
	tag = "kind"
)]
pub enum Data {
	#[tangram_serialize(id = 0)]
	Chunk(#[serde_as(deserialize_as = "crate::process::stdio::ChunkArg")] super::Chunk),

	#[tangram_serialize(id = 1)]
	End(#[serde_as(deserialize_as = "crate::process::stdio::EndArg")] super::End),
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub location: Option<tg::location::Arg>,
	pub streams: Vec<Stream>,
}

/// The position through which the server has written, and whether stdin is closed.
#[derive(
	Clone,
	Copy,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Output {
	#[tangram_serialize(id = 0)]
	pub closed: bool,

	#[tangram_serialize(id = 1)]
	pub position: u64,
}

pub(crate) struct Input {
	pub chunk: super::Chunk,
	pub completion: Option<tokio::sync::oneshot::Sender<()>>,
}

impl<O> tg::Process<O> {
	pub async fn write_stdio(
		&self,
		options: tg::process::stdio::write::Options,
		input: BoxStream<'static, tg::Result<tg::process::stdio::Chunk>>,
	) -> tg::Result<()> {
		let instance = tg::instance()?;
		self.write_stdio_with_instance(instance, options, input)
			.await
	}

	pub async fn write_stdio_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::stdio::write::Options,
		input: BoxStream<'static, tg::Result<tg::process::stdio::Chunk>>,
	) -> tg::Result<()>
	where
		I: tg::Instance,
	{
		let instance = self.instance_with_instance(instance);
		let instance = &instance;
		if self.id().is_left() {
			if options.streams.as_slice() != [tg::process::stdio::Stream::Stdin] {
				return Err(tg::error!("writing stdout or stderr is invalid"));
			}
			let mut stdin = self.stdin();
			let mut input = std::pin::pin!(input);
			while let Some(chunk) = input.try_next().await? {
				if chunk.stream != tg::process::stdio::Stream::Stdin {
					return Err(tg::error!("invalid process stdio stream"));
				}
				stdin.write_with_instance(instance, &chunk.bytes).await?;
			}
			stdin.close_with_instance(instance).await?;

			return Ok(());
		}

		let id = self.id().unwrap_right();
		let arg = tg::process::stdio::write::stream::Arg {
			id: None,
			location: options.location.or_else(|| self.location()),
			streams: options.streams,
		};
		instance
			.write_process_stdio_all(&tg::Either::Right(id.clone()), arg, input)
			.await
	}
}

impl tg::Session {
	pub async fn try_write_process_stdio(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::write::Data>>,
	) -> tg::Result<
		ControlFlow<
			Option<
				impl futures::Stream<Item = tg::Result<tg::process::stdio::write::Output>>
				+ Send
				+ 'static
				+ use<>,
			>,
			tg::Error,
		>,
	> {
		if arg.streams.is_empty() {
			return Err(tg::error!("expected at least one stdio stream"));
		}
		let max_frame_size = self.client().sync.max_frame_size;
		let path = format!("/processes/{process}/stdio/write");
		let uri = Uri::builder().path(&path).build().unwrap();
		let body = crate::frame::encode(input, max_frame_size);
		let affinity = crate::http::Affinity::with_process(process);
		let request = http::request::Builder::default()
			.method(http::Method::POST)
			.uri(uri)
			.extension(affinity)
			.header(http::header::ACCEPT, super::TANGRAM_CONTENT_TYPE)
			.header(http::header::CONTENT_TYPE, super::TANGRAM_CONTENT_TYPE)
			.arg_with_tangram(&arg, body)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = match self
			.send_attempt(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?
		{
			ControlFlow::Break(response) => response,
			ControlFlow::Continue(error) => {
				let error = tg::error!(!error, "failed to send the request");
				return Ok(ControlFlow::Continue(error));
			},
		};
		if response.status() == http::StatusCode::NOT_FOUND {
			return Ok(ControlFlow::Break(None));
		}
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let content_type = response
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()?;
		if content_type != Some(super::TANGRAM_CONTENT_TYPE.parse().unwrap()) {
			return Err(tg::error!(?content_type, "invalid content type"));
		}
		let stream = crate::frame::decode(response.into_body(), max_frame_size);

		Ok(ControlFlow::Break(Some(stream)))
	}
}

impl TryFrom<Data> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: Data) -> tg::Result<Self> {
		let data = serde_json::to_string(&value)
			.map_err(|error| tg::error!(!error, "failed to serialize the stdio data"))?;
		let event = Some("data".to_owned());
		Ok(Self {
			data,
			event,
			..Self::default()
		})
	}
}

impl TryFrom<tangram_http::sse::Event> for Data {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.event.as_deref() {
			Some("data") => serde_json::from_str(&value.data)
				.map_err(|error| tg::error!(!error, "failed to deserialize the stdio data")),
			Some("error") => {
				let error: tg::Either<tg::error::Data, tg::error::Id> =
					serde_json::from_str(&value.data).map_err(|error| {
						tg::error!(!error, "failed to deserialize the stdio error")
					})?;
				Err(error.try_into()?)
			},
			_ => Err(tg::error!("invalid stdio message")),
		}
	}
}

impl TryFrom<Output> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: Output) -> tg::Result<Self> {
		let data = serde_json::to_string(&value)
			.map_err(|error| tg::error!(!error, "failed to serialize the stdio output"))?;
		let event = Some("output".to_owned());
		Ok(Self {
			data,
			event,
			..Self::default()
		})
	}
}

impl TryFrom<tangram_http::sse::Event> for Output {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.event.as_deref() {
			Some("output") => serde_json::from_str(&value.data)
				.map_err(|error| tg::error!(!error, "failed to deserialize the stdio output")),
			Some("error") => {
				let error: tg::Either<tg::error::Data, tg::error::Id> =
					serde_json::from_str(&value.data).map_err(|error| {
						tg::error!(!error, "failed to deserialize the stdio error")
					})?;
				Err(error.try_into()?)
			},
			_ => Err(tg::error!("invalid stdio message")),
		}
	}
}
