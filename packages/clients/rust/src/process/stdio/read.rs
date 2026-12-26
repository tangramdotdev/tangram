use {
	super::{Chunk, Stream},
	crate::prelude::*,
	bytes::Bytes,
	futures::{
		StreamExt as _, TryStreamExt as _,
		stream::{self, BoxStream},
	},
	num::ToPrimitive as _,
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::{ops::ControlFlow, time::Duration},
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::{CommaSeparatedString, SeekFromNumberOrString, is_false},
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	/// The ID of the `Open` request whose write this read carries.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "Option::is_none")]
	pub id: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub length: Option<i64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[deser(as = Option<deser::adapters::TryFromInto<crate::request::Position>>)]
	#[serde_as(as = "Option<SeekFromNumberOrString>")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub position: Option<std::io::SeekFrom>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub size: Option<u64>,

	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[deser(as = deser::adapters::Separated<',', deser::adapters::DisplayFromStr>)]
	#[serde_as(as = "CommaSeparatedString")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Vec::is_empty")]
	pub streams: Vec<Stream>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub timeout: Option<Duration>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientMessage {
	/// The position, in the read's coordinates, through which the reader has the read's bytes, so they no longer need to be kept for a new read to resume from.
	#[tangram_serialize(id = 0)]
	Ack {
		/// Whether the destination that the reader writes the read's bytes into has closed, which ends the read, so that the writer can tell a finished read from a lost one.
		#[deser(default, skip_serializing_if = is_false)]
		#[serde(default, skip_serializing_if = "is_false")]
		#[tangram_serialize(default, id = 1, skip_serializing_if = "is_false")]
		closed: bool,

		#[tangram_serialize(id = 0)]
		position: u64,
	},
}

/// The data of an `ack` event.
#[derive(deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize)]
struct AckData {
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	closed: bool,

	position: u64,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerMessage {
	#[tangram_serialize(id = 0)]
	Notification(Event),
	#[tangram_serialize(id = 1)]
	Response(Output),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Event {
	#[tangram_serialize(id = 0)]
	Chunk(Chunk),
	/// The resolved cursor and remaining length, including any clipping at EOF.
	#[tangram_serialize(id = 1)]
	Position {
		#[tangram_serialize(id = 0)]
		length: Option<i64>,
		#[tangram_serialize(id = 1)]
		position: u64,
	},
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub length: Option<i64>,
	pub location: Option<tg::location::Arg>,
	pub position: Option<std::io::SeekFrom>,
	pub size: Option<u64>,
	pub streams: Vec<Stream>,
	pub timeout: Option<Duration>,
}

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Output {
	#[tangram_serialize(id = 0)]
	End(super::End),
	#[tangram_serialize(id = 1)]
	Limit {
		#[tangram_serialize(id = 0)]
		position: u64,
	},
	#[tangram_serialize(id = 2)]
	Timeout {
		#[tangram_serialize(id = 0)]
		position: u64,
	},
}

impl Output {
	pub fn validate(&self, streams: &[Stream], position: u64) -> tg::Result<()> {
		let expected = self.position(streams)?;
		let valid = match self {
			// A forward read may begin beyond EOF, but it must not finish short of EOF.
			Self::End(_) => position >= expected,
			Self::Limit { .. } | Self::Timeout { .. } => position == expected,
		};
		if !valid {
			return Err(
				tg::error!(expected = %expected, actual = %position, "encountered a gap at the end of the stdio read"),
			);
		}
		Ok(())
	}

	pub fn position(&self, streams: &[Stream]) -> tg::Result<u64> {
		let position = match self {
			Self::End(end) if streams.len() > 1 => end.combined_position,
			Self::End(end) => *streams
				.first()
				.and_then(|stream| end.stream_positions.get(stream))
				.ok_or_else(|| tg::error!("missing the stdio end position"))?,
			Self::Limit { position } | Self::Timeout { position } => *position,
		};
		Ok(position)
	}
}

impl<O> tg::Process<O> {
	pub async fn try_read_stdio(
		&self,
		options: tg::process::stdio::read::Options,
	) -> tg::Result<Option<BoxStream<'static, tg::Result<tg::process::stdio::Chunk>>>> {
		let instance = tg::instance()?;
		self.try_read_stdio_with_instance(instance, options).await
	}

	pub async fn try_read_stdio_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::stdio::read::Options,
	) -> tg::Result<Option<BoxStream<'static, tg::Result<tg::process::stdio::Chunk>>>>
	where
		I: tg::Instance,
	{
		if options.streams.is_empty() {
			return Err(tg::error!("expected at least one stdio stream"));
		}
		let instance = self.instance_with_instance(instance);
		let instance = &instance;
		if self.id().is_left() {
			let mut streams = Vec::<
				BoxStream<'static, tg::Result<(Bytes, tg::process::stdio::Stream, u64)>>,
			>::new();
			for stream in options.streams {
				match stream {
					tg::process::stdio::Stream::Stdin => {
						return Err(tg::error!("reading stdin is invalid"));
					},
					tg::process::stdio::Stream::Stdout => {
						let instance = instance.clone();
						let stdout = self.stdout();
						let stream = stream::try_unfold(
							(instance, stdout, 0),
							|(instance, mut stdout, stream_position)| async move {
								let Some(bytes) = stdout.read_with_instance(&instance).await?
								else {
									return Ok(None);
								};
								let length = bytes.len().to_u64().unwrap();
								let item =
									(bytes, tg::process::stdio::Stream::Stdout, stream_position);
								let stream_position = stream_position + length;

								Ok(Some((item, (instance, stdout, stream_position))))
							},
						);
						streams.push(stream.boxed());
					},
					tg::process::stdio::Stream::Stderr => {
						let instance = instance.clone();
						let stderr = self.stderr();
						let stream = stream::try_unfold(
							(instance, stderr, 0),
							|(instance, mut stderr, stream_position)| async move {
								let Some(bytes) = stderr.read_with_instance(&instance).await?
								else {
									return Ok(None);
								};
								let length = bytes.len().to_u64().unwrap();
								let item =
									(bytes, tg::process::stdio::Stream::Stderr, stream_position);
								let stream_position = stream_position + length;

								Ok(Some((item, (instance, stderr, stream_position))))
							},
						);
						streams.push(stream.boxed());
					},
				}
			}
			let stream = futures::stream::select_all(streams).boxed();
			let stream =
				stream::try_unfold((stream, 0), |(mut stream, combined_position)| async move {
					let Some((bytes, stream_name, stream_position)) = stream.try_next().await?
					else {
						return Ok(None);
					};
					let length = bytes.len().to_u64().unwrap();
					let chunk = tg::process::stdio::Chunk {
						bytes,
						combined_position,
						stream: stream_name,
						stream_position,
						timestamp: None,
					};
					let combined_position = combined_position + length;

					Ok(Some((chunk, (stream, combined_position))))
				});

			return Ok(Some(stream.boxed()));
		}

		let id = self.id().unwrap_right();
		let arg = tg::process::stdio::read::Arg {
			id: None,
			length: options.length,
			location: options.location.or_else(|| self.location()),
			position: options.position,
			size: options.size,
			streams: options.streams,
			timeout: options.timeout,
		};
		let Some(stream) = instance
			.try_read_process_stdio_all(&tg::Either::Right(id.clone()), arg)
			.await?
		else {
			return Ok(None);
		};

		Ok(Some(stream.boxed()))
	}
}

impl tg::Session {
	pub async fn try_read_process_stdio(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<
				impl futures::Stream<Item = tg::Result<tg::process::stdio::read::ServerMessage>>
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
		let path = format!("/processes/{process}/stdio/read");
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

impl TryFrom<ClientMessage> for tangram_http::sse::Event {
	type Error = tg::Error;
	fn try_from(message: ClientMessage) -> tg::Result<Self> {
		let (event, data) = match message {
			ClientMessage::Ack { closed, position } => {
				let data = AckData { closed, position };
				("ack", deser_json::to_string(&data))
			},
		};
		let data = data.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
		let event = Self {
			data,
			event: Some(event.to_owned()),
			..Default::default()
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for ClientMessage {
	type Error = tg::Error;
	fn try_from(event: tangram_http::sse::Event) -> tg::Result<Self> {
		let message = match event.event.as_deref() {
			Some("ack") => deser_json::from_str::<AckData>(&event.data)
				.map(|AckData { closed, position }| Self::Ack { closed, position }),
			Some("error") => {
				let error: tg::Either<tg::error::Data, tg::error::Id> =
					deser_json::from_str(&event.data)
						.map_err(|error| tg::error!(!error, "failed to deserialize the error"))?;
				return Err(error.try_into()?);
			},
			_ => return Err(tg::error!("invalid stdio read message")),
		}
		.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
		Ok(message)
	}
}

impl TryFrom<ServerMessage> for tangram_http::sse::Event {
	type Error = tg::Error;
	fn try_from(message: ServerMessage) -> tg::Result<Self> {
		let (event, data) = match message {
			ServerMessage::Notification(event) => ("notification", deser_json::to_string(&event)),
			ServerMessage::Response(output) => ("response", deser_json::to_string(&output)),
		};
		let data = data.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
		let event = Self {
			data,
			event: Some(event.to_owned()),
			..Default::default()
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for ServerMessage {
	type Error = tg::Error;
	fn try_from(event: tangram_http::sse::Event) -> tg::Result<Self> {
		let message = match event.event.as_deref() {
			Some("error") => {
				let error: tg::Either<tg::error::Data, tg::error::Id> =
					deser_json::from_str(&event.data)
						.map_err(|error| tg::error!(!error, "failed to deserialize the error"))?;
				return Err(error.try_into()?);
			},
			Some("notification") => deser_json::from_str(&event.data).map(Self::Notification),
			Some("response") => deser_json::from_str(&event.data).map(Self::Response),
			_ => return Err(tg::error!("invalid stdio read message")),
		}
		.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
		Ok(message)
	}
}
