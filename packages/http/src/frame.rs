use {
	crate::{
		Error, Result,
		body::{BodyStream, Boxed},
		error::ConnectionClosed,
		request::Ext as _,
		response::Ext as _,
		sse::Event,
	},
	bytes::Bytes,
	futures::{
		StreamExt as _,
		stream::{self, BoxStream},
	},
	std::ops::ControlFlow,
	tangram_futures::{read::Ext as _, stream::Ext as _, task::Task, write::Ext as _},
	tokio::io::{AsyncReadExt as _, AsyncWriteExt as _},
	tokio_stream::wrappers::ReceiverStream,
	tokio_util::io::StreamReader,
};

/// The encoding of a stream of messages in an HTTP body.
#[derive(Clone, Copy)]
pub enum Encoding {
	Sse,
	Tangram,
}

struct Decoder {
	disconnect: Disconnect,
	reader: StreamReader<ReceiverStream<std::io::Result<Bytes>>, Bytes>,
	task: Task<()>,
	trailers: tokio::sync::mpsc::Receiver<http::HeaderMap>,
}

/// What happens to a stream if the connection closes unexpectedly, which ends the stream of a request body and continues the stream of a response body with a `ConnectionClosed` error.
#[derive(Clone, Copy)]
enum Disconnect {
	End,
	Error,
}

#[must_use]
pub fn encode<T, E>(stream: BoxStream<'static, Result<T, E>>, max_frame_size: u64) -> Boxed
where
	E: Into<Error> + Send + 'static,
	Event: TryFrom<E, Error = E>,
	T: Send + tangram_serialize::Serialize + 'static,
{
	let stream = stream.then(move |result| async move {
		let frame = match result {
			Ok(message) => {
				let message = tangram_serialize::to_vec(&message)?;
				let length = u64::try_from(message.len())?;
				if length > max_frame_size {
					return Err(
						format!("the frame is too large ({length} > {max_frame_size})").into(),
					);
				}
				let mut bytes = Vec::with_capacity(9 + message.len());
				bytes.write_uvarint(length).await?;
				bytes.write_all(&message).await?;
				hyper::body::Frame::data(bytes.into())
			},
			Err(error) => {
				let event = Event::try_from(error).map_err(Into::into)?;
				hyper::body::Frame::trailers(event.into_trailers()?)
			},
		};
		Ok::<_, Error>(frame)
	});

	Boxed::with_stream(stream)
}

#[must_use]
pub fn encode_sse<T, E>(stream: BoxStream<'static, Result<T, E>>) -> Boxed
where
	E: Into<Error> + Send + 'static,
	Event: TryFrom<T, Error = E> + TryFrom<E, Error = E>,
	T: Send + 'static,
{
	let stream = stream.map(|result| match result {
		Ok(message) => message.try_into(),
		Err(error) => error.try_into(),
	});
	Boxed::with_sse_stream(stream)
}

pub fn decode<T, E>(
	response: http::Response<Boxed>,
	content_type: &str,
	max_frame_size: u64,
) -> Result<BoxStream<'static, Result<ControlFlow<T, E>, E>>>
where
	E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	validate_content_type(&response, content_type)?;
	let decoder = Decoder::new(response.into_body(), Disconnect::Error);
	let stream = decoder.binary(max_frame_size, tangram_serialize::Context::default());
	Ok(stream)
}

pub fn decode_sse<T, E>(
	request: http::Request<Boxed>,
) -> impl futures::Stream<Item = Result<T, E>> + Send + 'static
where
	E: From<Error>,
	T: TryFrom<Event, Error = E>,
{
	request.sse().map(|event| T::try_from(event?))
}

/// Decode a body's header and messages, returning `None` if the server ended the body or the connection closed unexpectedly before the header.
pub async fn decode_with_header<T, H, E>(
	response: http::Response<Boxed>,
	content_type: &str,
	max_header_length: u64,
	max_frame_size: u64,
) -> Result<Option<(H, BoxStream<'static, Result<ControlFlow<T, E>, E>>)>>
where
	E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
	H: deser::de::DeserializeOwned + for<'de> tangram_serialize::Deserialize<'de>,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	validate_content_type(&response, content_type)?;
	let mut decoder = Decoder::new(response.into_body(), Disconnect::Error);
	let Some(header) = header(
		&mut decoder.reader,
		max_header_length,
		crate::body::encoding::Encoding::Tangram,
	)
	.await?
	else {
		return Ok(None);
	};
	let stream = decoder.binary(max_frame_size, tangram_serialize::Context::default());

	Ok(Some((header, stream)))
}

impl Encoding {
	pub fn from_accept(value: Option<&mime::Mime>, tangram_content_type: &str) -> Result<Self> {
		let Some(value) = value else {
			return Ok(Self::Tangram);
		};
		if value.type_() == mime::STAR && value.subtype() == mime::STAR {
			return Ok(Self::Tangram);
		}
		Self::from_content_type(value, tangram_content_type)
			.map_err(|_| format!("invalid accept type: {value}").into())
	}

	pub fn from_response(
		response: &http::Response<Boxed>,
		tangram_content_type: &str,
	) -> Result<Self> {
		let content_type = response
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()?
			.ok_or("missing content type")?;
		Self::from_content_type(&content_type, tangram_content_type)
	}

	pub fn from_content_type(value: &mime::Mime, tangram_content_type: &str) -> Result<Self> {
		if value.type_() == mime::TEXT && value.subtype() == mime::EVENT_STREAM {
			return Ok(Self::Sse);
		}
		let tangram: mime::Mime = tangram_content_type.parse().unwrap();
		if value.type_() == tangram.type_()
			&& value.subtype() == tangram.subtype()
			&& value.suffix() == tangram.suffix()
		{
			return Ok(Self::Tangram);
		}

		Err(format!("invalid content type: {value}").into())
	}

	#[must_use]
	pub fn content_type(self, tangram_content_type: &str) -> mime::Mime {
		match self {
			Self::Sse => mime::TEXT_EVENT_STREAM,
			Self::Tangram => tangram_content_type.parse().unwrap(),
		}
	}

	#[must_use]
	pub fn serialization(self) -> crate::body::encoding::Encoding {
		match self {
			Self::Sse => crate::body::encoding::Encoding::Json,
			Self::Tangram => crate::body::encoding::Encoding::Tangram,
		}
	}

	pub fn decode_response<T, E>(
		self,
		response: http::Response<Boxed>,
		max_frame_size: u64,
	) -> BoxStream<'static, Result<ControlFlow<T, E>, E>>
	where
		E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
		T: for<'de> tangram_serialize::Deserialize<'de>
			+ Send
			+ TryFrom<Event, Error = E>
			+ 'static,
	{
		let decoder = Decoder::new(response.into_body(), Disconnect::Error);
		decoder.response(self, max_frame_size)
	}

	pub async fn decode_response_with_header<T, H, E>(
		self,
		response: http::Response<Boxed>,
		max_header_length: u64,
		max_frame_size: u64,
	) -> Result<(H, BoxStream<'static, Result<ControlFlow<T, E>, E>>)>
	where
		E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
		H: deser::de::DeserializeOwned + for<'de> tangram_serialize::Deserialize<'de>,
		T: for<'de> tangram_serialize::Deserialize<'de>
			+ Send
			+ TryFrom<Event, Error = E>
			+ 'static,
	{
		let mut decoder = Decoder::new(response.into_body(), Disconnect::Error);
		let header =
			crate::body::header::get(&mut decoder.reader, max_header_length, self.serialization())
				.await?;
		let stream = decoder.response(self, max_frame_size);
		Ok((header, stream))
	}

	pub fn decode<T, E>(
		self,
		request: http::Request<Boxed>,
		max_frame_size: u64,
	) -> BoxStream<'static, Result<T, E>>
	where
		E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
		T: for<'de> tangram_serialize::Deserialize<'de>
			+ Send
			+ TryFrom<Event, Error = E>
			+ 'static,
	{
		match self {
			Self::Sse => decode_sse(request).boxed(),
			Self::Tangram => {
				let context = tangram_serialize::Context::builder()
					.deny_unknown_fields(true)
					.build();
				Decoder::new(request.into_body(), Disconnect::End)
					.binary(max_frame_size, context)
					.map(tangram_futures::retry::once)
					.boxed()
			},
		}
	}

	#[must_use]
	pub fn encode<T, E>(
		self,
		stream: BoxStream<'static, Result<T, E>>,
		max_frame_size: u64,
	) -> Boxed
	where
		T: Send + tangram_serialize::Serialize + 'static,
		E: Into<Error> + Send + 'static,
		Event: TryFrom<T, Error = E> + TryFrom<E, Error = E>,
	{
		match self {
			Self::Sse => encode_sse(stream),
			Self::Tangram => self::encode(stream, max_frame_size),
		}
	}
}

impl Decoder {
	fn new(body: Boxed, disconnect: Disconnect) -> Self {
		// Split the data and trailers so the header and messages share one reader.
		let mut stream = BodyStream::new(body);
		let (data_sender, data_receiver) = tokio::sync::mpsc::channel::<std::io::Result<Bytes>>(1);
		let (trailer_sender, trailer_receiver) = tokio::sync::mpsc::channel(1);
		let task = Task::spawn(|_| async move {
			while let Some(result) = stream.next().await {
				match result {
					Ok(frame) if frame.is_data() => {
						let data = frame.into_data().unwrap();
						if data_sender.send(Ok(data)).await.is_err() {
							break;
						}
					},
					Ok(frame) if frame.is_trailers() => {
						let trailers = frame.into_trailers().unwrap();
						trailer_sender.send(trailers).await.ok();
					},
					Ok(_) => unreachable!(),
					Err(error) => {
						match disconnect {
							Disconnect::End => {
								tracing::debug!(%error, "failed to read the response body");
							},
							Disconnect::Error => {
								let error = ConnectionClosed::new(std::io::Error::other(error));
								data_sender
									.send(Err(std::io::Error::other(error)))
									.await
									.ok();
							},
						}
						break;
					},
				}
			}
		});
		let reader = StreamReader::new(ReceiverStream::new(data_receiver));

		Self {
			disconnect,
			reader,
			task,
			trailers: trailer_receiver,
		}
	}

	fn response<T, E>(
		self,
		encoding: Encoding,
		max_frame_size: u64,
	) -> BoxStream<'static, Result<ControlFlow<T, E>, E>>
	where
		E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
		T: for<'de> tangram_serialize::Deserialize<'de>
			+ Send
			+ TryFrom<Event, Error = E>
			+ 'static,
	{
		match encoding {
			Encoding::Sse => crate::sse::decode(self.reader)
				.map(|event| match attempt::<_, E>(event.map_err(body_error))? {
					ControlFlow::Break(event) => Ok(ControlFlow::Break(T::try_from(event)?)),
					ControlFlow::Continue(error) => Ok(ControlFlow::Continue(error)),
				})
				.attach(self.task)
				.boxed(),
			Encoding::Tangram => self.binary(max_frame_size, tangram_serialize::Context::default()),
		}
	}

	fn binary<T, E>(
		self,
		max_frame_size: u64,
		context: tangram_serialize::Context,
	) -> BoxStream<'static, Result<ControlFlow<T, E>, E>>
	where
		E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
		T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
	{
		let data_messages = decode_reader(self.reader, max_frame_size, context, self.disconnect)
			.map(attempt::<T, E>);
		let trailer_messages = ReceiverStream::new(self.trailers).map(move |trailers| {
			let event = Event::from_trailers(&trailers)?;
			let event = if context.deny_unknown_fields() {
				event.strict()
			} else {
				event
			};
			Err(E::try_from(event)?)
		});
		data_messages
			.chain(trailer_messages)
			.attach(self.task)
			.boxed()
	}
}

fn validate_content_type(response: &http::Response<Boxed>, expected: &str) -> Result<()> {
	let content_type = response
		.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
		.transpose()?
		.ok_or("missing content type")?;
	if content_type != expected.parse::<mime::Mime>()? {
		return Err(format!("invalid content type: {content_type}, expected {expected}").into());
	}
	Ok(())
}

/// Read a body's header, returning `None` if the server ended the body or the connection closed unexpectedly before the header.
async fn header<H, R>(
	reader: &mut R,
	max_header_length: u64,
	encoding: crate::body::encoding::Encoding,
) -> Result<Option<H>>
where
	H: deser::de::DeserializeOwned + for<'de> tangram_serialize::Deserialize<'de>,
	R: tokio::io::AsyncRead + Send + Unpin,
{
	let result = crate::body::header::get(reader, max_header_length, encoding).await;
	match result {
		Ok(header) => Ok(Some(header)),
		Err(error)
			if error.downcast_ref::<std::io::Error>().is_some_and(|error| {
				error.kind() == std::io::ErrorKind::UnexpectedEof || is_connection_closed(error)
			}) =>
		{
			tracing::debug!(%error, "failed to read the header");
			Ok(None)
		},
		Err(error) => Err(error),
	}
}

fn decode_reader<T, R>(
	reader: R,
	max_frame_size: u64,
	context: tangram_serialize::Context,
	disconnect: Disconnect,
) -> BoxStream<'static, Result<T>>
where
	R: tokio::io::AsyncRead + Send + Unpin + 'static,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let stream = stream::try_unfold(reader, move |mut reader| async move {
		let length = match reader.try_read_uvarint().await {
			Ok(Some(length)) => length,
			Ok(None) => return Ok(None),
			Err(error)
				if matches!(disconnect, Disconnect::End)
					&& error.kind() == std::io::ErrorKind::UnexpectedEof =>
			{
				return Ok(None);
			},
			Err(error) => return Err(body_error(error)),
		};
		if length > max_frame_size {
			return Err(
				format!("the stream frame is too large ({length} > {max_frame_size})").into(),
			);
		}
		let mut bytes = vec![0; usize::try_from(length)?];
		if let Err(error) = reader.read_exact(&mut bytes).await {
			if matches!(disconnect, Disconnect::End)
				&& error.kind() == std::io::ErrorKind::UnexpectedEof
			{
				return Ok(None);
			}
			return Err(body_error(error));
		}
		let message = tangram_serialize::from_slice_with_context(&bytes, context)?;
		Ok(Some((message, reader)))
	});

	stream.boxed()
}

/// Get the outcome of a read of a body, which continues if the connection closed unexpectedly.
fn attempt<T, E>(result: Result<T>) -> Result<ControlFlow<T, E>, E>
where
	E: From<Error>,
{
	match result {
		Ok(value) => Ok(ControlFlow::Break(value)),
		Err(error) if error.is::<ConnectionClosed>() => Ok(ControlFlow::Continue(error.into())),
		Err(error) => Err(error.into()),
	}
}

/// Get the error of a failure to read a response body, which is a `ConnectionClosed` error if the connection closed unexpectedly or the body ended in the middle of a message.
fn body_error(error: std::io::Error) -> Error {
	if is_connection_closed(&error) {
		return error.into_inner().unwrap();
	}
	if error.kind() == std::io::ErrorKind::UnexpectedEof {
		return ConnectionClosed::new(error).into();
	}
	error.into()
}

fn is_connection_closed(error: &std::io::Error) -> bool {
	error
		.get_ref()
		.is_some_and(<dyn std::error::Error + Send + Sync>::is::<ConnectionClosed>)
}
