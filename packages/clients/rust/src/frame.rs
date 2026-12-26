use {
	crate::prelude::*,
	bytes::Bytes,
	futures::{
		StreamExt as _, TryStreamExt as _, future,
		stream::{self, BoxStream},
	},
	tangram_futures::{read::Ext as _, stream::Ext as _, task::Task, write::Ext as _},
	tangram_http::{
		body::{BodyStream, Boxed},
		request::Ext as _,
	},
	tokio::io::{AsyncReadExt as _, AsyncWriteExt as _},
	tokio_stream::wrappers::ReceiverStream,
	tokio_util::io::StreamReader,
};

#[cfg(test)]
mod tests;

/// The encoding of a stream of messages in an HTTP body.
#[derive(Clone, Copy)]
pub enum Encoding {
	Sse,
	Tangram,
}

#[must_use]
pub fn encode<T>(stream: BoxStream<'static, tg::Result<T>>, max_frame_size: u64) -> Boxed
where
	T: Send + tangram_serialize::Serialize + 'static,
{
	let stream = stream.then(move |result| async move {
		let frame = match result {
			Ok(message) => {
				let message = tangram_serialize::to_vec(&message)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				let message_length = message.len();
				let length = u64::try_from(message_length).map_err(
					|error| tg::error!(!error, length = %message_length, "the frame length is out of range"),
				)?;
				if length > max_frame_size {
					return Err(tg::error!(
						length = %length,
						max = %max_frame_size,
						"the frame is too large"
					));
				}
				let mut bytes = Vec::with_capacity(9 + message.len());
				bytes.write_uvarint(length).await.unwrap();
				bytes.write_all(&message).await.unwrap();
				hyper::body::Frame::data(bytes.into())
			},
			Err(error) => {
				let mut trailers = http::HeaderMap::new();
				trailers.insert("x-tg-event", http::HeaderValue::from_static("error"));
				let json = deser_json::to_string(&error.to_data_or_id()).unwrap();
				trailers.insert("x-tg-data", http::HeaderValue::from_str(&json).unwrap());
				hyper::body::Frame::trailers(trailers)
			},
		};
		Ok::<_, tg::Error>(frame)
	});

	Boxed::with_stream(stream)
}

pub fn decode<T>(body: Boxed, max_frame_size: u64) -> BoxStream<'static, tg::Result<T>>
where
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let (reader, trailer_receiver, task) = split_body(body);

	decode_reader_with_trailers(
		reader,
		trailer_receiver,
		task,
		max_frame_size,
		tangram_serialize::Context::default(),
	)
}

/// Decode a body's header and messages, returning `None` if the body ended before its header, which happens when the connection is lost.
pub async fn decode_with_header<T, H>(
	body: Boxed,
	max_header_length: u64,
	max_frame_size: u64,
) -> tg::Result<Option<(H, BoxStream<'static, tg::Result<T>>)>>
where
	H: deser::de::DeserializeOwned + for<'de> tangram_serialize::Deserialize<'de>,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let (mut reader, trailer_receiver, task) = split_body(body);
	let Some(header) = header(
		&mut reader,
		max_header_length,
		tangram_http::body::encoding::Encoding::Tangram,
	)
	.await?
	else {
		return Ok(None);
	};
	let stream = decode_reader_with_trailers(
		reader,
		trailer_receiver,
		task,
		max_frame_size,
		tangram_serialize::Context::default(),
	);

	Ok(Some((header, stream)))
}

impl Encoding {
	pub fn from_accept(value: Option<&mime::Mime>, tangram_content_type: &str) -> tg::Result<Self> {
		let Some(value) = value else {
			return Ok(Self::Tangram);
		};
		if value.type_() == mime::STAR && value.subtype() == mime::STAR {
			return Ok(Self::Tangram);
		}
		Self::from_content_type(value, tangram_content_type)
			.map_err(|_| tg::error!(accept = %value, "invalid accept type"))
	}

	pub fn from_content_type(value: &mime::Mime, tangram_content_type: &str) -> tg::Result<Self> {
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

		Err(tg::error!(content_type = %value, "invalid content type"))
	}

	#[must_use]
	pub fn content_type(self, tangram_content_type: &str) -> mime::Mime {
		match self {
			Self::Sse => mime::TEXT_EVENT_STREAM,
			Self::Tangram => tangram_content_type.parse().unwrap(),
		}
	}

	#[must_use]
	pub fn serialization(self) -> tangram_http::body::encoding::Encoding {
		match self {
			Self::Sse => tangram_http::body::encoding::Encoding::Json,
			Self::Tangram => tangram_http::body::encoding::Encoding::Tangram,
		}
	}

	pub fn decode<T>(
		self,
		request: http::Request<Boxed>,
		max_frame_size: u64,
	) -> BoxStream<'static, tg::Result<T>>
	where
		T: for<'de> tangram_serialize::Deserialize<'de>
			+ Send
			+ TryFrom<tangram_http::sse::Event, Error = tg::Error>
			+ 'static,
	{
		self.decode_with_context(
			request,
			max_frame_size,
			tangram_serialize::Context::default(),
		)
	}

	pub fn decode_with_context<T>(
		self,
		request: http::Request<Boxed>,
		max_frame_size: u64,
		context: tangram_serialize::Context,
	) -> BoxStream<'static, tg::Result<T>>
	where
		T: for<'de> tangram_serialize::Deserialize<'de>
			+ Send
			+ TryFrom<tangram_http::sse::Event, Error = tg::Error>
			+ 'static,
	{
		match self {
			Self::Sse => request
				.sse()
				.map_err(|error| tg::error!(!error, "failed to read the message"))
				.and_then(|event| {
					// Fail with the error that an error event carries.
					let result = if event.event.as_deref() == Some("error") {
						match tg::Error::try_from(event) {
							Ok(error) | Err(error) => Err(error),
						}
					} else {
						event.try_into()
					};
					future::ready(result)
				})
				.boxed(),
			Self::Tangram => {
				let (reader, trailer_receiver, task) = split_body(request.into_body());
				decode_reader_with_trailers(reader, trailer_receiver, task, max_frame_size, context)
			},
		}
	}

	#[must_use]
	pub fn encode<T>(self, stream: BoxStream<'static, tg::Result<T>>, max_frame_size: u64) -> Boxed
	where
		T: Send + tangram_serialize::Serialize + 'static,
		tangram_http::sse::Event: TryFrom<T, Error = tg::Error>,
	{
		match self {
			Self::Sse => {
				let stream = stream.map(|result| match result {
					Ok(message) => message.try_into(),
					Err(error) => error.try_into(),
				});

				Boxed::with_sse_stream(stream)
			},
			Self::Tangram => self::encode(stream, max_frame_size),
		}
	}
}

/// Read a body's header, returning `None` if the body ended before its header, which happens when the connection is lost.
async fn header<H, R>(
	reader: &mut R,
	max_header_length: u64,
	encoding: tangram_http::body::encoding::Encoding,
) -> tg::Result<Option<H>>
where
	H: deser::de::DeserializeOwned + for<'de> tangram_serialize::Deserialize<'de>,
	R: tokio::io::AsyncRead + Send + Unpin,
{
	let result = tangram_http::body::header::get(reader, max_header_length, encoding).await;
	match result {
		Ok(header) => Ok(Some(header)),
		Err(error)
			if error
				.downcast_ref::<std::io::Error>()
				.is_some_and(|error| error.kind() == std::io::ErrorKind::UnexpectedEof) =>
		{
			Ok(None)
		},
		Err(error) => Err(tg::error!(!error, "failed to deserialize the header")),
	}
}

fn decode_reader<T, R>(
	reader: R,
	max_frame_size: u64,
	context: tangram_serialize::Context,
) -> BoxStream<'static, tg::Result<T>>
where
	R: tokio::io::AsyncRead + Send + Unpin + 'static,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let stream = stream::try_unfold(reader, move |mut reader| async move {
		let length = match reader.try_read_uvarint().await {
			Ok(Some(length)) => length,
			Ok(None) => return Ok(None),
			Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
			Err(error) => {
				return Err(tg::error!(!error, "failed to read the stream frame length"));
			},
		};
		if length > max_frame_size {
			return Err(tg::error!(
				length = %length,
				max = %max_frame_size,
				"stream frame too large"
			));
		}
		let length = usize::try_from(length).map_err(
			|error| tg::error!(!error, length = %length, "stream frame length out of range"),
		)?;
		let mut bytes = vec![0; length];
		if let Err(error) = reader.read_exact(&mut bytes).await {
			if error.kind() == std::io::ErrorKind::UnexpectedEof {
				return Ok(None);
			}
			return Err(tg::error!(!error, "failed to read the stream message"));
		}
		let message = tangram_serialize::from_slice_with_context(&bytes, context)
			.map_err(|error| tg::error!(!error, "failed to deserialize the stream message"))?;

		Ok(Some((message, reader)))
	});

	stream.boxed()
}

fn decode_reader_with_trailers<T, R>(
	reader: R,
	trailer_receiver: tokio::sync::mpsc::Receiver<http::HeaderMap>,
	task: Task<()>,
	max_frame_size: u64,
	context: tangram_serialize::Context,
) -> BoxStream<'static, tg::Result<T>>
where
	R: tokio::io::AsyncRead + Send + Unpin + 'static,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let data_messages = decode_reader(reader, max_frame_size, context);
	let trailer_messages = ReceiverStream::new(trailer_receiver).then(|trailers| async move {
		let event = trailers
			.get("x-tg-event")
			.ok_or_else(|| tg::error!("missing event"))?
			.to_str()
			.map_err(|error| tg::error!(!error, "invalid event"))?;
		if event != "error" {
			return Err(tg::error!("invalid event"));
		}
		let data = trailers
			.get("x-tg-data")
			.ok_or_else(|| tg::error!("missing data"))?
			.to_str()
			.map_err(|error| tg::error!(!error, "invalid data"))?;
		let data = deser_json::from_str::<tg::Either<tg::error::Data, tg::error::Id>>(data)
			.map_err(|error| tg::error!(!error, "failed to deserialize the header value"))?;
		let error = match data {
			tg::Either::Left(data) => tg::Error::try_from(data)?,
			tg::Either::Right(id) => tg::Error::with_id(id),
		};

		Err(error)
	});
	let stream = data_messages.chain(trailer_messages).attach(task);

	stream.boxed()
}

/// Split a body into a reader of its data and a receiver of its trailers, ending the reader when the body fails, because a lost connection ends the attempt and the caller reconnects.
fn split_body(
	body: Boxed,
) -> (
	impl tokio::io::AsyncRead + Send + Unpin + 'static,
	tokio::sync::mpsc::Receiver<http::HeaderMap>,
	Task<()>,
) {
	let mut stream = BodyStream::new(body);
	let (data_sender, data_receiver) = tokio::sync::mpsc::channel::<Bytes>(1);
	let (trailer_sender, trailer_receiver) = tokio::sync::mpsc::channel(1);
	let task = Task::spawn(|_| async move {
		while let Some(result) = stream.next().await {
			match result {
				Ok(frame) if frame.is_data() => {
					let data = frame.into_data().unwrap();
					if data_sender.send(data).await.is_err() {
						break;
					}
				},
				Ok(frame) if frame.is_trailers() => {
					let trailers = frame.into_trailers().unwrap();
					trailer_sender.send(trailers).await.ok();
				},
				Ok(_) => unreachable!(),
				Err(error) => {
					// Only the protocol end handshake completes the operation, so a lost transport ends this attempt and lets the caller reconnect.
					tracing::debug!(%error, "failed to read the response body");
					break;
				},
			}
		}
	});
	let reader = StreamReader::new(ReceiverStream::new(data_receiver).map(Ok::<_, std::io::Error>));

	(reader, trailer_receiver, task)
}
