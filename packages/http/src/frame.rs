use {
	crate::{
		Error, Result,
		body::{BodyStream, Boxed},
		request::Ext as _,
		sse::Event,
	},
	bytes::Bytes,
	futures::{
		StreamExt as _, TryStreamExt as _,
		stream::{self, BoxStream},
	},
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

pub fn decode<T, E>(body: Boxed, max_frame_size: u64) -> BoxStream<'static, Result<T, E>>
where
	E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let (reader, trailer_receiver, task) = split_body(body);
	decode_reader_with_trailers(
		reader,
		trailer_receiver,
		task,
		max_frame_size,
		tangram_serialize::Context::default(),
		false,
	)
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

/// Decode a body's header and messages, returning `None` if the body ended before its header, which happens when the connection is lost.
pub async fn decode_with_header<T, H, E>(
	body: Boxed,
	max_header_length: u64,
	max_frame_size: u64,
) -> Result<Option<(H, BoxStream<'static, Result<T, E>>)>>
where
	E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
	H: deser::de::DeserializeOwned + for<'de> tangram_serialize::Deserialize<'de>,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let (mut reader, trailer_receiver, task) = split_body(body);
	let Some(header) = header(
		&mut reader,
		max_header_length,
		crate::body::encoding::Encoding::Tangram,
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
		false,
	);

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
		self.decode_with_context(
			request,
			max_frame_size,
			tangram_serialize::Context::default(),
		)
	}

	pub fn decode_with_context<T, E>(
		self,
		request: http::Request<Boxed>,
		max_frame_size: u64,
		context: tangram_serialize::Context,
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
				let (reader, trailer_receiver, task) = split_body(request.into_body());
				decode_reader_with_trailers(
					reader,
					trailer_receiver,
					task,
					max_frame_size,
					context,
					true,
				)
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
			if error
				.downcast_ref::<std::io::Error>()
				.is_some_and(|error| error.kind() == std::io::ErrorKind::UnexpectedEof) =>
		{
			Ok(None)
		},
		Err(error) => Err(error),
	}
}

fn decode_reader<T, R>(
	reader: R,
	max_frame_size: u64,
	context: tangram_serialize::Context,
) -> BoxStream<'static, Result<T>>
where
	R: tokio::io::AsyncRead + Send + Unpin + 'static,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let stream = stream::try_unfold(reader, move |mut reader| async move {
		let length = match reader.try_read_uvarint().await {
			Ok(Some(length)) => length,
			Ok(None) => return Ok(None),
			Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
			Err(error) => return Err(error.into()),
		};
		if length > max_frame_size {
			return Err(
				format!("the stream frame is too large ({length} > {max_frame_size})").into(),
			);
		}
		let mut bytes = vec![0; usize::try_from(length)?];
		if let Err(error) = reader.read_exact(&mut bytes).await {
			if error.kind() == std::io::ErrorKind::UnexpectedEof {
				return Ok(None);
			}
			return Err(error.into());
		}
		let message = tangram_serialize::from_slice_with_context(&bytes, context)?;
		Ok(Some((message, reader)))
	});

	stream.boxed()
}

fn decode_reader_with_trailers<T, R, E>(
	reader: R,
	trailer_receiver: tokio::sync::mpsc::Receiver<http::HeaderMap>,
	task: Task<()>,
	max_frame_size: u64,
	context: tangram_serialize::Context,
	strict: bool,
) -> BoxStream<'static, Result<T, E>>
where
	E: From<Error> + TryFrom<Event, Error = E> + Send + 'static,
	R: tokio::io::AsyncRead + Send + Unpin + 'static,
	T: for<'de> tangram_serialize::Deserialize<'de> + Send + 'static,
{
	let data_messages = decode_reader(reader, max_frame_size, context).err_into();
	let trailer_messages = ReceiverStream::new(trailer_receiver).map(move |trailers| {
		let event = Event::from_trailers(&trailers)?;
		let event = if strict { event.strict() } else { event };
		Err(E::try_from(event)?)
	});
	data_messages.chain(trailer_messages).attach(task).boxed()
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
