use {
	crate::prelude::*,
	bytes::Bytes,
	futures::{StreamExt as _, TryStreamExt as _},
	std::ops::ControlFlow,
	tangram_http::{
		body::Boxed,
		frame::{decode, decode_with_header, encode},
	},
};

const CONTENT_TYPE: &str = "application/vnd.tangram.test";

fn response(body: Boxed) -> http::Response<Boxed> {
	http::Response::builder()
		.header(http::header::CONTENT_TYPE, CONTENT_TYPE)
		.body(body)
		.unwrap()
}

#[tokio::test]
async fn binary_decoders_reject_missing_or_unexpected_content_types_before_reading() {
	for content_type in [
		None,
		Some("text/event-stream"),
		Some("application/vnd.tangram.other"),
	] {
		let response = || {
			let mut builder = http::Response::builder();
			if let Some(value) = content_type {
				builder = builder.header(http::header::CONTENT_TYPE, value);
			}
			builder.body(Boxed::empty()).unwrap()
		};
		assert!(decode::<u64, tg::Error>(response(), CONTENT_TYPE, 1024).is_err());
		assert!(
			decode_with_header::<u64, u64, tg::Error>(response(), CONTENT_TYPE, 1024, 1024)
				.await
				.is_err()
		);
	}
}

#[tokio::test]
async fn decode_with_header_preserves_error_trailers() {
	let stream =
		futures::stream::iter([Ok(7_u64), Err(tg::error!("the test stream failed"))]).boxed();
	let body = encode(stream, 1024);
	let body = tangram_http::body::header::set(
		body,
		&42_u64,
		tangram_http::body::encoding::Encoding::Tangram,
	)
	.unwrap();
	let (header, mut stream) =
		decode_with_header::<u64, u64, tg::Error>(response(body), CONTENT_TYPE, 1_048_576, 1024)
			.await
			.unwrap()
			.unwrap();

	assert_eq!(header, 42);
	assert!(matches!(
		stream.try_next().await.unwrap(),
		Some(ControlFlow::Break(7))
	));
	assert!(stream.try_next().await.is_err());
}

#[tokio::test]
async fn decode_continues_after_a_connection_closes() {
	for tail in [
		Bytes::new(),
		Bytes::from_static(&[0x80]),
		Bytes::from_static(&[0x10, 0]),
	] {
		let bytes = tangram_serialize::to_vec(&7_u64).unwrap();
		let mut frame = vec![u8::try_from(bytes.len()).unwrap()];
		frame.extend(bytes);
		let error = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
		let stream = futures::stream::iter([Ok(Bytes::from(frame)), Ok(tail), Err(error)]);
		let body = Boxed::with_data_stream(stream);
		let mut stream = decode::<u64, tg::Error>(response(body), CONTENT_TYPE, 1024).unwrap();

		assert!(matches!(
			stream.try_next().await.unwrap(),
			Some(ControlFlow::Break(7))
		));
		assert!(matches!(
			stream.try_next().await.unwrap(),
			Some(ControlFlow::Continue(_))
		));
	}
}

#[tokio::test]
async fn decode_with_header_ends_before_the_header() {
	let error = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
	let stream = futures::stream::iter([Ok(Bytes::from_static(&[0x10])), Err(error)]);
	let body = Boxed::with_data_stream(stream);
	let output =
		decode_with_header::<u64, u64, tg::Error>(response(body), CONTENT_TYPE, 1_048_576, 1024)
			.await
			.unwrap();

	assert!(output.is_none());
}

#[tokio::test]
async fn errors_round_trip_through_events_and_trailers() {
	use tangram_http::{frame::Encoding, response::Ext as _};

	for error in [
		tg::error!("the stream failed"),
		tg::Error::with_id(tg::error::Id::new(b"error")),
	] {
		for encoding in [Encoding::Sse, Encoding::Tangram] {
			let stream =
				futures::stream::iter([Err::<tg::sync::Message, _>(error.clone())]).boxed();
			let body = encoding.encode(stream, 1024);
			let decoded = match encoding {
				Encoding::Sse => {
					let response = http::Response::new(body);
					let events = response.sse();
					futures::pin_mut!(events);
					let event = events.try_next().await.unwrap().unwrap();
					tg::sync::Message::try_from(event).unwrap_err()
				},
				Encoding::Tangram => {
					let mut messages =
						decode::<tg::sync::Message, tg::Error>(response(body), CONTENT_TYPE, 1024)
							.unwrap();
					messages.try_next().await.unwrap_err()
				},
			};
			assert_eq!(decoded.id(), error.id());
			assert_eq!(decoded.state().stored(), error.state().stored());
		}
	}
}

#[tokio::test]
async fn binary_unknown_fields_follow_the_receiver() {
	use {
		tangram_http::frame::Encoding,
		tg::process::attach::{ClientMessage, ServerMessage},
	};

	#[derive(tangram_serialize::Serialize)]
	enum Message {
		#[tangram_serialize(id = 0)]
		Ack(Ack),
	}

	#[derive(tangram_serialize::Serialize)]
	struct Ack {
		#[tangram_serialize(id = 1)]
		future: bool,

		#[tangram_serialize(id = 0)]
		id: u64,
	}

	let body = || {
		let ack = Ack {
			future: true,
			id: 42,
		};
		let messages = futures::stream::iter([Ok::<_, tg::Error>(Message::Ack(ack))]);
		encode(messages.boxed(), 1024)
	};
	let request = http::Request::new(body());
	let mut input = Encoding::Tangram.decode::<ClientMessage, tg::Error>(request, 1024);
	let error = input.try_next().await.unwrap_err();
	assert!(error.to_string().contains("unknown field ID 1"));
	let mut output =
		decode::<ServerMessage, tg::Error>(response(body()), CONTENT_TYPE, 1024).unwrap();
	assert!(
		matches!(output.try_next().await.unwrap(), Some(ControlFlow::Break(ServerMessage::Ack(ack))) if ack.id == 42)
	);
}

#[tokio::test]
async fn a_server_request_accepts_new_binary_fields() {
	use tg::process::control::{GetServerRequestArg, ServerMessage, ServerRequestArg};

	#[derive(tangram_serialize::Serialize)]
	enum Message {
		#[tangram_serialize(id = 0)]
		Request(Request),
	}

	#[derive(tangram_serialize::Serialize)]
	struct Request {
		#[tangram_serialize(id = 2)]
		arg: ServerRequestArg,

		#[tangram_serialize(id = 3)]
		future: bool,

		#[tangram_serialize(id = 0)]
		id: String,
	}

	let request = Request {
		arg: ServerRequestArg::Get(GetServerRequestArg {}),
		future: true,
		id: "request".into(),
	};
	let messages = futures::stream::iter([Ok::<_, tg::Error>(Message::Request(request))]);
	let body = encode(messages.boxed(), 1024);
	let mut stream =
		decode::<ServerMessage, tg::Error>(response(body), CONTENT_TYPE, 1024).unwrap();
	assert!(
		matches!(stream.try_next().await.unwrap(), Some(ControlFlow::Break(ServerMessage::Request(request))) if request.id == "request")
	);
}

#[tokio::test]
async fn progress_streams_preserve_headers_outputs_and_errors() {
	use {tangram_http::frame::Encoding, tg::progress::Event};

	for accept in [
		mime::TEXT_EVENT_STREAM,
		tg::push::TANGRAM_CONTENT_TYPE.parse().unwrap(),
	] {
		let encoding =
			Encoding::from_accept(Some(&accept), tg::push::TANGRAM_CONTENT_TYPE).unwrap();
		let id = tg::Id::from(tg::process::Id::new());
		let header = tg::push::Header {
			nodes: vec![id.clone()],
		};
		let output = tg::push::Output {
			nodes: vec![id.clone()],
			..Default::default()
		};
		let stream = futures::stream::iter([
			Ok(Event::Output(output)),
			Err(tg::error!("the transfer failed")),
		]);
		let body = encoding.encode(stream.boxed(), 1024);
		let body =
			tangram_http::body::header::set(body, &header, encoding.serialization()).unwrap();
		let content_type = encoding.content_type(tg::push::TANGRAM_CONTENT_TYPE);
		assert_eq!(content_type, accept);
		let response = http::Response::builder()
			.header(http::header::CONTENT_TYPE, content_type.to_string())
			.body(body)
			.unwrap();
		let encoding = Encoding::from_response(&response, tg::push::TANGRAM_CONTENT_TYPE).unwrap();
		let (header, mut stream) = encoding
			.decode_response_with_header::<Event<tg::push::Output>, tg::push::Header, tg::Error>(
				response, 1024, 1024,
			)
			.await
			.unwrap();

		assert_eq!(header.nodes, std::slice::from_ref(&id));
		let Some(ControlFlow::Break(Event::Output(output))) = stream.try_next().await.unwrap()
		else {
			panic!("expected an output");
		};
		assert_eq!(output.nodes, [id]);
		assert!(
			stream
				.try_next()
				.await
				.unwrap_err()
				.to_string()
				.contains("the transfer failed")
		);
		assert!(stream.try_next().await.unwrap().is_none());
	}
}

#[tokio::test]
async fn truncated_frames_continue() {
	use tangram_http::frame::Encoding;

	for tail in [
		Bytes::new(),
		Bytes::from_static(&[0x80]),
		Bytes::from_static(&[0x10, 0]),
	] {
		let result = if tail.is_empty() {
			Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
		} else {
			Ok(tail)
		};
		let body = Boxed::with_data_stream(futures::stream::iter([result]));
		let mut stream = Encoding::Tangram
			.decode_response::<tg::process::status::Event, tg::Error>(
				http::Response::new(body),
				1024,
			);
		assert!(matches!(
			stream.try_next().await.unwrap(),
			Some(ControlFlow::Continue(_))
		));
	}
}

#[tokio::test]
async fn response_streams_continue_after_a_disconnect_or_an_explicit_unavailable_error() {
	use tangram_http::frame::Encoding;

	for encoding in [Encoding::Sse, Encoding::Tangram] {
		let error = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
		let body = Boxed::with_data_stream(futures::stream::iter([Err::<Bytes, _>(error)]));
		let response = http::Response::new(body);
		let mut stream =
			encoding.decode_response::<tg::process::wait::Event, tg::Error>(response, 1024);
		assert!(matches!(
			stream.try_next().await.unwrap(),
			Some(ControlFlow::Continue(_))
		));

		let error = tg::error!(unavailable, "the test stream failed");
		let source = error.clone();
		let wrapped = tg::error!(!source, "the operation failed");
		for (error, retry) in [
			(error, true),
			(wrapped, false),
			(tg::error!(unauthorized, "denied"), false),
		] {
			let messages = futures::stream::iter([Err::<tg::process::wait::Event, _>(error)]);
			let response = http::Response::new(encoding.encode(messages.boxed(), 1024));
			let stream =
				encoding.decode_response::<tg::process::wait::Event, tg::Error>(response, 1024);
			let mut stream = crate::http::response_items(stream);
			let item = stream.next().await.unwrap();
			if retry {
				assert!(matches!(item, Ok(ControlFlow::Continue(_))));
			} else {
				assert!(item.is_err());
			}
		}
	}
}

#[test]
fn response_streams_require_the_expected_content_type() {
	use tangram_http::frame::Encoding;

	let response = http::Response::new(Boxed::empty());
	assert!(Encoding::from_response(&response, tg::push::TANGRAM_CONTENT_TYPE).is_err());
	let response = http::Response::builder()
		.header(http::header::CONTENT_TYPE, tg::pull::TANGRAM_CONTENT_TYPE)
		.body(Boxed::empty())
		.unwrap();
	assert!(Encoding::from_response(&response, tg::push::TANGRAM_CONTENT_TYPE).is_err());
}

#[test]
fn missing_and_wildcard_accept_prefer_binary_streams() {
	use tangram_http::frame::Encoding;

	for accept in [None, Some(mime::STAR_STAR)] {
		let encoding =
			Encoding::from_accept(accept.as_ref(), tg::push::TANGRAM_CONTENT_TYPE).unwrap();
		assert!(matches!(encoding, Encoding::Tangram));
	}
}
