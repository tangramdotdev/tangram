use {
	crate::prelude::*,
	bytes::Bytes,
	futures::{StreamExt as _, TryStreamExt as _},
	tangram_http::{
		body::Boxed,
		frame::{decode, decode_with_header, encode},
	},
};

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
	let (header, mut stream) = decode_with_header::<u64, u64, tg::Error>(body, 1_048_576, 1024)
		.await
		.unwrap()
		.unwrap();

	assert_eq!(header, 42);
	assert_eq!(stream.try_next().await.unwrap(), Some(7));
	assert!(stream.try_next().await.is_err());
}

#[tokio::test]
async fn decode_transport_failure_ends_the_attempt() {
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
		let mut stream = decode::<u64, tg::Error>(body, 1024);

		assert_eq!(stream.try_next().await.unwrap(), Some(7));
		assert_eq!(stream.try_next().await.unwrap(), None);
	}
}

#[tokio::test]
async fn decode_with_header_ends_before_the_header() {
	let error = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
	let stream = futures::stream::iter([Ok(Bytes::from_static(&[0x10])), Err(error)]);
	let body = Boxed::with_data_stream(stream);
	let output = decode_with_header::<u64, u64, tg::Error>(body, 1_048_576, 1024)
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
					let mut messages = decode::<tg::sync::Message, tg::Error>(body, 1024);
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
	let mut output = decode::<ServerMessage, tg::Error>(body(), 1024);
	assert!(
		matches!(output.try_next().await.unwrap(), Some(ServerMessage::Ack(ack)) if ack.id == 42)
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
	let mut stream = decode::<ServerMessage, tg::Error>(body, 1024);
	assert!(
		matches!(stream.try_next().await.unwrap(), Some(ServerMessage::Request(request)) if request.id == "request")
	);
}
