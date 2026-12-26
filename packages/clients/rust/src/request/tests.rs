use {crate::prelude::*, deser_value::value, tangram_http::request::Ext as _};

#[test]
fn unknown_fields_in_requests_and_responses() {
	let json = value!({"future": true});
	assert!(response::<tg::process::put::Output>(&json).is_ok());
	assert!(decode::<tg::process::get::Arg>(&json).is_err());
}

#[test]
fn nested_query_fields() {
	let query = "checkin%5Bdeterministic%5D=true";
	let arg = tangram_uri::query::from_str_strict::<tg::get::Arg>(query).unwrap();
	assert!(arg.resolve.checkin.deterministic);
	for query in ["typo=true", "checkin%5Btypo%5D=true"] {
		assert!(tangram_uri::query::from_str_strict::<tg::get::Arg>(query).is_err());
	}
	let query = "memory%5Bmax%5D=4&memory%5Btypo%5D=1";
	assert!(tangram_uri::query::from_str_strict::<tg::sandbox::create::Arg>(query).is_err());
}

#[test]
fn indexed_sync_roots() {
	let nonce = tg::Nonce::new();
	let id = tg::file::Id::new(b"file");
	for key in ["roots[0][node]", "roots%5B0%5D%5Bnode%5D"] {
		let query = format!("nonce={nonce}&{key}={id}");
		let arg = tangram_uri::query::from_str_strict::<tg::sync::Arg>(&query).unwrap();
		assert_eq!(arg.roots[0].node.to_string(), id.to_string());
		let nested = format!("{query}&roots[0][typo]=1");
		assert!(tangram_uri::query::from_str_strict::<tg::sync::Arg>(&nested).is_err());
		let invalid = format!("{query}&typo=1");
		let arg = tangram_uri::query::from_str::<tg::sync::Arg>(&invalid).unwrap();
		assert_eq!(arg.roots[0].node.to_string(), id.to_string());
		let request = http::Request::get(format!("/sync?{invalid}"))
			.body(tangram_http::body::Boxed::empty())
			.unwrap();
		assert!(request.query_params::<tg::sync::Arg>().unwrap().is_err());
	}
}

#[tokio::test]
async fn attach_request_rejects_unknown_fields() {
	let mut event = tangram_http::sse::Event {
		data: deser_json::to_string(&value!({"id":1,"arg":{"kind":"detach"}})).unwrap(),
		event: Some("request".into()),
		..Default::default()
	};
	decode_event::<tg::process::attach::ClientMessage>(event.clone())
		.await
		.unwrap();
	event.data =
		deser_json::to_string(&value!({"id":1,"arg":{"kind":"detach"},"future":1})).unwrap();
	assert!(
		decode_event::<tg::process::attach::ClientMessage>(event)
			.await
			.is_err()
	);
}

#[tokio::test]
async fn sse_unknown_fields_follow_the_receiver() {
	let ack = tangram_http::sse::Event {
		data: r#"{"id":1,"future":true}"#.into(),
		event: Some("ack".into()),
		..Default::default()
	};
	tg::process::attach::ServerMessage::try_from(ack.clone()).unwrap();
	assert!(
		decode_event::<tg::process::attach::ClientMessage>(ack)
			.await
			.is_err()
	);

	let request = tangram_http::sse::Event {
		data: r#"{"id":"1","arg":{"kind":"acquire_lease","value":{}},"future":true}"#.into(),
		event: Some("request".into()),
		..Default::default()
	};
	tg::process::control::ServerMessage::try_from(request).unwrap();

	let sync = tangram_http::sse::Event {
		data: r#"{"kind":"progress","value":{"future":true}}"#.into(),
		event: Some("put".into()),
		..Default::default()
	};
	tg::sync::Message::try_from(sync.clone()).unwrap();
	assert!(decode_event::<tg::sync::Message>(sync).await.is_err());
}

#[test]
fn flattened_fields() {
	let arg =
		tangram_uri::query::from_str_strict::<tg::get::Arg>("cached=true&metadata=true").unwrap();
	assert!(arg.resolve.cached && arg.metadata);
	let json = deser_json::to_string(&arg).unwrap();
	let value: deser_value::Value = deser_json::from_str(&json).unwrap();
	assert_eq!(value, value!({"cached":true,"metadata":true}));
	let blob = tg::blob::Id::new(b"hello");
	let arg = decode::<tg::read::Arg>(
		&value!({"blob":blob.to_string(), "length":7, "position":"end.-2"}),
	)
	.unwrap();
	assert_eq!(arg.options.length, Some(7));
	assert_eq!(arg.options.position, Some(std::io::SeekFrom::End(-2)));
	assert!(decode::<tg::read::Arg>(&value!({"blob":blob.to_string(), "lenght":7})).is_err());
}

#[test]
fn nested_spawn_fields() {
	let input = value!({"command":{"executable":{"path":"echo"}},"sandbox":{"memory":{"max":4}}});
	decode::<tg::process::spawn::Arg>(&input).unwrap();
	let paths: &[fn(&mut deser_value::Value) -> &mut deser_value::Value] = &[
		|value| &mut value["command"]["executable"],
		|value| &mut value["sandbox"],
		|value| &mut value["sandbox"]["memory"],
	];
	for path in paths {
		let mut invalid = input.clone();
		path(&mut invalid)["future"] = value!(1);
		assert!(decode::<tg::process::spawn::Arg>(&invalid).is_err());
	}
	let query = "command%5Bexecutable%5D%5Bpath%5D=echo";
	tangram_uri::query::from_str_strict::<tg::process::spawn::Arg>(query).unwrap();
	let query = format!("{query}&command%5Bexecutable%5D%5Bfuture%5D=1");
	assert!(tangram_uri::query::from_str_strict::<tg::process::spawn::Arg>(&query).is_err());
}

#[test]
fn tagged_variants() {
	for kind in ["bridge", "host", "default"] {
		let input = value!({"network":{"kind":kind}});
		decode::<tg::sandbox::create::Arg>(&input).unwrap();
		let network = value!({"kind":kind,"future":1});
		response::<tg::sandbox::Network>(&network).unwrap();
		let input = value!({"network":network});
		assert!(
			decode::<tg::sandbox::create::Arg>(&input).is_err(),
			"{kind}"
		);
	}
	let input = value!({"status":{"kind":"any","future":1}});
	assert!(decode::<tg::process::list::Arg>(&input).is_err());
}

#[test]
fn request_defaults_match_response_defaults() {
	let arg: tg::get::Arg = decode(&value!({"checkin":{}})).unwrap();
	let options: tg::checkin::Options = decode(&value!({})).unwrap();
	assert_eq!(arg.resolve.checkin, options);
	let overcommit = decode::<tg::runner::Overcommit>(&value!({})).unwrap();
	assert_eq!(overcommit, tg::runner::Overcommit::default());
}

fn decode<T: deser::de::DeserializeOwned>(value: &deser_value::Value) -> Result<T, deser::Error> {
	tangram_http::request::json().from_str(&deser_json::to_string(value)?)
}

async fn decode_event<T: tg::frame::DecodeEvent>(event: tangram_http::sse::Event) -> tg::Result<T> {
	use futures::TryStreamExt as _;
	let stream = futures::stream::iter([Ok::<_, tangram_http::Error>(event)]);
	let body = tangram_http::body::Boxed::with_sse_stream(stream);
	let request = http::Request::new(body);
	let stream = tg::frame::decode_sse(request);
	futures::pin_mut!(stream);
	Ok(stream.try_next().await?.unwrap())
}

fn response<T: deser::de::DeserializeOwned>(value: &deser_value::Value) -> Result<T, deser::Error> {
	deser_json::from_str(&deser_json::to_string(value)?)
}
