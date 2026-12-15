use super::*;

#[test]
fn optional_sandbox_roundtrips() {
	for sandbox in [None, Some(tg::sandbox::Id::new())] {
		let value = serde_json::json!({
			"command": tg::command::Id::new(b"command"),
			"created_at": 0,
			"host": "test",
			"sandbox": sandbox,
			"status": "finished",
		});
		let data: Data = serde_json::from_value(value).unwrap();
		let json = serde_json::to_value(&data).unwrap();
		assert_eq!(json.get("sandbox").is_some(), sandbox.is_some());
		let parsed: Data = serde_json::from_value(json.clone()).unwrap();
		assert_eq!(parsed.sandbox, sandbox);
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(parsed.sandbox, sandbox);
		assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
		let state = tg::process::State::try_from(data).unwrap();
		assert_eq!(state.sandbox, sandbox);
	}
}

#[test]
fn outcome_referents_roundtrip() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let sync = sync_token(&key);
	let tokens = tg::authorization::Tokens::with_authorization([sync]);
	let file = tg::object::Id::from(tg::file::Id::new(b"file"));
	let value = tg::value::Data::Array(vec![
		tg::value::Data::Object(tg::Referent::with_node(file.clone())),
		tg::value::Data::Object(tg::Referent::with_node(file.clone())),
	]);
	for error in [
		tg::Either::Left(Box::default()),
		tg::Either::Right(tg::error::Id::new(b"error")),
	] {
		let mut data = process_data();
		data.error = Some(tg::Referent::with_node_and_tokens(error, tokens.clone()));
		data.output = Some(tg::Referent::with_node_and_tokens(
			value.clone(),
			tokens.clone(),
		));
		let json = serde_json::to_value(&data).unwrap();
		let parsed: Data = serde_json::from_value(json.clone()).unwrap();
		assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
		assert_eq!(parsed.output.unwrap().options.tokens, tokens);
		assert_eq!(parsed.error.unwrap().options.tokens, tokens);
	}
}

#[test]
fn output_with_location_and_tokens_inherits_the_outer_tokens() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let sync = sync_token(&key);
	let tokens = tg::authorization::Tokens::with_authorization([sync.clone()]);
	let files = [b"first".as_slice(), b"second".as_slice()]
		.map(|bytes| tg::object::Id::from(tg::file::Id::new(bytes)));
	let value = tg::value::Data::Array(
		files
			.iter()
			.cloned()
			.map(|file| tg::value::Data::Object(tg::Referent::with_node(file)))
			.collect(),
	);
	let mut data = process_data();
	data.output = Some(tg::Referent::with_node_and_tokens(value, tokens));
	data.error = Some(tg::Referent::with_node_and_tokens(
		tg::Either::Right(tg::error::Id::new(b"error")),
		tg::authorization::Tokens::with_authorization([sync.clone()]),
	));

	// The stored output carries the sync token once, on the outer referent.
	let mut stored = Vec::new();
	data.output
		.as_ref()
		.unwrap()
		.node
		.children_with_tokens(&mut stored);
	assert!(stored.iter().all(|object| object.options.tokens.is_empty()));

	// The expanded output carries the sync token on every object referent.
	let mut objects = Vec::new();
	data.output_with_location_and_tokens()
		.unwrap()
		.children_with_tokens(&mut objects);
	assert_eq!(objects.len(), files.len());
	for object in &objects {
		assert_eq!(
			object.options.tokens.local_authorization(),
			std::slice::from_ref(&sync)
		);
	}
	let tg::Either::Right(error) = data.error_with_location_and_tokens().unwrap() else {
		panic!("expected an error referent");
	};
	assert_eq!(error.options.tokens.local_authorization(), [sync]);
}

#[test]
fn error_with_location_and_tokens_inherits_the_outer_tokens_into_an_inline_error() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let sync = sync_token(&key);
	let source = tg::error::Data {
		source: Some(tg::Referent::with_node(tg::Either::Right(
			tg::error::Id::new(b"source"),
		))),
		..Default::default()
	};
	let mut data = process_data();
	data.error = Some(tg::Referent::with_node_and_tokens(
		tg::Either::Left(Box::new(source)),
		tg::authorization::Tokens::with_authorization([sync.clone()]),
	));
	let tg::Either::Left(error) = data.error_with_location_and_tokens().unwrap() else {
		panic!("expected an inline error");
	};
	let source = error.source.unwrap();
	assert_eq!(source.options.tokens.local_authorization(), [sync]);
}

#[test]
fn without_location_and_tokens_except_sync_keeps_only_local_sync_tokens() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let sync = sync_token(&key);
	let file = tg::object::Id::from(tg::file::Id::new(b"file"));
	let file_sync = sync_token_for(&key, file.clone().into());
	let read = object_token(&key, file.clone().into());
	let outer = tg::authorization::Tokens::with_authorization([sync.clone(), read.clone()]);
	let inner = tg::authorization::Tokens::with_authorization([file_sync.clone(), read]);
	let mut data = process_data();
	data.command.options.tokens = outer.clone();
	data.log = Some(tg::Referent::with_node_and_tokens(
		tg::blob::Id::new(b"log"),
		outer.clone(),
	));
	data.output = Some(tg::Referent::with_node_and_tokens(
		tg::value::Data::Object(tg::Referent::with_node_and_tokens(file, inner)),
		outer.clone(),
	));
	let mut remote = outer.clone();
	let remote_location = tg::Location::Remote(tg::location::Remote {
		name: "default".to_owned(),
		region: None,
	});
	remote.set(
		remote_location.clone(),
		remote.local_authorization().to_vec(),
	);
	data.error = Some(tg::Referent::with_node_and_tokens(
		tg::Either::Right(tg::error::Id::new(b"error")),
		remote,
	));

	let data = data.without_location_and_tokens_except_sync();
	assert_eq!(
		data.command.options.tokens.local_authorization(),
		std::slice::from_ref(&sync)
	);
	assert_eq!(
		data.log.unwrap().options.tokens.local_authorization(),
		std::slice::from_ref(&sync)
	);
	let error = data.error.unwrap();
	assert_eq!(
		error.options.tokens.local_authorization(),
		std::slice::from_ref(&sync)
	);
	assert!(error.options.tokens.get(&remote_location).is_none());
	let output = data.output.unwrap();
	assert_eq!(output.options.tokens.local_authorization(), [sync]);
	let mut objects = Vec::new();
	output.node.children_with_tokens(&mut objects);
	assert_eq!(objects.len(), 1);
	assert_eq!(
		objects[0].options.tokens.local_authorization(),
		std::slice::from_ref(&file_sync)
	);
}

fn process_data() -> Data {
	let value = serde_json::json!({
		"command": tg::command::Id::new(b"command"),
		"created_at": 0,
		"host": "test",
		"status": "finished",
	});
	serde_json::from_value(value).unwrap()
}

fn sync_token(key: &tg::authorization::Secret) -> tg::authorization::Token {
	sync_token_for(key, tg::file::Id::new(b"sync").into())
}

fn sync_token_for(key: &tg::authorization::Secret, resource: tg::Id) -> tg::authorization::Token {
	let body = tg::authorization::Body {
		expires_at: i64::MAX,
		permissions: vec![tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		)],
		resource,
		root: None,
		subject: Some(tg::authorization::Subject::Root),
		sync: Some(tg::sync::Id::new()),
	};
	tg::authorization::Token::sign(body, key).unwrap()
}

fn object_token(key: &tg::authorization::Secret, resource: tg::Id) -> tg::authorization::Token {
	let body = tg::authorization::Body {
		expires_at: i64::MAX,
		permissions: vec![tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		)],
		resource,
		root: None,
		subject: None,
		sync: None,
	};
	tg::authorization::Token::sign(body, key).unwrap()
}
