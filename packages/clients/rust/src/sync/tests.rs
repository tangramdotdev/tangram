use {super::*, serde_json::json};

#[test]
fn json_preserves_binary_node_data() {
	let bytes = Bytes::from_static(&[0, 255, 128, 1]);
	let object = PutNodeObjectMessage {
		permissions: None,
		subject: None,
		bytes: bytes.clone(),
		id: tg::blob::Id::new(&bytes).into(),
		metadata: None,
	};
	let process = PutNodeProcessMessage {
		bytes,
		id: tg::process::Id::new(),
		metadata: None,
	};
	let messages = [
		Message::Put(PutMessage::Node(PutNodeMessage::Object(object))),
		Message::Put(PutMessage::Node(PutNodeMessage::Process(process))),
	];
	for message in messages {
		let json = serde_json::to_value(&message).unwrap();
		assert_eq!(json["value"]["value"]["value"]["bytes"], "AP+AAQ==");
		let decoded: Message = serde_json::from_value(json).unwrap();
		assert_eq!(
			tangram_serialize::to_vec(&decoded).unwrap(),
			tangram_serialize::to_vec(&message).unwrap(),
		);
	}
}

#[test]
fn json_preserves_defaults_and_variants() {
	let id = tg::blob::Id::new(b"test");
	let messages = [
		json!({ "kind": "end" }),
		json!({ "kind": "get", "value": { "kind": "end" } }),
		json!({ "kind": "put", "value": { "kind": "end" } }),
		json!({ "kind": "put", "value": { "kind": "end_roots" } }),
		json!({ "kind": "get", "value": { "kind": "node", "value": { "selector": id.to_string() } } }),
		json!({ "kind": "put", "value": { "kind": "progress", "value": {} } }),
	];
	for json in messages {
		let message: Message = serde_json::from_value(json.clone()).unwrap();
		assert_eq!(serde_json::to_value(&message).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&message).unwrap();
		let decoded: Message = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(serde_json::to_value(decoded).unwrap(), json);
	}
}

#[test]
fn sse_preserves_messages_and_errors() {
	let messages = [
		Message::End,
		Message::Get(GetMessage::End),
		Message::Put(PutMessage::End),
		Message::Put(PutMessage::EndRoots),
	];
	for message in messages {
		let bytes = tangram_serialize::to_vec(&message).unwrap();
		let event = tangram_http::sse::Event::try_from(message).unwrap();
		let decoded = Message::try_from(event).unwrap();
		assert_eq!(tangram_serialize::to_vec(&decoded).unwrap(), bytes);
	}
	let error = tg::error!("the sync failed");
	let event = tangram_http::sse::Event::try_from(error).unwrap();
	assert!(Message::try_from(event).is_err());
}

#[test]
fn process_sync_ids_are_derived_from_the_process() {
	let process = tg::process::Id::new();
	let command = tg::sync::Id::with_process(&process, tg::sync::join::Kind::Command);
	let outcome = tg::sync::Id::with_process(&process, tg::sync::join::Kind::Outcome);
	assert_eq!(
		command,
		tg::sync::Id::with_process(&process, tg::sync::join::Kind::Command)
	);
	assert_eq!(
		outcome,
		tg::sync::Id::with_process(&process, tg::sync::join::Kind::Outcome)
	);
	assert_ne!(command, outcome);
	let other = tg::process::Id::new();
	assert_ne!(
		command,
		tg::sync::Id::with_process(&other, tg::sync::join::Kind::Command)
	);
	assert_ne!(
		outcome,
		tg::sync::Id::with_process(&other, tg::sync::join::Kind::Outcome)
	);
}

#[test]
fn get_and_put_accept_bare_roots_and_preserve_explicit_goals() {
	let id = tg::blob::Id::new(b"example");
	let mut arg: Arg =
		serde_json::from_value(json!({"get": "foo,bar", "put": id.to_string()})).unwrap();
	assert_eq!(arg.get.len(), 2);
	assert_eq!(arg.put[0].node, tg::Id::from(id));
	assert_eq!(
		arg.get[0].availability,
		tg::Availability::Process(tg::process::Availability::default())
	);
	assert_eq!(
		arg.put[0].availability,
		tg::Availability::Object(tg::object::Availability { subtree: true })
	);
	assert!(arg.put[0].principal.is_none());

	arg.put[0].availability = tg::Availability::Object(tg::object::Availability::default());
	arg.put[0].principal = Some(tg::Principal::Root);
	let value = serde_json::to_value(&arg).unwrap();
	let decoded: Arg = serde_json::from_value(value).unwrap();
	assert_eq!(decoded.put[0].availability, arg.put[0].availability);
	assert_eq!(decoded.put[0].principal, Some(tg::Principal::Root));
}

#[test]
fn process_roots_default_to_the_node_and_preserve_mixed_goals() {
	let id = tg::process::Id::new();
	let mut arg: Arg =
		serde_json::from_value(json!({"get":id.to_string(),"put":id.to_string()})).unwrap();
	let default = tg::Availability::Process(tg::process::Availability::default());
	assert_eq!(arg.get[0].availability, default);
	assert_eq!(arg.put[0].availability, default);
	let goal = tg::process::Availability {
		node_output_objects: true,
		subtree_log_objects: true,
		..Default::default()
	};
	arg.get[0].availability = tg::Availability::Process(goal);
	let bytes = tangram_serialize::to_vec(&arg).unwrap();
	let decoded: Arg = tangram_serialize::from_slice(&bytes).unwrap();
	assert_eq!(decoded.get[0].availability, arg.get[0].availability);
	assert_eq!(decoded.put[0].availability, default);
	let json = serde_json::to_value(&arg).unwrap();
	let decoded: Arg = serde_json::from_value(json).unwrap();
	assert_eq!(decoded.get[0].availability, arg.get[0].availability);
	assert_eq!(decoded.put[0].availability, default);
}
