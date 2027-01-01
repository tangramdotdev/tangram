use {super::*, deser_value::value};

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
		children: None,
		id: tg::process::Id::new(),
		metadata: None,
		permissions: None,
		subject: None,
	};
	let messages = [
		Message::Put(PutMessage::Node(PutNodeMessage::Object(object))),
		Message::Put(PutMessage::Node(PutNodeMessage::Process(process))),
	];
	for message in messages {
		let json = deser_value::to_value(&message).unwrap();
		assert_eq!(json["value"]["value"]["value"]["bytes"], "AP+AAQ==");
		let decoded: Message = deser_value::from_value(&json).unwrap();
		assert_eq!(
			tangram_serialize::to_vec(&decoded).unwrap(),
			tangram_serialize::to_vec(&message).unwrap(),
		);
	}
}

#[test]
fn process_children_distinguish_unknown_from_empty() {
	let child = tg::process::data::Child {
		cached: true,
		location: None,
		process: tg::Named::new(tg::process::Id::new(), tg::Name::default()),
	};
	for children in [None, Some(Vec::new()), Some(vec![child])] {
		let message = PutNodeProcessMessage {
			bytes: Bytes::new(),
			children,
			id: tg::process::Id::new(),
			metadata: None,
			permissions: None,
			subject: None,
		};
		let json = deser_value::to_value(&message).unwrap();
		assert_eq!(json.get("children").is_some(), message.children.is_some());
		let decoded: PutNodeProcessMessage = deser_value::from_value(&json).unwrap();
		assert_eq!(deser_value::to_value(&decoded).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&message).unwrap();
		let decoded: PutNodeProcessMessage = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(deser_value::to_value(&decoded).unwrap(), json);
	}
}

#[test]
fn json_preserves_defaults_and_variants() {
	let id = tg::blob::Id::new(b"test");
	let messages = [
		value!({ "kind": "end" }),
		value!({ "kind": "get", "value": { "kind": "end" } }),
		value!({ "kind": "put", "value": { "kind": "end" } }),
		value!({ "kind": "put", "value": { "kind": "end_roots" } }),
		value!({ "kind": "get", "value": { "kind": "node", "value": { "selector": id.to_string() } } }),
		value!({ "kind": "get", "value": { "kind": "retry_object", "value": {
			"ancestors": [tg::process::Id::new().to_string()],
			"node": id.to_string()
		} } }),
		value!({ "kind": "put", "value": { "kind": "progress", "value": {} } }),
	];
	for json in messages {
		let message: Message = deser_value::from_value(&json).unwrap();
		assert_eq!(deser_value::to_value(&message).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&message).unwrap();
		let decoded: Message = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(deser_value::to_value(&decoded).unwrap(), json);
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
fn sync_requires_a_nonce_on_the_wire() {
	assert!(deser_value::from_value::<Arg>(&value!({})).is_err());
	let arg = Arg::default();
	let value = deser_value::to_value(&arg).unwrap();
	assert_eq!(value["nonce"], arg.nonce.to_string());
}

#[test]
fn get_and_put_accept_bare_roots_and_preserve_explicit_goals() {
	let id = tg::blob::Id::new(b"example");
	let mut arg: Arg = deser_value::from_value(
		&value!({"nonce": tg::Nonce::new().to_string(), "get": "foo,bar", "put": id.to_string()}),
	)
	.unwrap();
	assert_eq!(arg.get.len(), 2);
	assert_eq!(arg.put[0].node.node, tg::Id::from(id));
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
	arg.put[0]
		.node
		.ancestors
		.push(tg::file::Id::new(b"file").into());
	let value = deser_value::to_value(&arg).unwrap();
	let decoded: Arg = deser_value::from_value(&value).unwrap();
	assert_eq!(arg.nonce, decoded.nonce);
	assert_eq!(decoded.put[0].availability, arg.put[0].availability);
	assert_eq!(decoded.put[0].principal, Some(tg::Principal::Root));
	assert_eq!(decoded.put[0].node, arg.put[0].node);
	let bytes = tangram_serialize::to_vec(&arg).unwrap();
	let decoded: Arg = tangram_serialize::from_slice(&bytes).unwrap();
	assert_eq!(decoded.put[0].node, arg.put[0].node);
}

#[test]
fn process_roots_default_to_the_node_and_preserve_mixed_goals() {
	let id = tg::process::Id::new();
	let mut arg: Arg = deser_value::from_value(
		&value!({"nonce": tg::Nonce::new().to_string(), "get":id.to_string(),"put":id.to_string()}),
	)
	.unwrap();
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
	let json = deser_value::to_value(&arg).unwrap();
	let decoded: Arg = deser_value::from_value(&json).unwrap();
	assert_eq!(decoded.get[0].availability, arg.get[0].availability);
	assert_eq!(decoded.put[0].availability, default);
}
