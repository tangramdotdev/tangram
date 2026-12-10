use {super::*, serde_json::json};

#[test]
fn json_preserves_binary_node_data() {
	let bytes = Bytes::from_static(&[0, 255, 128, 1]);
	let principal = tg::Principal::Process(tg::process::Id::new());
	let object = PutNodeObjectMessage {
		bytes: bytes.clone(),
		id: tg::blob::Id::new(&bytes).into(),
		metadata: None,
		principal: Some(principal.clone()),
	};
	let process = PutNodeProcessMessage {
		bytes,
		id: tg::process::Id::new(),
		metadata: None,
		principal: Some(principal.clone()),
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
	let missing = Message::Put(PutMessage::Missing(PutMissingMessage {
		principal: Some(principal),
		selector: tg::Selector::Id(tg::blob::Id::new(b"missing").into()),
		tokens: Vec::new(),
	}));
	let json = serde_json::to_value(&missing).unwrap();
	let decoded: Message = serde_json::from_value(json).unwrap();
	assert_eq!(
		tangram_serialize::to_vec(&decoded).unwrap(),
		tangram_serialize::to_vec(&missing).unwrap(),
	);
}

#[test]
fn json_preserves_defaults_and_variants() {
	let id = tg::blob::Id::new(b"test");
	let messages = [
		json!({ "kind": "end" }),
		json!({ "kind": "get", "value": { "kind": "end" } }),
		json!({ "kind": "put", "value": { "kind": "end" } }),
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
fn runner_sync_ids_are_derived_from_the_runner() {
	let runner = tg::runner::Id::new();
	let sync = tg::sync::Id::with_runner(&runner);
	assert_eq!(sync, tg::sync::Id::with_runner(&runner));
	let other = tg::runner::Id::new();
	assert_ne!(sync, tg::sync::Id::with_runner(&other));
}

#[test]
fn root_messages_preserve_availability_and_optional_principal() {
	let object_root = Message::Put(PutMessage::Root(PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: false }),
		id: tg::blob::Id::new(b"object-root").into(),
		principal: None,
		priority: Priority::Normal,
		public: false,
		sequence: 1,
		tokens: tg::authorization::Tokens::default(),
	}));
	let process_root = Message::Put(PutMessage::Root(PutRootMessage {
		availability: tg::Availability::Process(tg::process::Availability {
			node_output_objects: true,
			subtree: true,
			subtree_output_objects: true,
			..Default::default()
		}),
		id: tg::process::Id::new().into(),
		principal: Some(tg::Principal::Process(tg::process::Id::new())),
		priority: Priority::High,
		public: true,
		sequence: 2,
		tokens: tg::authorization::Tokens::default(),
	}));
	let put_available = Message::Put(PutMessage::Available(PutAvailableMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: tg::blob::Id::new(b"available-object").into(),
		principal: Some(tg::Principal::Process(tg::process::Id::new())),
	}));
	let get_stored = Message::Get(GetMessage::Node(GetNodeMessage {
		descendants: true,
		eager: false,
		principal: Some(tg::Principal::Process(tg::process::Id::new())),
		priority: Priority::High,
		selector: tg::Selector::Id(tg::blob::Id::new(b"stored-object").into()),
		stored: true,
		tokens: tg::authorization::Tokens::default(),
	}));
	for message in [object_root, process_root, put_available, get_stored] {
		let json = serde_json::to_value(&message).unwrap();
		let decoded_json: Message = serde_json::from_value(json).unwrap();
		let bytes = tangram_serialize::to_vec(&message).unwrap();
		let decoded_bytes: Message = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(tangram_serialize::to_vec(&decoded_json).unwrap(), bytes);
		assert_eq!(tangram_serialize::to_vec(&decoded_bytes).unwrap(), bytes);
	}
}
