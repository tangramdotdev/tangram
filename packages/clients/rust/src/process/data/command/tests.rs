use {crate::command::Data as Command, crate::prelude::*, std::collections::BTreeMap};

#[test]
fn id_matches_command_object() {
	let command = command();
	let object = tg::command::Builder::try_with_spawn_arg(command.to_spawn_arg())
		.unwrap()
		.build()
		.unwrap();
	assert_eq!(command.id().unwrap(), object.id());
}

#[test]
fn serialization_round_trip() {
	let command = command();
	let json = tangram_util::json::to_value(&command).unwrap();
	assert_eq!(
		json["executable"]["artifact"],
		tg::file::Id::new(b"file").to_string()
	);
	assert_eq!(json["stdin"], tg::blob::Id::new(b"stdin").to_string());
	let from_json: Command = tangram_util::json::from_value(json.clone()).unwrap();
	assert_eq!(tangram_util::json::to_value(&from_json).unwrap(), json);
	let bytes = tangram_serialize::to_vec(&command).unwrap();
	let from_bytes: Command = tangram_serialize::from_slice(&bytes).unwrap();
	assert_eq!(tangram_util::json::to_value(&from_bytes).unwrap(), json);
}

#[test]
fn command_can_have_no_objects() {
	let mut command = command();
	command.args.clear();
	command.env.clear();
	command.executable.artifact = None;
	command.stdin = None;
	assert_eq!(command.objects(), Vec::new());
}

#[test]
fn command_field_serialization_preserves_variants() {
	let command = command();
	let id = command.id().unwrap();
	let string = id.to_string();
	for node in [
		tg::Either::Left(Box::new(command.clone())),
		tg::Either::Right(id.clone()),
	] {
		let mut data: tg::process::Data = tangram_util::json::from_value(serde_json::json!({
			"command": string,
			"created_at": 0,
			"host": "test",
			"id": tg::process::Id::new().to_string(),
			"sandbox": "sbx_00041061050r3gg28a1c60t3gf20",
			"status": "started"
		}))
		.unwrap();
		data.command = node;
		let json = tangram_util::json::to_value(&data).unwrap();
		assert_eq!(json["command"].is_string(), data.command.is_right());
		if data.command.is_right() {
			assert_eq!(json["command"], string);
		}
		let parsed: tg::process::Data = tangram_util::json::from_value(json.clone()).unwrap();
		assert_eq!(tangram_util::json::to_value(&parsed).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: tg::process::Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(tangram_util::json::to_value(&parsed).unwrap(), json);
		let arg: tg::process::spawn::Arg =
			tangram_util::json::from_value(serde_json::json!({"command": json["command"]}))
				.unwrap();
		let expected = if data.command.is_right() {
			serde_json::json!({ "node": string })
		} else {
			json["command"].clone()
		};
		assert_eq!(
			tangram_util::json::to_value(&arg).unwrap()["command"],
			expected
		);
		let bytes = tangram_serialize::to_vec(&arg).unwrap();
		let parsed: tg::process::spawn::Arg = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(
			tangram_util::json::to_value(&parsed).unwrap(),
			tangram_util::json::to_value(&arg).unwrap()
		);
	}
}

#[test]
fn command_id_has_only_the_command_as_a_root() {
	let command = command();
	let id = command.id().unwrap();

	use super::CommandExt as _;
	let command = tg::Either::Right(id.clone());
	let objects = command.objects();
	assert_eq!(objects.len(), 1);
	assert_eq!(objects[0], id.clone().into());
	assert_eq!(command.command_id().unwrap(), id);
}

#[test]
fn inline_command_paths_survive_rebuilding_and_only_cover_inputs() {
	use super::CommandExt as _;

	let data = command();
	let id = data.id().unwrap();
	let file = tg::object::Id::from(tg::file::Id::new(b"file"));
	let stdin = tg::object::Id::from(tg::blob::Id::new(b"stdin"));
	let directory = tg::Id::from(tg::directory::Id::new(b"dir"));
	let unrelated = tg::object::Id::from(tg::file::Id::new(b"unrelated"));
	let mut command = data.to_spawn_arg();
	command.ancestors = BTreeMap::from([
		(file.clone(), vec![directory.clone()]),
		(stdin.clone(), vec![file.clone().into()]),
		(unrelated, vec![directory.clone()]),
	]);

	let request = tg::Either::Left(command.clone());
	let roots = tg::process::spawn::command_objects(&request).unwrap();
	let stored = tg::Either::Left(Box::new(data));
	assert_eq!(roots, stored.object_args(&command.ancestors));
	assert_eq!(roots.len(), 2);

	let bytes = tangram_serialize::to_vec(&command).unwrap();
	let parsed = tangram_serialize::from_slice(&bytes).unwrap();
	let builder = tg::command::Builder::try_with_spawn_arg(parsed).unwrap();
	assert_eq!(builder.clone().build().unwrap().id(), id);
	let rebuilt = builder
		.stdin(tg::Blob::with_id(tg::blob::Id::new(b"stdin")))
		.build_spawn_arg()
		.unwrap();
	assert_eq!(
		rebuilt.ancestors,
		BTreeMap::from([(file.clone(), vec![directory]), (stdin, vec![file.into()]),])
	);
}

#[test]
fn spawn_command_id_preserves_ancestors_and_rejects_ambiguous_inputs() {
	let id = command().id().unwrap();
	let parent = tg::directory::Id::new(b"dir");
	let value =
		serde_json::json!({"command": {"node": id.to_string(), "ancestors": [parent.to_string()]}});
	let arg: tg::process::spawn::Arg = tangram_util::json::from_value(value.clone()).unwrap();
	let roots = tg::process::spawn::command_objects(&arg.command).unwrap();
	assert_eq!(
		roots,
		vec![tg::node::Arg::new(id.into(), vec![parent.into()])]
	);
	assert_eq!(
		tangram_util::json::to_value(&arg).unwrap()["command"],
		value["command"]
	);
	let mut invalid = value;
	invalid["command"]["executable"] = serde_json::json!({"path": "echo"});
	assert!(tangram_util::json::from_value::<tg::process::spawn::Arg>(invalid).is_err());
}

fn command() -> Command {
	let file = tg::file::Id::new(b"file");
	let executable = tg::command::data::Executable {
		artifact: Some(file.clone().into()),
		path: None,
	};
	let value = tg::command::data::Value::Value(tg::value::Data::Object(file.into()));
	Command {
		args: vec![value.clone()],
		cwd: None,
		env: BTreeMap::from([("INPUT".to_owned(), value)]),
		executable,
		host: "x86_64-linux".to_owned(),
		stdin: Some(tg::blob::Id::new(b"stdin")),
		user: None,
	}
}
