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
	let json = serde_json::to_value(&command).unwrap();
	assert_eq!(
		json["executable"]["artifact"],
		tg::file::Id::new(b"file").to_string()
	);
	assert_eq!(json["stdin"], tg::blob::Id::new(b"stdin").to_string());
	let from_json: Command = serde_json::from_value(json.clone()).unwrap();
	assert_eq!(serde_json::to_value(&from_json).unwrap(), json);
	let bytes = tangram_serialize::to_vec(&command).unwrap();
	let from_bytes: Command = tangram_serialize::from_slice(&bytes).unwrap();
	assert_eq!(serde_json::to_value(&from_bytes).unwrap(), json);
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
		let mut data: tg::process::Data = serde_json::from_value(serde_json::json!({
			"command": string,
			"created_at": 0,
			"host": "test",
			"id": tg::process::Id::new(),
			"sandbox": "sbx_00041061050r3gg28a1c60t3gf20",
			"status": "started"
		}))
		.unwrap();
		data.command = node;
		let json = serde_json::to_value(&data).unwrap();
		assert_eq!(json["command"].is_string(), data.command.is_right());
		if data.command.is_right() {
			assert_eq!(json["command"], string);
		}
		let parsed: tg::process::Data = serde_json::from_value(json.clone()).unwrap();
		assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: tg::process::Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
		let arg: tg::process::spawn::Arg =
			serde_json::from_value(serde_json::json!({"command": json["command"]})).unwrap();
		assert_eq!(
			serde_json::to_value(&arg).unwrap()["command"],
			json["command"]
		);
		let bytes = tangram_serialize::to_vec(&arg).unwrap();
		let parsed: tg::process::spawn::Arg = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(
			serde_json::to_value(&parsed).unwrap(),
			serde_json::to_value(&arg).unwrap()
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
