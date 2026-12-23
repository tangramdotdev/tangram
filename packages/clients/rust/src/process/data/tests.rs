use super::*;

#[test]
fn optional_sandbox_roundtrips() {
	for sandbox in [None, Some(tg::sandbox::Id::new())] {
		let value = serde_json::json!({
			"command": tg::command::Id::new(b"command"),
			"created_at": 0,
			"host": "test",
			"id": tg::process::Id::new(),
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
fn outcomes_roundtrip() {
	let file = tg::object::Id::from(tg::file::Id::new(b"file"));
	let value = tg::value::Data::Array(vec![
		tg::value::Data::Object(file.clone()),
		tg::value::Data::Object(file.clone()),
	]);
	for error in [
		tg::Either::Left(Box::default()),
		tg::Either::Right(tg::error::Id::new(b"error")),
	] {
		let mut data = process_data();
		data.error = Some(error);
		data.output = Some(value.clone());
		let json = serde_json::to_value(&data).unwrap();
		assert_eq!(json["output"][0]["value"], file.to_string());
		let parsed: Data = serde_json::from_value(json.clone()).unwrap();
		assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
	}
}

#[test]
fn absent_and_null_outputs_roundtrip() {
	for output in [None, Some(tg::value::Data::Null)] {
		let mut data = process_data();
		data.output = output;
		let json = serde_json::to_value(&data).unwrap();
		assert_eq!(json.get("output").is_some(), data.output.is_some());
		let parsed: Data = serde_json::from_value(json).unwrap();
		assert_eq!(parsed.output.is_some(), data.output.is_some());
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(parsed.output.is_some(), data.output.is_some());
	}
}

#[test]
fn child_handles_preserve_the_spawn_name_and_cache_hit() {
	let mut data = process_data();
	let id = tg::process::Id::new();
	let name = tg::Name {
		custom: Some("compile".into()),
		id: Some(tg::file::Id::new(b"source").into()),
		path: Some("src/main.ts".into()),
		tag: Some("compiler".parse().unwrap()),
	};
	let location = tg::Location::Remote(tg::location::Remote {
		name: "cloud".into(),
		region: None,
	});
	let child = Child {
		cached: true,
		location: Some(location.clone()),
		process: tg::Named::new(id.clone(), name.clone()),
	};
	let json = serde_json::to_value(&child).unwrap();
	assert_eq!(json["process"]["node"], id.to_string());
	assert_eq!(json["process"]["name"]["custom"], "compile");
	let child = serde_json::from_value(json).unwrap();
	data.children = Some(vec![child]);
	let state = tg::process::State::try_from(data).unwrap();
	let child = &state.children.as_ref().unwrap()[0];
	assert_eq!(child.cached(), Some(true));
	assert_eq!(child.name(), &name);
	assert_eq!(child.id().unwrap_right(), &id);
	assert_eq!(child.location().unwrap().to_location(), Some(location));
	let data = state.to_data().without_location();
	let bytes = tangram_serialize::to_vec(&data).unwrap();
	let data: Data = tangram_serialize::from_slice(&bytes).unwrap();
	let child = &data.children.unwrap()[0];
	assert_eq!(child.process.name, name);
	assert_eq!(child.process.node, id);
	assert!(child.cached);
	assert_eq!(child.location, None);
}

fn process_data() -> Data {
	let value = serde_json::json!({
		"command": tg::command::Id::new(b"command"),
		"created_at": 0,
		"host": "test",
		"id": tg::process::Id::new(),
		"status": "finished",
	});
	serde_json::from_value(value).unwrap()
}
