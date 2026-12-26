use super::*;

#[test]
fn optional_sandbox_roundtrips() {
	for sandbox in [None, Some(tg::sandbox::Id::new())] {
		let value = serde_json::json!({
			"command": tg::command::Id::new(b"command").to_string(),
			"created_at": 0,
			"host": "test",
			"id": tg::process::Id::new().to_string(),
			"sandbox": sandbox.as_ref().map(ToString::to_string),
			"status": "finished",
		});
		let data: Data = tangram_util::json::from_value(value).unwrap();
		let json = tangram_util::json::to_value(&data).unwrap();
		assert_eq!(json.get("sandbox").is_some(), sandbox.is_some());
		let parsed: Data = tangram_util::json::from_value(json.clone()).unwrap();
		assert_eq!(parsed.sandbox, sandbox);
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(parsed.sandbox, sandbox);
		assert_eq!(tangram_util::json::to_value(&parsed).unwrap(), json);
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
		let json = tangram_util::json::to_value(&data).unwrap();
		assert_eq!(json["output"][0]["value"], file.to_string());
		let parsed: Data = tangram_util::json::from_value(json.clone()).unwrap();
		assert_eq!(tangram_util::json::to_value(&parsed).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(tangram_util::json::to_value(&parsed).unwrap(), json);
	}
}

#[test]
fn absent_and_null_outputs_roundtrip() {
	for output in [None, Some(tg::value::Data::Null)] {
		let mut data = process_data();
		data.output = output;
		let json = tangram_util::json::to_value(&data).unwrap();
		assert_eq!(json.get("output").is_some(), data.output.is_some());
		let arg: tg::process::put::Arg = tangram_http::request::json()
			.from_str(&serde_json::json!({"data":json}).to_string())
			.unwrap();
		assert_eq!(arg.data.output.is_some(), data.output.is_some());
		let parsed: Data = tangram_util::json::from_value(json).unwrap();
		assert_eq!(parsed.output.is_some(), data.output.is_some());
		let bytes = tangram_serialize::to_vec(&data).unwrap();
		let parsed: Data = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(parsed.output.is_some(), data.output.is_some());
	}
}

#[test]
fn child_handles_preserve_the_spawn_name_and_cache_hit() {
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
	let json = tangram_util::json::to_value(&child).unwrap();
	assert_eq!(json["process"]["node"], id.to_string());
	assert_eq!(json["process"]["name"]["custom"], "compile");
	let child: Child = tangram_util::json::from_value(json).unwrap();
	let child = tg::Process::from(child);
	assert_eq!(child.cached(), Some(true));
	assert_eq!(child.name(), &name);
	assert_eq!(child.id().unwrap_right(), &id);
	assert_eq!(child.location().unwrap().to_location(), Some(location));
	let child = Child::from(&child).without_location();
	let bytes = tangram_serialize::to_vec(&child).unwrap();
	let child: Child = tangram_serialize::from_slice(&bytes).unwrap();
	assert_eq!(child.process.name, name);
	assert_eq!(child.process.node, id);
	assert!(child.cached);
	assert_eq!(child.location, None);
}

#[test]
fn put_roundtrips_nested_values() {
	let mut data = tangram_util::json::to_value(&process_data()).unwrap();
	data["output"] = serde_json::json!({
		"kind": "mutation",
		"value": {
			"kind": "set",
			"value": [null, true, 1.5, "string", {
				"kind": "map",
				"value": {"bytes": {"kind": "bytes", "value": "AP8="}}
			}]
		}
	});
	let arg = serde_json::json!({"data": data});
	let request: tg::process::put::Arg = tangram_http::request::json()
		.from_str(&arg.to_string())
		.unwrap();
	let response: Data = deser_json::from_str(&data.to_string()).unwrap();
	assert_eq!(request.data.output, response.output);
	assert_eq!(
		tangram_util::json::to_value(&response.output).unwrap(),
		data["output"]
	);

	data["output"]["value"]["value"][4]["value"]["bytes"]["extra"] = true.into();
	deser_json::from_str::<Data>(&data.to_string()).unwrap();
	let arg = serde_json::json!({"data": data});
	assert!(
		tangram_http::request::json()
			.from_str::<tg::process::put::Arg>(&arg.to_string())
			.is_err()
	);
}

#[test]
fn put_rejects_unknown_fields_in_shared_records() {
	let mut data = tangram_util::json::to_value(&process_data()).unwrap();
	data["output"] = serde_json::json!([{"kind":"map","value":{"x":{"kind":"placeholder","value":{"name":"input"}}}}]);
	data["error"] =
		serde_json::json!({"source":{"name":{"custom":"compile"},"node":{"message":"failed"}}});
	let arg = serde_json::json!({"data":data});
	tangram_http::request::json()
		.from_str::<tg::process::put::Arg>(&arg.to_string())
		.unwrap();
	for path in [
		"",
		"/error/source/name",
		"/error/source/node",
		"/output/0",
		"/output/0/value/x/value",
	] {
		let mut invalid = data.clone();
		invalid.pointer_mut(path).unwrap()["future"] = serde_json::json!(true);
		deser_json::from_str::<Data>(&invalid.to_string()).unwrap();
		let arg = serde_json::json!({"data":invalid});
		assert!(
			tangram_http::request::json()
				.from_str::<tg::process::put::Arg>(&arg.to_string())
				.is_err(),
			"{path}"
		);
	}
}

fn process_data() -> Data {
	let value = serde_json::json!({
		"command": tg::command::Id::new(b"command").to_string(),
		"created_at": 0,
		"host": "test",
		"id": tg::process::Id::new().to_string(),
		"status": "finished",
	});
	tangram_util::json::from_value(value).unwrap()
}
