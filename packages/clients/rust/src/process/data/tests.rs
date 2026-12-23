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

fn process_data() -> Data {
	let value = serde_json::json!({
		"command": tg::command::Id::new(b"command"),
		"created_at": 0,
		"host": "test",
		"status": "finished",
	});
	serde_json::from_value(value).unwrap()
}
