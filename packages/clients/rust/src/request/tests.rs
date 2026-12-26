use {crate::prelude::*, serde_json::json};

#[test]
fn unknown_fields_in_requests_and_responses() {
	let json = json!({"future": true});
	assert!(serde_json::from_value::<tg::process::put::Output>(json.clone()).is_ok());
	assert!(serde_json::from_value::<tg::process::get::Arg>(json).is_err());
}

#[test]
fn nested_query_fields() {
	let config = serde_qs::Config::new().use_form_encoding(true);
	let query = "checkin%5Bdeterministic%5D=true";
	let arg = config.deserialize_str::<tg::get::Arg>(query).unwrap();
	assert!(arg.checkin.deterministic);
	for query in ["typo=true", "checkin%5Btypo%5D=true"] {
		assert!(config.deserialize_str::<tg::get::Arg>(query).is_err());
	}
	let query = "memory%5Bmax%5D=4&memory%5Btypo%5D=1";
	assert!(
		config
			.deserialize_str::<tg::sandbox::create::Arg>(query)
			.is_err()
	);
}

#[test]
fn nested_spawn_fields() {
	let input = json!({"command":{"executable":{"path":"echo"}},"sandbox":{"memory":{"max":4}}});
	let config = serde_qs::Config::new().use_form_encoding(true);
	serde_json::from_value::<tg::process::spawn::Arg>(input.clone()).unwrap();
	for path in ["/command/executable", "/sandbox", "/sandbox/memory"] {
		let mut invalid = input.clone();
		invalid.pointer_mut(path).unwrap()["future"] = json!(1);
		assert!(
			serde_json::from_value::<tg::process::spawn::Arg>(invalid).is_err(),
			"{path}"
		);
	}
	let query = "command%5Bexecutable%5D%5Bpath%5D=echo";
	config
		.deserialize_str::<tg::process::spawn::Arg>(query)
		.unwrap();
	let query = format!("{query}&command%5Bexecutable%5D%5Bfuture%5D=1");
	assert!(
		config
			.deserialize_str::<tg::process::spawn::Arg>(&query)
			.is_err()
	);
}

#[test]
fn tagged_variants() {
	for kind in ["bridge", "host", "default"] {
		let input = json!({"network":{"kind":kind}});
		serde_json::from_value::<tg::sandbox::create::Arg>(input).unwrap();
		let network = json!({"kind":kind,"future":1});
		serde_json::from_value::<tg::sandbox::Network>(network.clone()).unwrap();
		let input = json!({"network":network});
		assert!(
			serde_json::from_value::<tg::sandbox::create::Arg>(input).is_err(),
			"{kind}"
		);
	}
	let input = json!({"status":{"kind":"any","future":1}});
	assert!(serde_json::from_value::<tg::process::list::Arg>(input).is_err());
}

#[test]
fn request_defaults_match_response_defaults() {
	let arg: tg::get::Arg = serde_json::from_value(json!({"checkin":{}})).unwrap();
	let options: tg::checkin::Options = serde_json::from_value(json!({})).unwrap();
	assert_eq!(arg.checkin, options);
	let overcommit = tg::runner::OvercommitArg::deserialize(json!({})).unwrap();
	assert_eq!(overcommit, tg::runner::Overcommit::default());
}
