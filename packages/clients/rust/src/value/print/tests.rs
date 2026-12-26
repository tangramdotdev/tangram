use crate::prelude::*;

#[test]
fn command_strings_round_trip() {
	let input = r#"tg.command({"args":["echo",{"kind":"value","value":"hello"}],"env":{"LANG":"C"},"executable":"sh","host":"builtin"})"#;
	let value = tg::value::parse(input).unwrap();
	assert_eq!(value.print(tg::value::print::Options::default()), input);
}

#[test]
fn compact_objects_round_trip() {
	let id = tg::file::Id::new(b"executable");
	for input in [
		r#"tg.file("hello")"#.to_owned(),
		r#"tg.file({"contents":"hello","executable":true})"#.to_owned(),
		r#"tg.directory({"a":"hello","b":tg.symlink("../a")})"#.to_owned(),
		format!(r#"tg.command({{"executable":{id},"host":"builtin"}})"#),
		format!(r#"tg.command({{"executable":{{"artifact":{id},"path":"sh"}},"host":"builtin"}})"#),
		format!(r#"tg.file({{"dependencies":{{"foo":{id}}}}})"#),
		r#"tg.graph({"nodes":[{"kind":"file","contents":"hello","dependencies":{"foo":0}}]})"#
			.to_owned(),
	] {
		let options = tg::value::print::Options {
			blobs: true,
			..Default::default()
		};
		let value = tg::value::parse(&input).unwrap();
		assert_eq!(value.print(options), input);
	}
}

#[test]
fn expanded_objects_round_trip() {
	let blob = tg::blob::Id::new(b"contents");
	let file = tg::file::Id::new(b"file");
	let graph = tg::graph::Id::new(b"graph");
	let error = tg::error::Id::new(b"error");
	for input in [
		format!("tg.file({blob})"),
		format!(r#"tg.directory({{"a":{blob},"b":{{"c":"hi"}},"d":{{}}}})"#),
		format!("tg.symlink({file})"),
		format!(r#"tg.error({{"source":{error}}})"#),
		format!(r#"tg.command({{"args":[{file},tg.template("x"),{{"kind":"string","value":{{"kind":"value","value":1}}}}],"env":{{"A":null}},"executable":"sh","host":"builtin","stdin":{blob},"user":"alice"}})"#),
		format!(r#"tg.template("cat ",{file},tg.placeholder("output"))"#),
		format!(r#"tg.symlink({{"artifact":{{"graph":{graph},"index":0,"kind":"file"}}}})"#),
		"tg.template()".to_owned(),
		r#"tg.file({"executable":true})"#.to_owned(),
		r#"tg.error("oops")"#.to_owned(),
		r#"tg.error({"kind":"unauthorized","message":"denied"})"#.to_owned(),
		r#"tg.blob(tg.bytes("/w=="))"#.to_owned(),
		r#"tg.blob({"children":[{"length":1,"blob":tg.blob("a")},{"length":1,"blob":tg.blob("b")}]})"#.to_owned(),
		r#"tg.directory({"children":[{"directory":tg.directory({"a":"x"}),"count":1,"last":"a"}]})"#.to_owned(),
		r#"tg.graph({"nodes":[{"kind":"directory","children":[{"directory":1,"count":1,"last":"a"}]},{"kind":"directory","entries":{"a":2}},{"kind":"file","contents":"x"}]})"#.to_owned(),
		r#"tg.module({"kind":"typescript","referent":{"node":0}})"#.to_owned(),
	] {
		let value = tg::value::parse(&input).unwrap();
		for indentation in [None, Some("  ")] {
			let options = tg::value::print::Options {
				blobs: true,
				indentation,
				..Default::default()
			};
			let output = value.print(options);
			if indentation.is_none() {
				assert_eq!(output, input);
			}
			let parsed = tg::value::parse(&output).unwrap();
			assert_eq!(parsed.to_string(), value.to_string());
		}
	}
}

#[test]
fn reject_invalid_values() {
	for input in [
		"1 2",
		r#"tg.graph({"nodes":[{"kind":"directory","contents":"ignored"}]})"#,
		r#"tg.graph({"children":[{"count":1.5,"graph":tg.graph({})}]})"#,
	] {
		assert!(tg::value::parse(input).is_err(), "{input}");
	}
}

#[test]
fn empty_referent_options_are_omitted() {
	let options = tg::referent::Options::default();
	let expected = print_values(options.clone());
	for output in &expected {
		assert!(!output.contains("\"options\""));
	}

	assert_eq!(print_values(options), expected);
}

#[test]
fn nonempty_referent_options_are_preserved() {
	let id = tg::file::Id::new(b"source");
	for (field, value) in [
		("id", id.to_string()),
		("location", "local".into()),
		("name", String::new()),
		("path", String::new()),
		("store", id.to_string()),
		("tag", "example".into()),
	] {
		let options: tg::referent::Options =
			deser_value::from_value(&deser_value::value!({ (field): value })).unwrap();
		let expected = print_values(options.clone());
		let options_field = format!("\"options\":{{\"{field}\":");
		for output in &expected {
			assert!(output.contains(&options_field), "{output}");
		}

		assert_eq!(print_values(options), expected);
	}
}

#[test]
fn object_id_is_blue() {
	let id = tg::file::Id::new(b"source");
	let value = tg::Value::from(tg::File::with_id(id.clone()));
	let options = tg::value::print::Options {
		color: true,
		..Default::default()
	};
	assert_eq!(value.print(options), format!("\x1b[94m{id}\x1b[0m"));
}

#[test]
fn referent_query_preserves_options() {
	let id = tg::file::Id::new(b"source");
	let options = tg::referent::Options::with_path("source.ts");

	let referent = tg::Referent::new(id.clone(), options);
	let string = referent.to_string();
	let (_, query) = string.split_once('?').unwrap();
	let options = tg::value::print::Options {
		color: true,
		..Default::default()
	};
	let mut output = String::new();
	let mut printer = tg::value::print::Printer::new(&mut output, options);
	printer.referent(&referent).unwrap();
	assert_eq!(
		output,
		format!("\x1b[94m{id}\x1b[0m\x1b[38;5;244m?{query}\x1b[0m")
	);
}

#[test]
fn referent_without_color_is_a_uri() {
	let id = tg::file::Id::new(b"source");
	let referent = tg::Referent::with_node(id);
	let options = tg::value::print::Options {
		..Default::default()
	};
	let mut output = String::new();
	let mut printer = tg::value::print::Printer::new(&mut output, options);
	printer.referent(&referent).unwrap();
	assert_eq!(output, referent.to_string());
}

#[test]
fn referent_preserves_path() {
	let id = tg::file::Id::new(b"source");
	let options = tg::referent::Options::with_path("source.ts");

	let referent = tg::Referent::new(id, options);
	let mut output = String::new();
	let mut printer =
		tg::value::print::Printer::new(&mut output, tg::value::print::Options::default());
	printer.referent(&referent).unwrap();
	assert_eq!(output, referent.to_string());
	assert!(output.contains("path=source.ts"));
}

#[test]
fn named_error_source_roundtrip() {
	let input = r#"tg.error({"source":{"name":{"custom":"compile","path":"src/main.ts"},"node":tg.error("failed")}})"#;
	let value = tg::value::parse(input).unwrap();
	let output = value.print(tg::value::print::Options::default());
	assert_eq!(input, output);
}

fn print_values(options: tg::referent::Options) -> [String; 3] {
	let module = tg::Module {
		kind: tg::module::Kind::TypeScript,
		referent: tg::Referent::new(
			tg::module::Source::Path("source.ts".into()),
			options.clone(),
		),
	};
	let source = tg::File::with_id(tg::file::Id::new(b"source"));
	let node = Some(tg::graph::Edge::Object(source.into()));
	let dependency = tg::graph::Dependency(tg::Referent::new(node, options));
	let reference = tg::Reference::with_path("dependency".into());
	let file = tg::graph::File {
		contents: tg::Blob::with_id(tg::blob::Id::new(b"contents")),
		dependencies: [(reference, Some(dependency))].into(),
		executable: false,
		module: None,
	};
	let graph = tg::Graph::with_nodes(vec![tg::graph::Node::File(file.clone())]);
	let file = tg::File::with_object(tg::file::Object::Node(file));
	let values = [
		tg::Value::from(module),
		tg::Value::from(file),
		tg::Value::from(graph),
	];
	values.map(|value| value.print(tg::value::print::Options::default()))
}

#[test]
fn secrets_round_trip_through_tgon_json_and_tangram_serialization() {
	let checksum = "sha256:2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae"
		.parse::<tg::Checksum>()
		.unwrap();
	let specifier = "group/secrets/key".parse::<tg::Specifier>().unwrap();
	let secrets = [
		tg::Secret::new(specifier.clone(), None),
		tg::Secret::new(specifier, Some(checksum)),
		tg::Secret::new(tg::secret::Id::new(), None),
	];
	for secret in secrets {
		let template = tg::Template::with_components([
			tg::template::Component::String("key=".to_owned()),
			tg::template::Component::Secret(secret.clone()),
		]);
		for value in [
			tg::Value::Secret(secret.clone()),
			tg::Value::Template(template),
		] {
			// The value round trips through TGON.
			let string = value.to_string();
			let parsed = string.parse::<tg::Value>().unwrap();
			assert_eq!(parsed.to_string(), string);

			// The data round trips through JSON and the Tangram encoding.
			let data = value.to_data();
			let json = data.serialize_json().unwrap();
			assert_eq!(tg::value::Data::deserialize(json).unwrap(), data);
			let bytes = data.serialize().unwrap();
			assert_eq!(tg::value::Data::deserialize(bytes).unwrap(), data);
		}
	}
}

#[test]
fn secrets_print_their_checksum_only_when_present() {
	let specifier = "group/secrets/key".parse::<tg::Specifier>().unwrap();
	let checksum = "sha256:2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae"
		.parse::<tg::Checksum>()
		.unwrap();
	let without = tg::Value::Secret(tg::Secret::new(specifier.clone(), None));
	let with = tg::Value::Secret(tg::Secret::new(specifier, Some(checksum.clone())));
	assert_eq!(without.to_string(), r#"tg.secret("group/secrets/key")"#);
	assert_eq!(
		with.to_string(),
		format!(r#"tg.secret("group/secrets/key", "{checksum}")"#)
	);
	assert_ne!(
		without.to_data().serialize().unwrap(),
		with.to_data().serialize().unwrap()
	);
}
