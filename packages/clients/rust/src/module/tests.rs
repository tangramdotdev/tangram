use crate::module::{Kind, load::Language};

#[test]
fn language_names_preserve_numeric_ids() {
	for (kind, name, id) in [
		(Kind::JavaScript, "javascript", 0u8),
		(Kind::TypeScript, "typescript", 1),
		(Kind::TypeScriptDeclaration, "typescript_declaration", 2),
		(Kind::Python, "python", 12),
		(Kind::Json, "json", 13),
		(Kind::Toml, "toml", 14),
		(Kind::Yaml, "yaml", 15),
		(Kind::InterfaceJson, "interface_json", 16),
		(Kind::InterfacePython, "interface_python", 17),
		(Kind::InterfaceTypeScript, "interface_typescript", 18),
	] {
		assert_eq!(kind.to_string(), name);
		assert_eq!(name.parse::<Kind>().unwrap(), kind);
		assert_eq!(tangram_util::json::to_value(&kind).unwrap(), name);
		assert_eq!(
			tangram_util::json::from_value::<Kind>(serde_json::json!(name)).unwrap(),
			kind
		);
		let bytes = tangram_serialize::to_vec(&kind).unwrap();
		assert_eq!(tangram_serialize::from_slice::<Kind>(&bytes).unwrap(), kind);
		assert_eq!(
			bytes,
			tangram_serialize::to_vec(&tangram_serialize::Value::Enum(
				tangram_serialize::value::Enum {
					id,
					value: Box::new(tangram_serialize::Value::Null)
				}
			))
			.unwrap()
		);
	}
}

#[test]
fn load_language_names_round_trip() {
	for (language, name) in [
		(Language::JavaScript, "javascript"),
		(Language::Python, "python"),
	] {
		assert_eq!(tangram_util::json::to_value(&language).unwrap(), name);
		assert_eq!(
			tangram_util::json::from_value::<Language>(serde_json::json!(name)).unwrap(),
			language
		);
	}
}
