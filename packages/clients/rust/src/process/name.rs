use {crate::prelude::*, std::path::PathBuf};

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Name {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub custom: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::object::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub tag: Option<tg::Specifier>,
}

impl From<String> for Name {
	fn from(custom: String) -> Self {
		Self {
			custom: Some(custom),
			..Default::default()
		}
	}
}

impl From<&str> for Name {
	fn from(custom: &str) -> Self {
		custom.to_owned().into()
	}
}

impl From<tg::referent::Options> for Name {
	fn from(options: tg::referent::Options) -> Self {
		Self {
			custom: options.name,
			id: options.id,
			path: options.path,
			tag: options.tag,
		}
	}
}

impl From<Name> for tg::referent::Options {
	fn from(name: Name) -> Self {
		Self {
			id: name.id,
			name: name.custom,
			path: name.path,
			tag: name.tag,
			..Default::default()
		}
	}
}
