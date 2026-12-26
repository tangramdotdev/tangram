#[derive(
	Clone,
	Debug,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Placeholder {
	#[tangram_serialize(id = 0)]
	pub name: String,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Placeholder", deny_unknown_fields)]
pub(crate) struct PlaceholderArg {
	name: String,
}

crate::request::deserialize_as!(PlaceholderArg, Placeholder);
