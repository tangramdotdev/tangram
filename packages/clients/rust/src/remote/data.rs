use {crate::prelude::*, tangram_uri::Uri};

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Data {
	#[tangram_serialize(id = 0)]
	pub id: tg::remote::Id,

	#[tangram_serialize(id = 1)]
	pub name: String,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[tangram_serialize(id = 2)]
	pub principal: tg::Principal,

	#[deser(default)]
	#[tangram_serialize(id = 3)]
	pub trusted: bool,

	#[tangram_serialize(id = 4)]
	pub url: Uri,
}
