use crate::prelude::*;

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Data {
	#[tangram_serialize(id = 0)]
	pub id: tg::organization::Id,

	#[tangram_serialize(id = 1)]
	pub name: String,

	#[tangram_serialize(id = 2)]
	pub specifier: tg::Specifier,
}
