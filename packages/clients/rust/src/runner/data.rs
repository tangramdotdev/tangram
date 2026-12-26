use crate::prelude::*;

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
	pub created_at: i64,

	#[tangram_serialize(id = 1)]
	pub id: tg::runner::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(id = 2)]
	pub owner: Option<tg::Principal>,
}
