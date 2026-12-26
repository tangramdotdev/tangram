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

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[tangram_serialize(id = 1)]
	pub creator: tg::Principal,

	#[tangram_serialize(id = 2)]
	pub id: tg::grant::Id,

	#[tangram_serialize(id = 3)]
	pub permissions: tg::authorization::permission::Set,

	#[tangram_serialize(id = 4)]
	pub resource: tg::Id,

	#[tangram_serialize(id = 5)]
	pub subject: tg::authorization::Subject,
}
