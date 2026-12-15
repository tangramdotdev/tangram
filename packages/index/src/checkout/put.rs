use {tangram_client::prelude::*, tangram_util::serde::is_default};

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(id = 0)]
	pub dependencies: Vec<tg::Id>,

	#[tangram_serialize(id = 1)]
	pub id: tg::Id,

	/// The token of the write that published the checkout's files.
	#[tangram_serialize(id = 4)]
	pub put: [u8; 16],

	/// Whether to delete the checkout's existing dependencies before putting the new ones.
	#[tangram_serialize(default, id = 3, skip_serializing_if = "is_default")]
	pub replace: bool,

	#[tangram_serialize(
		default,
		id = 5,
		skip_serializing_if = "tg::authorization::Tokens::is_empty"
	)]
	pub tokens: tg::authorization::Tokens,

	#[tangram_serialize(id = 2)]
	pub touched_at: i64,
}
