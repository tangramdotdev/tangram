use tangram_client::prelude::*;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(id = 0)]
	pub priority: super::Priority,

	#[tangram_serialize(id = 1)]
	pub push: super::Push,

	#[tangram_serialize(id = 2)]
	pub runner: tg::runner::Id,

	#[tangram_serialize(id = 3)]
	pub sequence: u64,
}
