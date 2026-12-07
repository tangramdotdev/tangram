use tangram_client::prelude::*;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(id = 0)]
	pub ids: Vec<tg::Id>,

	#[tangram_serialize(id = 1)]
	pub time_to_touch: std::time::Duration,

	#[tangram_serialize(id = 2)]
	pub touched_at: i64,
}
