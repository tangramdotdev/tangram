use tangram_client::prelude::*;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(id = 0)]
	pub id: tg::runner::Id,

	#[tangram_serialize(id = 1)]
	pub runner: super::Runner,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct SchedulerArg {
	#[tangram_serialize(id = 0)]
	pub id: tg::runner::Id,

	#[tangram_serialize(id = 2)]
	pub scheduler: tg::scheduler::Id,
}
