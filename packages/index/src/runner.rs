use tangram_client::prelude::*;

pub mod push;
pub mod put;

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct SchedulerSandbox {
	pub id: tg::sandbox::Id,
	pub request: Vec<u8>,
}

/// The record of a runner, which names the scheduler that the runner belongs to for its whole life.
#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Runner {
	#[tangram_serialize(id = 2)]
	pub scheduler: Option<tg::scheduler::Id>,

	#[tangram_serialize(id = 3)]
	pub sync: tg::Nonce,
}

impl Default for Runner {
	fn default() -> Self {
		Self {
			scheduler: None,
			sync: tg::Nonce::new(),
		}
	}
}
