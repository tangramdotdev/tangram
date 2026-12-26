use tangram_client::prelude::*;

pub mod push;
pub mod put;

#[derive(Clone, Debug, Default, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Runner {
	#[tangram_serialize(id = 0)]
	pub detached_sandboxes: Vec<DetachedSandbox>,
}

#[derive(Clone, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct DetachedSandbox {
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	#[tangram_serialize(id = 1)]
	pub id: tg::sandbox::Id,

	#[tangram_serialize(id = 2)]
	pub state: Vec<u8>,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct SchedulerSandbox {
	pub id: tg::sandbox::Id,
	pub request: Vec<u8>,
}

/// The record of a runner, which names the scheduler that the runner belongs to for its whole life.
#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct RunnerScheduler {
	#[tangram_serialize(id = 2)]
	pub scheduler: Option<tg::scheduler::Id>,

	#[tangram_serialize(id = 3)]
	pub sync: tg::Nonce,
}

impl Default for RunnerScheduler {
	fn default() -> Self {
		Self {
			scheduler: None,
			sync: tg::Nonce::new(),
		}
	}
}

impl std::fmt::Debug for DetachedSandbox {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("DetachedSandbox")
			.field("boot", &self.boot)
			.field("id", &self.id)
			.finish_non_exhaustive()
	}
}
