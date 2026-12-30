use tangram_client::prelude::*;

#[derive(Clone, Debug)]
pub enum Key {
	RunnerData(tg::runner::Id),
	RunnerPush {
		priority: tangram_index::runner::push::Priority,
		runner: tg::runner::Id,
		sequence: u64,
	},
	RunnerPushCreatedAt {
		created_at: i64,
		priority: tangram_index::runner::push::Priority,
		runner: tg::runner::Id,
		sequence: u64,
	},
	RunnerPushData {
		priority: tangram_index::runner::push::Priority,
		runner: tg::runner::Id,
		sequence: u64,
	},
	RunnerSandbox {
		runner: tg::runner::Id,
		sandbox: tg::sandbox::Id,
	},
	RunnerScheduler(tg::runner::Id),
	SchedulerRunner {
		runner: tg::runner::Id,
		scheduler: tg::scheduler::Id,
	},
	SandboxScheduler {
		sandbox: tg::sandbox::Id,
	},
	SchedulerProcess {
		process: tg::process::Id,
		scheduler: tg::scheduler::Id,
	},
	SchedulerProcessData {
		process: tg::process::Id,
		scheduler: tg::scheduler::Id,
	},
	SchedulerProcessDeletedAt {
		deleted_at: i64,
		process: tg::process::Id,
		scheduler: tg::scheduler::Id,
	},
	SchedulerSandboxData {
		sandbox: tg::sandbox::Id,
		scheduler: tg::scheduler::Id,
	},
}
