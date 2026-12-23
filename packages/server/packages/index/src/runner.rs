use {super::Index, tangram_client::prelude::*};

impl Index {
	pub async fn delete_runner_push(
		&self,
		arg: tangram_index::runner::push::delete::Arg,
	) -> tg::Result<()> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.delete_runner_push(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.delete_runner_push(arg).await,
		}
	}

	pub async fn get_runner_pushes(
		&self,
		runner: &tg::runner::Id,
	) -> tg::Result<Vec<tangram_index::runner::push::Entry>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.get_runner_pushes(runner).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.get_runner_pushes(runner).await,
		}
	}

	pub async fn put_runner_push(
		&self,
		arg: tangram_index::runner::push::put::Arg,
	) -> tg::Result<()> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.put_runner_push(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.put_runner_push(arg).await,
		}
	}

	pub async fn get_scheduler_runners(
		&self,
		scheduler: &tg::scheduler::Id,
	) -> tg::Result<Vec<tg::runner::Id>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.get_scheduler_runners(scheduler).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.get_scheduler_runners(scheduler).await,
		}
	}

	pub async fn get_scheduler_processes(
		&self,
		scheduler: &tg::scheduler::Id,
	) -> tg::Result<Vec<tangram_index::scheduler::process::QueuedProcess>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.get_scheduler_processes(scheduler).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.get_scheduler_processes(scheduler).await,
		}
	}

	pub async fn get_scheduler_sandboxes(
		&self,
		scheduler: &tg::scheduler::Id,
	) -> tg::Result<Vec<tangram_index::runner::SchedulerSandbox>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.get_scheduler_sandboxes(scheduler).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.get_scheduler_sandboxes(scheduler).await,
		}
	}

	pub async fn try_get_runner(
		&self,
		runner: &tg::runner::Id,
	) -> tg::Result<Option<tangram_index::runner::Runner>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.try_get_runner(runner).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.try_get_runner(runner).await,
		}
	}

	pub async fn try_get_runner_scheduler(
		&self,
		runner: &tg::runner::Id,
	) -> tg::Result<Option<tangram_index::runner::RunnerScheduler>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.try_get_runner_scheduler(runner).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.try_get_runner_scheduler(runner).await,
		}
	}
}
