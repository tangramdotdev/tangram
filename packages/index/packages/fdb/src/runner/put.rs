use {
	crate::{Index, Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) async fn put_runner_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::runner::put::Arg,
		fragment_size: usize,
	) -> tg::Result<ControlFlow<tg::Result<()>, fdb::FdbError>> {
		let key = Key::Runner(crate::runner::Key::RunnerData(arg.id.clone()));
		let bytes = tangram_serialize::to_vec(&arg.runner)
			.map_err(|error| tg::error!(!error, "failed to encode the runner record"))?;
		Self::put_value(txn, subspace, &key, &bytes, fragment_size);

		Ok(ControlFlow::Break(Ok(())))
	}

	pub(crate) async fn put_runner_scheduler_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::runner::put::SchedulerArg,
	) -> tg::Result<ControlFlow<tg::Result<()>, fdb::FdbError>> {
		// Read the runner record in the mutation transaction.
		let key = Key::Runner(crate::runner::Key::RunnerScheduler(arg.id.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let bytes = crate::retry!(result);
		let mut existing = bytes
			.as_deref()
			.map(tangram_serialize::from_slice::<tangram_index::runner::RunnerScheduler>)
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to decode the runner record"))?
			.unwrap_or_default();

		// Reject a binding to another scheduler, because a runner belongs to the scheduler that it first connects to for its whole life.
		if existing
			.scheduler
			.as_ref()
			.is_some_and(|scheduler| *scheduler != arg.scheduler)
		{
			return Ok(ControlFlow::Break(Err(tg::error!(
				"the runner belongs to another scheduler"
			))));
		}

		// Record the runner under its scheduler.
		let scheduler_key = Key::Runner(crate::runner::Key::SchedulerRunner {
			runner: arg.id.clone(),
			scheduler: arg.scheduler.clone(),
		});
		txn.set(&Self::pack(subspace, &scheduler_key), &[]);

		// Store the runner's scheduler.
		existing.scheduler = Some(arg.scheduler.clone());
		let bytes = tangram_serialize::to_vec(&existing)
			.map_err(|error| tg::error!(!error, "failed to encode the runner record"))?;
		txn.set(&key, &bytes);

		Ok(ControlFlow::Break(Ok(())))
	}
}
