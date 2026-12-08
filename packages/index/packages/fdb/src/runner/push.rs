use {
	crate::{Index, Key, Kind},
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	futures::TryStreamExt as _,
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub async fn get_runner_pushes(
		&self,
		runner: &tg::runner::Id,
	) -> tg::Result<Vec<tangram_index::runner::push::Entry>> {
		let request = tangram_index::read::Request::GetRunnerPushes {
			runner: runner.clone(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::GetRunnerPushes(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub async fn put_runner_push(
		&self,
		arg: tangram_index::runner::push::put::Arg,
	) -> tg::Result<()> {
		let write = tangram_index::Write::PutRunnerPush(Box::new(arg));
		let arg = tangram_index::write::Arg {
			writes: vec![write],
		};
		self.write(arg).await??;

		Ok(())
	}

	pub async fn delete_runner_push(
		&self,
		arg: tangram_index::runner::push::delete::Arg,
	) -> tg::Result<()> {
		let write = tangram_index::Write::DeleteRunnerPush(Box::new(arg));
		let arg = tangram_index::write::Arg {
			writes: vec![write],
		};
		self.write(arg).await??;

		Ok(())
	}

	pub(crate) async fn get_runner_pushes_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		runner: &tg::runner::Id,
	) -> tg::Result<ControlFlow<Vec<tangram_index::runner::push::Entry>, fdb::FdbError>> {
		let runner = runner.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(Kind::RunnerPush.to_i32().unwrap(), runner.as_ref()),
		);
		let entry = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		let result = txn
			.get_ranges_keyvalues(entry, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let pushes = entries
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let Key::Runner(crate::runner::Key::RunnerPush {
					priority, sequence, ..
				}) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				let push = tangram_serialize::from_slice(entry.value())
					.map_err(|error| tg::error!(!error, "failed to decode the runner push"))?;
				let entry = tangram_index::runner::push::Entry {
					priority,
					push,
					sequence,
				};
				Ok(entry)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break(pushes))
	}

	pub(crate) async fn put_runner_push_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		arg: &tangram_index::runner::push::put::Arg,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let key = Key::Runner(crate::runner::Key::RunnerPush {
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let existing = crate::retry!(result);
		if let Some(existing) = existing {
			let existing =
				tangram_serialize::from_slice::<tangram_index::runner::push::Push>(&existing)
					.map_err(|error| tg::error!(!error, "failed to decode the runner push"))?;
			if existing.created_at != arg.push.created_at {
				let old_created_at_key = Key::Runner(crate::runner::Key::RunnerPushCreatedAt {
					created_at: existing.created_at,
					priority: arg.priority,
					runner: arg.runner.clone(),
					sequence: arg.sequence,
				});
				let old_created_at_key = Self::pack(subspace, &old_created_at_key);
				txn.clear(&old_created_at_key);
			}
		}
		let value = tangram_serialize::to_vec(&arg.push)
			.map_err(|error| tg::error!(!error, "failed to encode the runner push"))?;
		txn.set(&key, &value);
		let created_at_key = Key::Runner(crate::runner::Key::RunnerPushCreatedAt {
			created_at: arg.push.created_at,
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let created_at_key = Self::pack(subspace, &created_at_key);
		txn.set(&created_at_key, &[]);

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn delete_runner_push_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		arg: &tangram_index::runner::push::delete::Arg,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let key = Key::Runner(crate::runner::Key::RunnerPush {
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let Some(existing) = crate::retry!(result) else {
			return Ok(ControlFlow::Break(()));
		};
		let existing =
			tangram_serialize::from_slice::<tangram_index::runner::push::Push>(&existing)
				.map_err(|error| tg::error!(!error, "failed to decode the runner push"))?;
		txn.clear(&key);
		let created_at_key = Key::Runner(crate::runner::Key::RunnerPushCreatedAt {
			created_at: existing.created_at,
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let created_at_key = Self::pack(subspace, &created_at_key);
		txn.clear(&created_at_key);

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn try_get_oldest_runner_push_created_at(
		txn: &fdb::Transaction,
		subspace: &Subspace,
	) -> tg::Result<ControlFlow<Option<i64>, fdb::FdbError>> {
		let kind = Kind::RunnerPushCreatedAt.to_i32().unwrap();
		let begin = Self::pack(subspace, &(kind,));
		let end = Self::pack(subspace, &(kind.saturating_add(1),));
		let range = fdb::RangeOption {
			begin: fdb::KeySelector::first_greater_or_equal(begin),
			end: fdb::KeySelector::first_greater_or_equal(end),
			limit: Some(1),
			mode: fdb::options::StreamingMode::WantAll,
			..Default::default()
		};

		// Read without a snapshot, so that a push enqueued before the oldest one during the clean conflicts with the clean.
		let result = txn.get_range(&range, 1, false).await;
		let entries = crate::retry!(result);
		let Some(entry) = entries.first() else {
			return Ok(ControlFlow::Break(None));
		};
		let Key::Runner(crate::runner::Key::RunnerPushCreatedAt { created_at, .. }) =
			Self::unpack(subspace, entry.key())?
		else {
			return Err(tg::error!("expected a runner push created at key"));
		};

		Ok(ControlFlow::Break(Some(created_at)))
	}
}
