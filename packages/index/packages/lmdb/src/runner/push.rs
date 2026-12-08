use {
	crate::{Db, Index, Key, Kind},
	foundationdb_tuple as fdbt, heed as lmdb,
	num::ToPrimitive as _,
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

	pub(crate) fn get_runner_pushes_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		runner: &tg::runner::Id,
	) -> tg::Result<Vec<tangram_index::runner::push::Entry>> {
		let runner = runner.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(Kind::RunnerPush.to_i32().unwrap(), runner.as_ref()),
		);
		let iter = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to get the runner pushes"))?;
		iter.map(|entry| {
			let (key, value) =
				entry.map_err(|error| tg::error!(!error, "failed to read a runner push"))?;
			let key = Self::unpack(subspace, key)?;
			let Key::Runner(crate::runner::Key::RunnerPush {
				priority, sequence, ..
			}) = key
			else {
				return Err(tg::error!("unexpected key type"));
			};
			let push = tangram_serialize::from_slice(value)
				.map_err(|error| tg::error!(!error, "failed to decode the runner push"))?;
			let entry = tangram_index::runner::push::Entry {
				priority,
				push,
				sequence,
			};
			Ok(entry)
		})
		.collect()
	}

	pub(crate) fn put_runner_push_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::runner::push::put::Arg,
	) -> tg::Result<()> {
		let key = Key::Runner(crate::runner::Key::RunnerPush {
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let key = Self::pack(subspace, &key);
		if let Some(existing) = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the runner push"))?
		{
			let existing =
				tangram_serialize::from_slice::<tangram_index::runner::push::Push>(existing)
					.map_err(|error| tg::error!(!error, "failed to decode the runner push"))?;
			if existing.created_at != arg.push.created_at {
				let old_created_at_key = Key::Runner(crate::runner::Key::RunnerPushCreatedAt {
					created_at: existing.created_at,
					priority: arg.priority,
					runner: arg.runner.clone(),
					sequence: arg.sequence,
				});
				let old_created_at_key = Self::pack(subspace, &old_created_at_key);
				db.delete(transaction, &old_created_at_key)
					.map_err(|error| {
						tg::error!(!error, "failed to delete the runner push created at key")
					})?;
			}
		}
		let value = tangram_serialize::to_vec(&arg.push)
			.map_err(|error| tg::error!(!error, "failed to encode the runner push"))?;
		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, "failed to put the runner push"))?;
		let created_at_key = Key::Runner(crate::runner::Key::RunnerPushCreatedAt {
			created_at: arg.push.created_at,
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let created_at_key = Self::pack(subspace, &created_at_key);
		db.put(transaction, &created_at_key, &[])
			.map_err(|error| tg::error!(!error, "failed to put the runner push created at key"))?;

		Ok(())
	}

	pub(crate) fn delete_runner_push_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::runner::push::delete::Arg,
	) -> tg::Result<()> {
		let key = Key::Runner(crate::runner::Key::RunnerPush {
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let key = Self::pack(subspace, &key);
		let Some(existing) = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the runner push"))?
		else {
			return Ok(());
		};
		let existing = tangram_serialize::from_slice::<tangram_index::runner::push::Push>(existing)
			.map_err(|error| tg::error!(!error, "failed to decode the runner push"))?;
		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete the runner push"))?;
		let created_at_key = Key::Runner(crate::runner::Key::RunnerPushCreatedAt {
			created_at: existing.created_at,
			priority: arg.priority,
			runner: arg.runner.clone(),
			sequence: arg.sequence,
		});
		let created_at_key = Self::pack(subspace, &created_at_key);
		db.delete(transaction, &created_at_key).map_err(|error| {
			tg::error!(!error, "failed to delete the runner push created at key")
		})?;

		Ok(())
	}

	pub(crate) fn try_get_oldest_runner_push_created_at(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
	) -> tg::Result<Option<i64>> {
		let prefix = (Kind::RunnerPushCreatedAt.to_i32().unwrap(),);
		let prefix = Self::pack(subspace, &prefix);
		let entry = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to get the runner pushes"))?
			.next()
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to read a runner push"))?;
		let Some((key, _)) = entry else {
			return Ok(None);
		};
		let Key::Runner(crate::runner::Key::RunnerPushCreatedAt { created_at, .. }) =
			Self::unpack(subspace, key)?
		else {
			return Err(tg::error!("expected a runner push created at key"));
		};

		Ok(Some(created_at))
	}
}
