use {
	crate::{Index, Key as IndexKey},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

mod aggregate;
mod compute;
mod expire;
mod get;
mod key;
mod put;
mod start;
pub(super) mod storage;

pub(super) use key::Key;

impl Index {
	pub async fn expire_usage(
		&self,
		arg: tangram_index::usage::expire::Arg,
	) -> tg::Result<tangram_index::usage::expire::Output> {
		let options = crate::transaction::Options {
			batch_priority: true,
			metrics: &self.metrics,
		};
		let subspace = self.subspace.clone();
		let partition_total = self.partition_totals.usage;
		let operation = async move |txn: &fdb::Transaction, _| {
			Self::expire_usage_with_transaction(txn, &subspace, &arg, partition_total).await
		};
		let output = crate::transaction::run_with_options(&self.database, options, operation)
			.await
			.map_err(crate::transaction::Error::into_error)?;

		Ok(output)
	}

	pub async fn aggregate_usage(
		&self,
		arg: tangram_index::usage::aggregate::Arg,
	) -> tg::Result<tangram_index::usage::aggregate::Output> {
		let options = crate::transaction::Options {
			batch_priority: true,
			metrics: &self.metrics,
		};
		let subspace = self.subspace.clone();
		let operation = async move |txn: &fdb::Transaction, _| {
			Self::aggregate_usage_with_transaction(txn, &subspace, &arg).await
		};
		let output = crate::transaction::run_with_options(&self.database, options, operation)
			.await
			.map_err(crate::transaction::Error::into_error)?;

		Ok(output)
	}

	pub async fn get_usage(
		&self,
		account: &tangram_index::usage::Account,
		period: tangram_index::usage::Period,
		now: jiff::Timestamp,
		delta_time_to_live: std::time::Duration,
	) -> tg::Result<tangram_index::usage::Aggregate> {
		let options = crate::transaction::Options {
			batch_priority: true,
			metrics: &self.metrics,
		};
		let subspace = self.subspace.clone();
		let account = account.clone();
		let partition_total = self.partition_totals.usage;
		let operation = async move |txn: &fdb::Transaction, _| {
			Self::get_usage_with_transaction(
				txn,
				&subspace,
				&account,
				period,
				now,
				delta_time_to_live,
				partition_total,
			)
			.await
		};
		let output = crate::transaction::run_with_options(&self.database, options, operation)
			.await
			.map_err(crate::transaction::Error::into_error)?;

		Ok(output)
	}

	pub async fn start_usage(&self, at: jiff::Timestamp) -> tg::Result<()> {
		let subspace = self.subspace.clone();
		crate::run(&self.database, async move |txn| {
			Self::start_usage_with_transaction(txn, &subspace, at).await
		})
		.await
		.map_err(|error| tg::error!(!error, "failed to start usage tracking"))?;

		Ok(())
	}

	async fn start_usage_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		at: jiff::Timestamp,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let result = Self::usage_started_with_transaction(txn, subspace).await;
		let started = crate::propagate!(result);
		if !started {
			let key = Self::pack(subspace, &IndexKey::Usage(crate::usage::Key::Started));
			let value = tangram_index::usage::serialize_timestamp(at.as_second());
			txn.set(&key, &value);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn usage_started_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let key = Self::pack(subspace, &IndexKey::Usage(crate::usage::Key::Started));
		let result = txn.get(&key, false).await;
		let value = crate::retry!(result);
		let started = value.is_some();

		Ok(ControlFlow::Break(started))
	}

	#[must_use]
	pub fn usage_partition_total(&self) -> u64 {
		self.partition_totals.usage
	}
}

impl tangram_index::usage::Index for Index {
	async fn expire_usage(
		&self,
		arg: tangram_index::usage::expire::Arg,
	) -> tg::Result<tangram_index::usage::expire::Output> {
		self.expire_usage(arg).await
	}

	async fn aggregate_usage(
		&self,
		arg: tangram_index::usage::aggregate::Arg,
	) -> tg::Result<tangram_index::usage::aggregate::Output> {
		self.aggregate_usage(arg).await
	}

	async fn get_usage(
		&self,
		account: &tangram_index::usage::Account,
		period: tangram_index::usage::Period,
		now: jiff::Timestamp,
		delta_time_to_live: std::time::Duration,
	) -> tg::Result<tangram_index::usage::Aggregate> {
		self.get_usage(account, period, now, delta_time_to_live)
			.await
	}

	async fn start_usage(&self, at: jiff::Timestamp) -> tg::Result<()> {
		self.start_usage(at).await
	}

	fn usage_partition_total(&self) -> u64 {
		self.usage_partition_total()
	}
}
