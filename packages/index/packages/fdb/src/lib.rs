use {foundationdb as fdb, foundationdb_tuple as fdbt, std::sync::Arc, tangram_client::prelude::*};

mod ancestor;
mod capture;
mod checkout;
mod clean;
mod delegation;
mod error;
mod fragment;
mod group;
mod indexer;
mod key;
mod node;
mod object;
mod organization;
mod page;
mod permission;
mod process;
mod read;
mod runner;
mod sandbox;
mod scheduler;
mod secret;
mod tag;
#[cfg(test)]
mod tests;
mod transaction;
mod update;
mod usage;
mod user;
mod verify;
mod visible;
mod write;

pub(crate) use error::{propagate, retry};
pub(crate) use transaction::run;
pub(crate) use {
	key::{Key, Kind},
	transaction::Metrics,
};

pub struct Index {
	database: Arc<fdb::Database>,
	max_process_depth: Option<u64>,
	metrics: Metrics,
	object_permission_time_to_touch: std::time::Duration,
	partition_totals: PartitionTotals,
	process_permission_time_to_touch: std::time::Duration,
	read_sender: read::Sender,
	storage_relation_batch_size: usize,
	subspace: fdbt::Subspace,
	write_queue: write::queue::Handle,
}

pub struct Options {
	pub cleaning_partition_total: u64,
	pub cluster: std::path::PathBuf,
	pub fragment_size: usize,
	pub permissions_partition_total: u64,
	pub instance: Option<String>,
	pub max_process_depth: Option<u64>,
	pub object_permission_time_to_touch: std::time::Duration,
	pub process_permission_time_to_touch: std::time::Duration,
	pub storage_and_metadata_partition_total: u64,
	/// The maximum number of requests that a read task reads in one transaction.
	pub read_batch_size: usize,
	/// The number of read tasks, each of which reads the requests that wait in one transaction at a time.
	pub read_concurrency: usize,
	/// The maximum number of requests that wait for a read task.
	pub read_queue_size: usize,
	pub storage_relation_batch_size: usize,
	/// The maximum size in bytes of a transaction, or the FDB default when none is set.
	pub transaction_size_limit: Option<usize>,
	pub usage_aggregation_partition_total: u64,
	pub usage_propagation_partition_total: u64,
	pub verification: VerificationConfig,
	/// The number of write tasks, each of which applies the writes that wait in one transaction at a time.
	pub write_concurrency: usize,
	/// The maximum estimated bytes of the writes that wait for a write task.
	pub write_queue_size: usize,
	/// The estimated bytes of the keys and values that a transaction sets, at which a write task stops taking writes.
	pub write_transaction_size: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct VerificationConfig {
	pub concurrency: usize,
}

#[derive(Clone, Copy)]
pub(crate) struct PartitionTotals {
	pub cleaning: u64,
	pub permissions: u64,
	pub storage_and_metadata: u64,
	pub usage_aggregation: u64,
	pub usage_propagation: u64,
}

impl PartitionTotals {
	#[must_use]
	fn update(self, kind: tangram_index::update::Kind) -> u64 {
		match kind {
			tangram_index::update::Kind::Permission => self.permissions,
			tangram_index::update::Kind::StorageAndMetadata => self.storage_and_metadata,
			tangram_index::update::Kind::UsageAggregation => self.usage_aggregation,
			tangram_index::update::Kind::UsagePropagation => self.usage_propagation,
		}
	}
}

impl Index {
	pub fn new(options: &Options) -> tg::Result<Self> {
		Self::validate_options(options)?;

		let database = fdb::Database::new(Some(options.cluster.to_str().unwrap()))
			.map_err(|error| tg::error!(!error, "failed to open the foundationdb cluster"))?;

		// Set the size limit of the transactions that the database creates.
		if let Some(transaction_size_limit) = options.transaction_size_limit {
			let transaction_size_limit =
				i64::try_from(transaction_size_limit).map_err(|source| {
					tg::error!(!source, "the FDB index transaction size limit is too large")
				})?;
			database
				.set_option(fdb::options::DatabaseOption::TransactionSizeLimit(
					transaction_size_limit,
				))
				.map_err(|error| {
					tg::error!(!error, "failed to set the FDB index transaction size limit")
				})?;
		}

		let database = Arc::new(database);

		let subspace = match &options.instance {
			Some(instance) => fdbt::Subspace::from_bytes(instance.clone().into_bytes()),
			None => fdbt::Subspace::all(),
		};

		let partition_totals = PartitionTotals {
			cleaning: options.cleaning_partition_total,
			permissions: options.permissions_partition_total,
			storage_and_metadata: options.storage_and_metadata_partition_total,
			usage_aggregation: options.usage_aggregation_partition_total,
			usage_propagation: options.usage_propagation_partition_total,
		};

		let metrics = Metrics::new();

		// Spawn the read tasks.
		let (read_sender, read_receiver) = read::channel(options.read_queue_size);
		let arg = Arc::new(read::Arg {
			batch_size: options.read_batch_size,
			database: database.clone(),
			partition_totals,
			receiver: read_receiver,
			subspace: subspace.clone(),
			verification_concurrency: options.verification.concurrency,
		});
		for worker in 0..options.read_concurrency {
			tokio::spawn(Self::read_task(arg.clone(), worker));
		}

		// Spawn the write tasks.
		let write_queue = Arc::new(write::queue::Queue::new(options.write_queue_size));
		let arg = Arc::new(write::task::Arg {
			database: database.clone(),
			fragment_size: options.fragment_size,
			metrics: metrics.clone(),
			partition_totals,
			queue: write_queue.clone(),
			subspace: subspace.clone(),
			transaction_size: options.write_transaction_size,
		});
		for _ in 0..options.write_concurrency {
			tokio::spawn(Self::write_task(arg.clone()));
		}

		let index = Self {
			database,
			max_process_depth: options.max_process_depth,
			metrics,
			object_permission_time_to_touch: options.object_permission_time_to_touch,
			partition_totals,
			process_permission_time_to_touch: options.process_permission_time_to_touch,
			read_sender,
			storage_relation_batch_size: options.storage_relation_batch_size,
			subspace,
			write_queue: write::queue::Handle(write_queue),
		};

		Ok(index)
	}

	fn validate_options(options: &Options) -> tg::Result<()> {
		if options.verification.concurrency == 0 {
			return Err(tg::error!(
				"the FDB index verification concurrency must be greater than zero"
			));
		}
		for (name, partition_total) in [
			("cleaning", options.cleaning_partition_total),
			("permissions", options.permissions_partition_total),
			(
				"storage and metadata",
				options.storage_and_metadata_partition_total,
			),
			(
				"usage aggregation",
				options.usage_aggregation_partition_total,
			),
			(
				"usage propagation",
				options.usage_propagation_partition_total,
			),
		] {
			if partition_total == 0 {
				return Err(tg::error!(
					"the FDB index {name} partition total must be greater than zero"
				));
			}
		}
		if !(1..=100_000).contains(&options.fragment_size) {
			return Err(tg::error!(
				"the FDB index fragment size must be between 1 and 100000 bytes"
			));
		}
		if options.read_batch_size == 0 {
			return Err(tg::error!(
				"the FDB index read batch size must be greater than zero"
			));
		}
		if options.read_concurrency == 0 {
			return Err(tg::error!(
				"the FDB index read concurrency must be greater than zero"
			));
		}
		if options.read_queue_size == 0 {
			return Err(tg::error!(
				"the FDB index read queue size must be greater than zero"
			));
		}
		if options.storage_relation_batch_size == 0 {
			return Err(tg::error!(
				"the FDB index storage relation batch size must be greater than zero"
			));
		}
		if options.write_concurrency == 0 {
			return Err(tg::error!(
				"the FDB index write concurrency must be greater than zero"
			));
		}
		if options.write_queue_size == 0 {
			return Err(tg::error!(
				"the FDB index write queue size must be greater than zero"
			));
		}
		if options.write_transaction_size == 0 {
			return Err(tg::error!(
				"the FDB index write transaction size must be greater than zero"
			));
		}

		Ok(())
	}

	fn partition_for_node(
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		partition_total: u64,
	) -> u64 {
		let id_bytes = match id {
			tg::Either::Left(id) => id.to_bytes(),
			tg::Either::Right(id) => id.to_bytes(),
		};
		Self::partition_for_id(id_bytes.as_ref(), partition_total)
	}

	fn partition_for_id(id_bytes: &[u8], partition_total: u64) -> u64 {
		let len = id_bytes.len();
		let start = len.saturating_sub(8);
		let mut bytes = [0u8; 8];
		bytes[8 - (len - start)..].copy_from_slice(&id_bytes[start..]);
		u64::from_be_bytes(bytes) % partition_total
	}

	fn pack<T: fdbt::TuplePack>(subspace: &fdbt::Subspace, key: &T) -> Vec<u8> {
		subspace.pack(key)
	}

	fn pack_with_versionstamp<T: fdbt::TuplePack>(subspace: &fdbt::Subspace, key: &T) -> Vec<u8> {
		subspace.pack_with_versionstamp(key)
	}

	fn unpack<'a, T: fdbt::TupleUnpack<'a>>(
		subspace: &fdbt::Subspace,
		bytes: &'a [u8],
	) -> tg::Result<T> {
		subspace
			.unpack(bytes)
			.map_err(|error| tg::error!(!error, "failed to unpack key"))
	}

	pub async fn get_transaction_id(&self) -> tg::Result<u64> {
		let response = self
			.send_read_request(tangram_index::read::Request::GetTransactionId)
			.await?;
		let tangram_index::read::Response::GetTransactionId(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub async fn sync(&self) -> tg::Result<()> {
		Ok(())
	}

	#[must_use]
	pub fn cleaning_partition_total(&self) -> u64 {
		self.partition_totals.cleaning
	}

	#[must_use]
	pub fn permissions_partition_total(&self) -> u64 {
		self.partition_totals.permissions
	}

	#[must_use]
	pub fn storage_and_metadata_partition_total(&self) -> u64 {
		self.partition_totals.storage_and_metadata
	}

	#[must_use]
	pub fn usage_propagation_partition_total(&self) -> u64 {
		self.partition_totals.usage_propagation
	}
}

impl tangram_index::Index for Index {
	async fn advance_ancestor_paths(
		&self,
		paths: tangram_index::ancestors::Paths,
	) -> tg::Result<tangram_index::ancestors::Paths> {
		let request = tangram_index::read::Request::AncestorPaths(Box::new(paths));
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::AncestorPaths(paths) = response else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(*paths)
	}

	async fn read_verification_facts(
		&self,
		requests: Vec<tangram_index::verify::facts::Request>,
	) -> tg::Result<Vec<tangram_index::verify::facts::Output>> {
		self.read_verification_facts(requests).await
	}

	async fn contains_ids(&self, ids: &[tg::Id]) -> tg::Result<Vec<bool>> {
		self.contains_ids(ids).await
	}

	async fn list_children(
		&self,
		args: Vec<tangram_index::list::Arg>,
		principal: &tg::Principal,
	) -> tg::Result<Vec<Vec<tangram_index::list::Node>>> {
		let request = tangram_index::read::Request::ListChildren {
			args,
			principal: principal.clone(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::ListChildren(nodes) = response else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(nodes)
	}

	async fn visible(&self, ids: &[tg::Id], principal: &tg::Principal) -> tg::Result<Vec<bool>> {
		self.visible(ids, principal).await
	}

	async fn write(
		&self,
		arg: tangram_index::write::Arg,
	) -> tg::Result<tg::Result<Vec<tangram_index::write::Output>>> {
		self.write(arg).await
	}

	async fn try_get_ancestors(&self, id: &tg::Id) -> tg::Result<Option<Vec<tg::Id>>> {
		self.try_get_ancestors(id).await
	}

	async fn try_get_ids_for_specifiers(
		&self,
		specifiers: &[tg::Specifier],
	) -> tg::Result<Vec<Option<tg::Id>>> {
		self.try_get_ids_for_specifiers(specifiers).await
	}

	async fn get_subjects_for_principal(
		&self,
		principal: &tg::Principal,
	) -> tg::Result<Vec<tg::authorization::Subject>> {
		self.get_subjects_for_principal(principal).await
	}

	async fn try_get_specifiers_for_ids(
		&self,
		ids: &[tg::Id],
	) -> tg::Result<Vec<Option<tg::Specifier>>> {
		self.try_get_specifiers_for_ids(ids).await
	}

	async fn try_get_oldest_update_transaction_id(
		&self,
		kind: tangram_index::update::Kind,
		now: jiff::Timestamp,
	) -> tg::Result<Option<u64>> {
		self.try_get_oldest_update_transaction_id(kind, now).await
	}

	async fn update(
		&self,
		arg: tangram_index::update::Arg,
	) -> tg::Result<tangram_index::update::Output> {
		self.update(arg).await
	}

	async fn clean(
		&self,
		arg: tangram_index::clean::Arg,
	) -> tg::Result<tangram_index::clean::Output> {
		self.clean(arg).await
	}

	async fn get_transaction_id(&self) -> tg::Result<u64> {
		self.get_transaction_id().await
	}

	async fn sync(&self) -> tg::Result<()> {
		self.sync().await
	}

	fn cleaning_partition_total(&self) -> u64 {
		self.cleaning_partition_total()
	}

	fn permissions_partition_total(&self) -> u64 {
		self.permissions_partition_total()
	}

	fn storage_and_metadata_partition_total(&self) -> u64 {
		self.storage_and_metadata_partition_total()
	}

	fn usage_propagation_partition_total(&self) -> u64 {
		self.usage_propagation_partition_total()
	}
}
