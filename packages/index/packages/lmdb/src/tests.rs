mod ancestor;
mod capture;
mod checkout;
mod clean;
mod delegation;
mod indexer;
mod location;
mod node;
mod object;
mod page;
mod process;
mod propagation;
mod reader;
mod runner;
mod sandbox;
mod scheduler;
mod storage;
mod tag;
mod update;
mod usage;
mod verify;
mod versions;
mod write;

use super::{Config, Index};

/// The usage delta ttl that the tests aggregate and read usage with.
const USAGE_DELTA_TIME_TO_LIVE: std::time::Duration = std::time::Duration::from_hours(1);

/// Create the arg for an update of a kind that is not a usage aggregation.
pub(crate) fn update_arg(
	kind: tangram_index::update::Kind,
	batch_size: usize,
) -> tangram_index::update::Arg {
	tangram_index::update::Arg {
		batch_size,
		delta_time_to_live: USAGE_DELTA_TIME_TO_LIVE,
		kind,
		now: jiff::Timestamp::UNIX_EPOCH,
		partition_end: 1,
		partition_start: 0,
	}
}

/// Aggregate the usage through a time, and then get an account's usage for a period.
pub(crate) async fn get_usage(
	index: &Index,
	account: &tangram_index::usage::Account,
	period: tangram_index::usage::Period,
	now: jiff::Timestamp,
	delta_time_to_live: std::time::Duration,
) -> tangram_client::Result<tangram_index::usage::Aggregate> {
	loop {
		let arg = tangram_index::update::Arg {
			batch_size: 1_000,
			delta_time_to_live,
			kind: tangram_index::update::Kind::UsageAggregation,
			now,
			partition_end: index.usage_aggregation_partition_total,
			partition_start: 0,
		};
		if index.update(arg).await?.count == 0 {
			break;
		}
	}
	index.get_usage(account, period, now).await
}

fn new_index() -> (tempfile::TempDir, Index) {
	new_index_with_usage_aggregation_partition_total(1)
}

fn new_index_with_usage_aggregation_partition_total(
	usage_aggregation_partition_total: u64,
) -> (tempfile::TempDir, Index) {
	new_index_with_options(usage_aggregation_partition_total, std::time::Duration::ZERO)
}

fn new_index_with_permission_time_to_touch(
	time_to_touch: std::time::Duration,
) -> (tempfile::TempDir, Index) {
	new_index_with_options(1, time_to_touch)
}

fn new_index_with_options(
	usage_aggregation_partition_total: u64,
	permission_time_to_touch: std::time::Duration,
) -> (tempfile::TempDir, Index) {
	let dir = tempfile::TempDir::new().unwrap();
	let config = Config {
		map_size: 1 << 30,
		max_process_depth: None,
		max_readers: 1_000,
		object_permission_time_to_touch: permission_time_to_touch,
		path: dir.path().join("index"),
		posix_sem_prefix: None,
		process_data_fragment_size: 16,
		process_permission_time_to_touch: permission_time_to_touch,
		read_channel_capacity: 256,
		read_request_batch_size: 64,
		read_transaction_concurrency: 4,
		write_batches: tangram_index::write::Batches::uniform(1),
		usage_aggregation_partition_total,
		write_channel_capacity: 256,
	};
	let index = Index::new(&config).unwrap();
	let mut transaction = index.env.write_txn().unwrap();
	let key = Index::pack(
		&index.subspace,
		&crate::Key::Usage(crate::usage::Key::Started),
	);
	let value = tangram_index::usage::serialize_timestamp(i64::MIN);
	index.db.put(&mut transaction, &key, &value).unwrap();
	transaction.commit().unwrap();

	(dir, index)
}
