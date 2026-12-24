use {
	super::{BoolOr, CapacityThreshold, Retry},
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::time::Duration,
	tangram_client::prelude::*,
};

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Indexer {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub archive_queue: Option<IndexerArchiveQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub billing_cleanup: Option<IndexerBillingCleanup>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<IndexerCache>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capture: Option<BoolOr<IndexerCapture>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cleaning: Option<BoolOr<IndexerCleaning>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub database_index_queue: Option<BoolOr<IndexerDatabaseIndexQueue>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub enqueue: Option<IndexerEnqueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::indexer::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<IndexerIndexQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_cache: Option<BoolOr<IndexerLogCache>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_cache: Option<IndexerObjectCache>,

	/// Checkpoint the read positions of the durable index and archive queues at this interval.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_checkpoint_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request: Option<IndexerRequest>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub updates: Option<IndexerUpdates>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerArchiveQueue {
	/// The maximum number of archive writes to hold in memory for the archive write task. A request's archive writes beyond it are written to the cache's archive queue, from which the write task reads them. The default is 65,536.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<usize>,

	/// The capacity of the channel of requests to the archive queue task. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	/// The maximum number of concurrent archive queue item writes to the cache. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// Whether every archive write is written to the cache's archive queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts. The default is false.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub durable: Option<bool>,

	/// The maximum number of archive queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<u64>,

	/// The number of archive queue sequences to reserve in the index at once when the queue is durable. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sequence_reservation_size: Option<u64>,

	/// The maximum number of archive queue sequences whose writes the write task applies concurrently. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_concurrency: Option<usize>,

	/// The retry options of the archive write task's wait for an object put to reach the cache.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_retry: Option<Retry>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerIndexQueue {
	/// The maximum number of index writes to hold in memory for the index write task. A request's index writes beyond it are written to the cache's index queue, from which the write task reads them. The default is 65,536.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<usize>,

	/// The capacity of the channel of requests to the index queue task. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	/// The maximum number of concurrent index queue item writes to the cache. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// Whether every index write is written to the cache's index queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts. The default is false.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub durable: Option<bool>,

	/// The maximum number of index queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<u64>,

	/// The number of index queue sequences to reserve in the index at once when the queue is durable. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sequence_reservation_size: Option<u64>,

	/// The maximum number of index queue sequences whose writes the write task applies concurrently. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerEnqueue {
	/// The maximum number of encoded bytes of archive writes and index writes in each indexer request.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerBillingCleanup {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "webhook_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub webhook_time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerCache {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerCapture {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "delegation_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub delegation_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry_delay: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerCleaning {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<CapacityThreshold>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerDatabaseIndexQueue {}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerPartitions {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub end: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerRequest {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "response_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub response_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub wait_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerLogCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerObjectCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerUpdates {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_process_depth: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<IndexerUpdate>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_and_metadata: Option<IndexerUpdate>,

	/// The usage aggregation, whose partitions are usage partitions.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_aggregation: Option<IndexerUpdate>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_propagation: Option<IndexerUpdate>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerUpdate {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,
}
