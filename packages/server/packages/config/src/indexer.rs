use {
	super::{CapacityThreshold, Retry, message_retry_default, queue_retry_default},
	std::time::Duration,
	tangram_client::prelude::*,
};

#[derive(Clone, Debug)]
pub struct Indexer {
	pub archive_queue: IndexerArchiveQueue,
	pub billing_cleanup: IndexerBillingCleanup,
	pub cache: IndexerCache,
	pub capture: IndexerCapture,
	pub cleaning: IndexerCleaning,
	pub database_index_queue: IndexerDatabaseIndexQueue,
	pub enqueue: IndexerEnqueue,
	pub id: Option<tg::indexer::Id>,
	pub index_queue: IndexerIndexQueues,
	pub log_cache: IndexerLogCache,
	pub object_cache: IndexerObjectCache,
	pub queue_checkpoint_interval: Duration,
	pub request: IndexerRequest,
	pub retry: Retry,
	pub updates: IndexerUpdates,
}

#[derive(Clone, Debug)]
pub struct IndexerArchiveQueue {
	/// The maximum number of archive writes to hold in memory for the archive write task. A request's archive writes beyond it are written to the cache's archive queue, from which the write task reads them.
	pub capacity: usize,

	/// The capacity of the channel of requests to the archive queue task.
	pub channel_capacity: usize,

	/// The maximum number of concurrent archive queue item writes to the cache.
	pub concurrency: usize,

	/// Whether every archive write is written to the cache's archive queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts.
	pub durable: bool,

	/// The maximum number of archive queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks.
	pub read_batch_size: u64,

	/// The number of archive queue sequences to reserve in the index at once when the queue is durable.
	pub sequence_reservation_size: u64,

	/// The maximum number of archive queue sequences whose writes the write task applies concurrently.
	pub write_concurrency: usize,

	/// The retry options of the archive write task's wait for an object put to reach the cache.
	pub write_retry: Retry,
}

#[derive(Clone, Debug, Default)]
pub struct IndexerIndexQueues {
	pub default: IndexerIndexQueue,
	pub priority: IndexerIndexQueue,
}

#[derive(Clone, Debug)]
pub struct IndexerIndexQueue {
	/// The maximum number of index writes to hold in memory for the index write task. A request's index writes beyond it are written to the cache's index queue, from which the write task reads them.
	pub capacity: usize,

	/// The capacity of the channel of requests to the index queue task.
	pub channel_capacity: usize,

	/// The maximum number of concurrent index queue item writes to the cache.
	pub concurrency: usize,

	/// Whether every index write is written to the cache's index queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts.
	pub durable: bool,

	/// The maximum number of index queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks.
	pub read_batch_size: u64,

	/// The number of index queue sequences to reserve in the index at once when the queue is durable.
	pub sequence_reservation_size: u64,

	/// The maximum number of index queue sequences whose writes the write task applies concurrently.
	pub write_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct IndexerBillingCleanup {
	pub poll_interval: Duration,
	pub webhook_time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerEnqueue {
	/// The maximum number of encoded bytes of archive writes and index writes in each indexer request.
	pub request_size: usize,

	pub retry: Retry,
}

#[derive(Clone, Debug)]
pub struct IndexerCache {
	pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerCapture {
	pub batch_size: usize,

	pub concurrency: usize,

	pub delegation_time_to_live: Duration,

	pub enabled: bool,

	/// Maximum roots in a capture queue entry.
	pub enqueue_batch_size: usize,

	/// The maximum number of nodes whose permissions one capture verifies.
	pub max_nodes: usize,

	pub poll_interval: Duration,

	pub retry_delay: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerCleaning {
	pub batch_size: usize,
	pub capacity: Option<CapacityThreshold>,
	pub concurrency: usize,
	pub enabled: bool,
	pub partitions: IndexerPartitions,
	pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerDatabaseIndexQueue {
	pub enabled: bool,
}

#[derive(Clone, Debug)]
pub struct IndexerPartitions {
	pub end: u64,
	pub start: u64,
}

#[derive(Clone, Debug)]
pub struct IndexerRequest {
	pub channel_capacity: usize,

	/// The maximum number of concurrent message publications.
	pub concurrency: usize,

	pub poll_interval: Duration,

	pub response_time_to_live: Duration,

	pub retry: Retry,

	pub timeout: Duration,

	/// Maximum number of ready requests to collect without waiting for more.
	pub wait_batch_size: usize,

	/// Maximum number of batches waiting for writes concurrently.
	pub wait_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct IndexerLogCache {
	pub batch_size: usize,
	pub concurrency: usize,
	pub enabled: bool,
	pub partitions: IndexerPartitions,
	pub poll_interval: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct IndexerObjectCache {
	pub partitions: IndexerPartitions,
}

#[derive(Clone, Debug)]
pub struct IndexerUpdates {
	pub max_process_depth: Option<u64>,

	pub permissions: IndexerUpdate,

	pub poll_interval: Duration,

	pub storage_and_metadata: IndexerUpdate,

	/// The usage aggregation, whose partitions are usage partitions.
	pub usage_aggregation: IndexerUpdate,

	pub usage_propagation: IndexerUpdate,
}

#[derive(Clone, Debug)]
pub struct IndexerUpdate {
	pub batch_size: usize,
	pub concurrency: usize,
	pub partitions: IndexerPartitions,
}

impl Default for Indexer {
	fn default() -> Self {
		let retry = tangram_futures::retry::Options {
			backoff: Duration::from_secs(1),
			jitter: Duration::ZERO,
			max_delay: Duration::from_secs(1),
			max_retries: u64::MAX,
		};
		Self {
			archive_queue: IndexerArchiveQueue::default(),
			billing_cleanup: IndexerBillingCleanup::default(),
			cache: IndexerCache::default(),
			capture: IndexerCapture::default(),
			cleaning: IndexerCleaning::default(),
			database_index_queue: IndexerDatabaseIndexQueue::default(),
			enqueue: IndexerEnqueue::default(),
			id: None,
			index_queue: IndexerIndexQueues::default(),
			log_cache: IndexerLogCache::default(),
			object_cache: IndexerObjectCache::default(),
			queue_checkpoint_interval: Duration::from_secs(1),
			request: IndexerRequest::default(),
			retry: retry.into(),
			updates: IndexerUpdates::default(),
		}
	}
}

impl Default for IndexerArchiveQueue {
	fn default() -> Self {
		Self {
			capacity: 65_536,
			channel_capacity: 1024,
			concurrency: 64,
			durable: false,
			read_batch_size: 1024,
			sequence_reservation_size: 1024,
			write_concurrency: 64,
			write_retry: queue_retry_default(),
		}
	}
}

impl Default for IndexerIndexQueue {
	fn default() -> Self {
		Self {
			capacity: 65_536,
			channel_capacity: 1024,
			concurrency: 64,
			durable: false,
			read_batch_size: 1024,
			sequence_reservation_size: 1024,
			write_concurrency: 64,
		}
	}
}

impl Default for IndexerBillingCleanup {
	fn default() -> Self {
		Self {
			poll_interval: Duration::from_hours(1),
			webhook_time_to_live: Duration::from_hours(35 * 24),
		}
	}
}

impl Default for IndexerEnqueue {
	fn default() -> Self {
		Self {
			request_size: 768 * 1024,
			retry: message_retry_default(),
		}
	}
}

impl Default for IndexerCache {
	fn default() -> Self {
		Self {
			poll_interval: Duration::from_secs(1),
		}
	}
}

impl Default for IndexerCapture {
	fn default() -> Self {
		Self {
			batch_size: 16,
			concurrency: 4,
			delegation_time_to_live: Duration::from_hours(168),
			enabled: true,
			enqueue_batch_size: 64,
			max_nodes: 65_536,
			poll_interval: Duration::from_secs(1),
			retry_delay: Duration::from_secs(1),
		}
	}
}

impl Default for IndexerCleaning {
	fn default() -> Self {
		Self {
			batch_size: 1024,
			capacity: None,
			concurrency: 1,
			enabled: true,
			partitions: IndexerPartitions::default(),
			poll_interval: Duration::from_secs(1),
		}
	}
}

impl Default for IndexerDatabaseIndexQueue {
	fn default() -> Self {
		Self { enabled: true }
	}
}

impl Default for IndexerPartitions {
	fn default() -> Self {
		Self { end: 1, start: 0 }
	}
}

impl Default for IndexerRequest {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			concurrency: 64,
			poll_interval: Duration::from_millis(10),
			response_time_to_live: Duration::from_mins(1),
			retry: message_retry_default(),
			timeout: Duration::from_secs(1),
			wait_batch_size: 1024,
			wait_concurrency: 128,
		}
	}
}

impl Default for IndexerLogCache {
	fn default() -> Self {
		Self {
			batch_size: 1024,
			concurrency: 1,
			enabled: true,
			partitions: IndexerPartitions::default(),
			poll_interval: Duration::from_mins(1),
		}
	}
}

impl Default for IndexerUpdates {
	fn default() -> Self {
		Self {
			max_process_depth: Some(1024),
			permissions: IndexerUpdate::default(),
			poll_interval: Duration::from_millis(100),
			storage_and_metadata: IndexerUpdate::default(),
			usage_aggregation: IndexerUpdate::default(),
			usage_propagation: IndexerUpdate::default(),
		}
	}
}

impl Default for IndexerUpdate {
	fn default() -> Self {
		Self {
			batch_size: 1024,
			concurrency: 1,
			partitions: IndexerPartitions::default(),
		}
	}
}
