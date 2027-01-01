use {
	super::{default_time_to_live, default_time_to_touch, service_default},
	std::time::Duration,
	tangram_client::prelude::*,
};

#[derive(Clone, Debug)]
pub struct Sync {
	pub channel_capacity: usize,
	pub get: SyncGet,
	pub max_frame_size: u64,
	pub message_channel_capacity: usize,
	pub metadata_poll_interval: Duration,
	pub permission_time_to_live: Duration,
	pub permission_time_to_touch: Duration,
	pub progress_interval: Duration,
	pub push_channel_capacity: usize,
	pub put: SyncPut,
	pub service: tangram_messenger::service::Options,
}

#[derive(Clone, Debug)]
pub struct SyncGet {
	pub channel_capacity: usize,
	pub checkout: SyncGetCheckout,
	pub checkout_pointers: bool,
	pub database: SyncGetDatabase,
	pub index: SyncGetIndex,
	pub queue: SyncGetQueue,
	pub root_linger: SyncGetRootLinger,
	pub store: SyncGetStore,
}

#[derive(Clone, Copy, Debug)]
pub struct SyncGetCheckout {
	pub batch_size: usize,
	pub channel_capacity: usize,
	pub max_read_handles: usize,
	pub max_write_handles: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct SyncGetDatabase {
	pub batch_size: usize,
}

#[derive(Clone, Debug)]
pub struct SyncGetIndex {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct SyncGetQueue {
	pub checkout_batch_size: usize,
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct SyncGetRootLinger {
	pub capacity: usize,
	pub duration: Duration,
}

#[derive(Clone, Debug)]
pub struct SyncGetStore {
	pub fjall: SyncGetStoreObject,
	pub lmdb: SyncGetStoreObject,
	pub memory: SyncGetStoreObject,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
	pub rocksdb: SyncGetStoreObject,
	pub scylla: SyncGetStoreObject,
}

#[derive(Clone, Debug, Default)]
pub struct SyncGetStoreObject {
	pub object_concurrency: usize,
	pub object_max_batch: usize,
	pub object_max_bytes: u64,
}

#[derive(Clone, Debug)]
pub struct SyncPut {
	pub channel_capacity: usize,
	pub index: SyncPutIndex,
	pub queue: SyncPutQueue,
	pub resolve: SyncPutResolve,
	pub store: SyncPutStore,
}

#[derive(Clone, Debug)]
pub struct SyncPutIndex {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct SyncPutQueue {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct SyncPutResolve {
	pub batch_size: usize,
	pub batch_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct SyncPutStore {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

impl Default for Sync {
	fn default() -> Self {
		Self {
			channel_capacity: 4096,
			get: SyncGet::default(),
			max_frame_size: tg::sync::Config::default().max_frame_size,
			message_channel_capacity: 256,
			metadata_poll_interval: Duration::from_secs(1),
			permission_time_to_live: default_time_to_live(),
			permission_time_to_touch: default_time_to_touch(),
			progress_interval: Duration::from_millis(100),
			push_channel_capacity: 1024,
			put: SyncPut::default(),
			service: service_default(),
		}
	}
}

impl Default for SyncGet {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			checkout: SyncGetCheckout::default(),
			checkout_pointers: true,
			database: SyncGetDatabase::default(),
			index: SyncGetIndex::default(),
			queue: SyncGetQueue::default(),
			root_linger: SyncGetRootLinger::default(),
			store: SyncGetStore::default(),
		}
	}
}

impl Default for SyncGetCheckout {
	fn default() -> Self {
		Self {
			batch_size: 64,
			channel_capacity: 64,
			max_read_handles: 32,
			max_write_handles: 32,
		}
	}
}

impl Default for SyncGetDatabase {
	fn default() -> Self {
		Self { batch_size: 128 }
	}
}

impl Default for SyncGetIndex {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncGetQueue {
	fn default() -> Self {
		Self {
			checkout_batch_size: 64,
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncGetRootLinger {
	fn default() -> Self {
		Self {
			capacity: 1024,
			duration: Duration::from_secs(60),
		}
	}
}

impl Default for SyncGetStore {
	fn default() -> Self {
		Self {
			fjall: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1_000,
				object_max_bytes: 1_000_000,
			},
			lmdb: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1_000,
				object_max_bytes: 1_000_000,
			},
			memory: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1,
				object_max_bytes: u64::MAX,
			},
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
			rocksdb: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1_000,
				object_max_bytes: 1_000_000,
			},
			scylla: SyncGetStoreObject {
				object_concurrency: 64,
				object_max_batch: 1_000,
				object_max_bytes: 65_536,
			},
		}
	}
}

impl Default for SyncPut {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			index: SyncPutIndex::default(),
			queue: SyncPutQueue::default(),
			resolve: SyncPutResolve::default(),
			store: SyncPutStore::default(),
		}
	}
}

impl Default for SyncPutIndex {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncPutQueue {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncPutResolve {
	fn default() -> Self {
		Self {
			batch_size: 16,
			batch_timeout: Duration::ZERO,
		}
	}
}

impl Default for SyncPutStore {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}
