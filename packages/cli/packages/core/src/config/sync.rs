use {
	super::{Limit, Service},
	std::time::Duration,
};

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncOptions {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub get: Option<SyncGet>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_frame_size: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub message_channel_capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub metadata_poll_interval: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(alias = "permission_ttl", default, skip_serializing_if = Option::is_none)]
	pub permission_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub permission_time_to_touch: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub progress_interval: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub push_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub put: Option<SyncPut>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub service: Option<Service>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGet {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub checkout: Option<SyncGetCheckout>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub checkout_pointers: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub database: Option<SyncGetDatabase>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub index: Option<SyncGetIndex>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub queue: Option<SyncGetQueue>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub root_linger: Option<SyncGetRootLinger>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub store: Option<SyncGetStore>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGetCheckout {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_read_handles: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_write_handles: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGetDatabase {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub batch_size: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGetIndex {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGetQueue {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub checkout_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGetRootLinger {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub duration: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGetStore {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub fjall: Option<SyncGetStoreObject>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub lmdb: Option<SyncGetStoreObject>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub memory: Option<SyncGetStoreObject>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub rocksdb: Option<SyncGetStoreObject>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub scylla: Option<SyncGetStoreObject>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncGetStoreObject {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_max_batch: Option<Limit<usize>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_max_bytes: Option<Limit<u64>>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncPut {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub index: Option<SyncPutIndex>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub queue: Option<SyncPutQueue>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub resolve: Option<SyncPutResolve>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub store: Option<SyncPutStore>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncPutIndex {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncPutQueue {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncPutResolve {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub batch_timeout: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct SyncPutStore {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub object_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub process_concurrency: Option<usize>,
}
