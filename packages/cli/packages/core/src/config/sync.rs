use {
	super::{Retry, Service},
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::time::Duration,
};

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncOptions {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get: Option<SyncGet>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_frame_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub metadata_poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub permission_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permission_time_to_touch: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub push_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub put: Option<SyncPut>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub service: Option<Service>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGet {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout: Option<SyncGetCheckout>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout_pointers: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub database: Option<SyncGetDatabase>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index: Option<SyncGetIndex>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue: Option<SyncGetQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub store: Option<SyncGetStore>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetCheckout {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_read_handles: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_write_handles: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetDatabase {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetIndex {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetQueue {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetStore {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub fjall: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub lmdb: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub rocksdb: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub scylla: Option<SyncGetStoreObject>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetStoreObject {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_max_batch: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_max_bytes: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPut {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index: Option<SyncPutIndex>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue: Option<SyncPutQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub resolve: Option<SyncPutResolve>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub store: Option<SyncPutStore>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutIndex {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutQueue {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutResolve {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_timeout: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutStore {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}
