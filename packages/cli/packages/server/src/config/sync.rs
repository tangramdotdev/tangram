use {
	super::{resolve_retry_with_default, resolve_service},
	tangram_cli_core::config::{
		SyncGet, SyncGetCheckout, SyncGetDatabase, SyncGetIndex, SyncGetQueue, SyncGetStore,
		SyncGetStoreObject, SyncOptions, SyncPut, SyncPutIndex, SyncPutQueue, SyncPutResolve,
		SyncPutStore,
	},
	tangram_server::config as server,
};

pub(super) fn resolve_sync(source: &SyncOptions) -> server::Sync {
	let mut target = server::Sync::default();
	if let Some(value) = source.progress_interval {
		target.progress_interval = value;
	}
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.message_channel_capacity {
		target.message_channel_capacity = value;
	}
	if let Some(value) = source.push_channel_capacity {
		target.push_channel_capacity = value;
	}
	if let Some(source) = source.get {
		target.get = resolve_sync_get(&source);
	}
	if let Some(source) = source.put {
		target.put = resolve_sync_put(&source);
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(source) = source.service {
		resolve_service(source, &mut target.service);
	}
	if let Some(value) = source.metadata_poll_interval {
		target.metadata_poll_interval = value;
	}
	if let Some(value) = source.permission_time_to_live {
		target.permission_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_touch {
		target.permission_time_to_touch = value;
	}
	if let Some(value) = source.max_frame_size {
		target.max_frame_size = value;
	}
	target
}

fn resolve_sync_get(source: &SyncGet) -> server::SyncGet {
	let mut target = server::SyncGet::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(source) = source.checkout {
		target.checkout = resolve_sync_get_checkout(source);
	}
	if let Some(value) = source.checkout_pointers {
		target.checkout_pointers = value;
	}
	if let Some(source) = source.database {
		target.database = resolve_sync_get_database(source);
	}
	if let Some(source) = source.index {
		target.index = resolve_sync_get_index(source);
	}
	if let Some(source) = source.queue {
		target.queue = resolve_sync_get_queue(source);
	}
	if let Some(source) = source.store {
		target.store = resolve_sync_get_store(&source);
	}
	target
}

fn resolve_sync_get_checkout(source: SyncGetCheckout) -> server::SyncGetCheckout {
	let mut target = server::SyncGetCheckout::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.max_read_handles {
		target.max_read_handles = value;
	}
	if let Some(value) = source.max_write_handles {
		target.max_write_handles = value;
	}
	target
}

fn resolve_sync_get_database(source: SyncGetDatabase) -> server::SyncGetDatabase {
	let mut target = server::SyncGetDatabase::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	target
}

fn resolve_sync_get_index(source: SyncGetIndex) -> server::SyncGetIndex {
	let mut target = server::SyncGetIndex::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_get_queue(source: SyncGetQueue) -> server::SyncGetQueue {
	let mut target = server::SyncGetQueue::default();
	if let Some(value) = source.checkout_batch_size {
		target.checkout_batch_size = value;
	}
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_get_store(source: &SyncGetStore) -> server::SyncGetStore {
	let mut target = server::SyncGetStore::default();
	if let Some(source) = source.fjall {
		target.fjall = resolve_sync_get_store_object(source, target.fjall);
	}
	if let Some(source) = source.lmdb {
		target.lmdb = resolve_sync_get_store_object(source, target.lmdb);
	}
	if let Some(source) = source.memory {
		target.memory = resolve_sync_get_store_object(source, target.memory);
	}
	if let Some(source) = source.rocksdb {
		target.rocksdb = resolve_sync_get_store_object(source, target.rocksdb);
	}
	if let Some(source) = source.scylla {
		target.scylla = resolve_sync_get_store_object(source, target.scylla);
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_get_store_object(
	source: SyncGetStoreObject,
	mut target: server::SyncGetStoreObject,
) -> server::SyncGetStoreObject {
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.object_max_batch {
		target.object_max_batch = value;
	}
	if let Some(value) = source.object_max_bytes {
		target.object_max_bytes = value;
	}
	target
}

fn resolve_sync_put(source: &SyncPut) -> server::SyncPut {
	let mut target = server::SyncPut::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(source) = source.index {
		target.index = resolve_sync_put_index(source);
	}
	if let Some(source) = source.queue {
		target.queue = resolve_sync_put_queue(source);
	}
	if let Some(source) = source.resolve {
		target.resolve = resolve_sync_put_resolve(source);
	}
	if let Some(source) = source.store {
		target.store = resolve_sync_put_store(source);
	}
	target
}

fn resolve_sync_put_index(source: SyncPutIndex) -> server::SyncPutIndex {
	let mut target = server::SyncPutIndex::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_put_queue(source: SyncPutQueue) -> server::SyncPutQueue {
	let mut target = server::SyncPutQueue::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_put_resolve(source: SyncPutResolve) -> server::SyncPutResolve {
	let mut target = server::SyncPutResolve::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.batch_timeout {
		target.batch_timeout = value;
	}
	target
}

fn resolve_sync_put_store(source: SyncPutStore) -> server::SyncPutStore {
	let mut target = server::SyncPutStore::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}
