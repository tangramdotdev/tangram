use {
	super::{resolve_capacity_threshold, resolve_retry_with_default},
	tangram_cli_core::config::{
		BoolOr, Indexer, IndexerArchiveQueue, IndexerBillingCleanup, IndexerCache, IndexerCapture,
		IndexerCleaning, IndexerDatabaseIndexQueue, IndexerEnqueue, IndexerIndexQueue,
		IndexerLogCache, IndexerObjectCache, IndexerPartitions, IndexerRequest, IndexerUpdate,
		IndexerUpdates,
	},
	tangram_server::config as server,
};

pub(super) fn resolve_indexer(source: &Indexer) -> server::Indexer {
	let mut target = server::Indexer::default();
	if let Some(value) = source.queue_checkpoint_interval {
		target.queue_checkpoint_interval = value;
	}
	if let Some(source) = source.archive_queue {
		target.archive_queue = resolve_indexer_archive_queue(source);
	}
	if let Some(source) = source.billing_cleanup {
		target.billing_cleanup = resolve_indexer_billing_cleanup(source);
	}
	if let Some(source) = source.cache {
		target.cache = resolve_indexer_cache(source);
	}
	if let Some(source) = source.capture {
		target.capture = resolve_indexer_capture(source);
	}
	if let Some(source) = source.cleaning {
		target.cleaning = resolve_indexer_cleaning(source);
	}
	if let Some(source) = source.database_index_queue {
		target.database_index_queue = resolve_indexer_database_index_queue(source);
	}
	if let Some(source) = source.enqueue {
		target.enqueue = resolve_indexer_enqueue(source);
	}
	if let Some(id) = &source.id {
		target.id = Some(id.clone());
	}
	if let Some(source) = source.index_queue {
		if let Some(default) = source.default {
			target.index_queue.default = resolve_indexer_index_queue(default);
		}
		if let Some(priority) = source.priority {
			target.index_queue.priority = resolve_indexer_index_queue(priority);
		}
	}
	if let Some(source) = source.log_cache {
		target.log_cache = resolve_indexer_log_cache(source);
	}
	if let Some(source) = source.object_cache {
		target.object_cache = resolve_indexer_object_cache(source);
	}
	if let Some(source) = source.request {
		target.request = resolve_indexer_request(source);
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(source) = source.updates {
		target.updates = resolve_indexer_updates(&source);
	}

	target
}

fn resolve_indexer_archive_queue(source: IndexerArchiveQueue) -> server::IndexerArchiveQueue {
	let mut target = server::IndexerArchiveQueue::default();
	if let Some(value) = source.capacity {
		target.capacity = value;
	}
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(value) = source.durable {
		target.durable = value;
	}
	if let Some(value) = source.read_batch_size {
		target.read_batch_size = value;
	}
	if let Some(value) = source.sequence_reservation_size {
		target.sequence_reservation_size = value;
	}
	if let Some(value) = source.write_concurrency {
		target.write_concurrency = value;
	}
	if let Some(source) = source.write_retry {
		target.write_retry = resolve_retry_with_default(source, target.write_retry);
	}
	target
}

fn resolve_indexer_index_queue(source: IndexerIndexQueue) -> server::IndexerIndexQueue {
	let mut target = server::IndexerIndexQueue::default();
	if let Some(value) = source.capacity {
		target.capacity = value;
	}
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(value) = source.durable {
		target.durable = value;
	}
	if let Some(value) = source.read_batch_size {
		target.read_batch_size = value;
	}
	if let Some(value) = source.sequence_reservation_size {
		target.sequence_reservation_size = value;
	}
	if let Some(value) = source.write_concurrency {
		target.write_concurrency = value;
	}
	target
}

fn resolve_indexer_enqueue(source: IndexerEnqueue) -> server::IndexerEnqueue {
	let mut target = server::IndexerEnqueue::default();
	if let Some(value) = source.request_size {
		target.request_size = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}

	target
}

fn resolve_indexer_billing_cleanup(source: IndexerBillingCleanup) -> server::IndexerBillingCleanup {
	let mut target = server::IndexerBillingCleanup::default();
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}
	if let Some(value) = source.webhook_time_to_live {
		target.webhook_time_to_live = value;
	}

	target
}

fn resolve_indexer_cache(source: IndexerCache) -> server::IndexerCache {
	let mut target = server::IndexerCache::default();
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}

	target
}

fn resolve_indexer_capture(source: BoolOr<IndexerCapture>) -> server::IndexerCapture {
	let mut target = server::IndexerCapture::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(value) = source.concurrency {
			target.concurrency = value;
		}
		if let Some(value) = source.delegation_time_to_live {
			target.delegation_time_to_live = value;
		}
		if let Some(value) = source.enqueue_batch_size {
			target.enqueue_batch_size = value;
		}
		if let Some(value) = source.max_nodes {
			target.max_nodes = value.finite().unwrap_or(usize::MAX);
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
		if let Some(value) = source.retry_delay {
			target.retry_delay = value;
		}
	}

	target
}

fn resolve_indexer_cleaning(source: BoolOr<IndexerCleaning>) -> server::IndexerCleaning {
	let mut target = server::IndexerCleaning::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(source) = source.capacity {
			target.capacity = Some(resolve_capacity_threshold(source));
		}
		if let Some(value) = source.concurrency {
			target.concurrency = value;
		}
		if let Some(source) = source.partitions {
			target.partitions = resolve_indexer_partitions(source);
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
	}

	target
}

fn resolve_indexer_database_index_queue(
	source: BoolOr<IndexerDatabaseIndexQueue>,
) -> server::IndexerDatabaseIndexQueue {
	let enabled = match source {
		BoolOr::Bool(enabled) => enabled,
		BoolOr::Value(IndexerDatabaseIndexQueue {}) => true,
	};
	server::IndexerDatabaseIndexQueue { enabled }
}

fn resolve_indexer_partitions(source: IndexerPartitions) -> server::IndexerPartitions {
	let mut target = server::IndexerPartitions::default();
	if let Some(value) = source.end {
		target.end = value;
	}
	if let Some(value) = source.start {
		target.start = value;
	}
	target
}

fn resolve_indexer_request(source: IndexerRequest) -> server::IndexerRequest {
	let mut target = server::IndexerRequest::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.wait_batch_size {
		target.wait_batch_size = value;
	}
	if let Some(value) = source.wait_concurrency {
		target.wait_concurrency = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}
	if let Some(value) = source.response_time_to_live {
		target.response_time_to_live = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.timeout {
		target.timeout = value;
	}
	target
}

fn resolve_indexer_log_cache(source: BoolOr<IndexerLogCache>) -> server::IndexerLogCache {
	let mut target = server::IndexerLogCache::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(value) = source.concurrency {
			target.concurrency = value;
		}
		if let Some(source) = source.partitions {
			target.partitions = resolve_indexer_partitions(source);
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
	}
	target
}

fn resolve_indexer_object_cache(source: IndexerObjectCache) -> server::IndexerObjectCache {
	let mut target = server::IndexerObjectCache::default();
	if let Some(source) = source.partitions {
		target.partitions = resolve_indexer_partitions(source);
	}

	target
}

fn resolve_indexer_updates(source: &IndexerUpdates) -> server::IndexerUpdates {
	let mut target = server::IndexerUpdates::default();
	if let Some(source) = source.permissions {
		target.permissions = resolve_indexer_update(source);
	}
	if let Some(value) = source.max_process_depth {
		target.max_process_depth = value.finite();
	}
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}
	if let Some(source) = source.storage_and_metadata {
		target.storage_and_metadata = resolve_indexer_update(source);
	}
	if let Some(source) = source.usage_aggregation {
		target.usage_aggregation = resolve_indexer_update(source);
	}
	if let Some(source) = source.usage_propagation {
		target.usage_propagation = resolve_indexer_update(source);
	}
	target
}

fn resolve_indexer_update(source: IndexerUpdate) -> server::IndexerUpdate {
	let mut target = server::IndexerUpdate::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(source) = source.partitions {
		target.partitions = resolve_indexer_partitions(source);
	}
	target
}
