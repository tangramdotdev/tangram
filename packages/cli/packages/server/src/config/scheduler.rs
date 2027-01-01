use {
	super::resolve_retry_with_default,
	tangram_cli_core::config::{Scheduler, SchedulerCache, SchedulerRequest},
	tangram_server::config as server,
};

pub(super) fn resolve_scheduler(source: &Scheduler) -> server::Scheduler {
	let mut target = server::Scheduler::default();
	if let Some(defaults) = source.defaults {
		if let Some(cpu) = defaults.cpu {
			target.defaults.cpu = cpu;
		}
		if let Some(memory) = defaults.memory {
			target.defaults.memory = memory;
		}
		if let Some(storage) = defaults.storage {
			target.defaults.storage = storage;
		}
	}
	target.id.clone_from(&source.id);
	if let Some(value) = source.durable {
		target.durable = value;
	}
	if let Some(value) = &source.hosts {
		target.hosts.clone_from(value);
	}
	if let Some(source) = source.cache {
		target.cache = resolve_scheduler_cache(source);
	}
	if let Some(source) = source.request {
		target.request = resolve_scheduler_request(source);
	}
	if let Some(value) = source.restart_delay {
		target.restart_delay = value;
	}
	if let Some(value) = source.queue_capacity {
		target.queue_capacity = value;
	}
	if let Some(value) = source.unplaceable_timeout {
		target.unplaceable_timeout = value.into_option().map(|value| value.0);
	}
	if let Some(source) = source.offers {
		if let Some(value) = source.max_failures {
			target.offers.max_failures = value.finite().unwrap_or(usize::MAX);
		}
		if let Some(value) = source.max_pending {
			target.offers.max_pending = value.finite().unwrap_or(usize::MAX);
		}
		if let Some(value) = source.max_pending_per_runner {
			target.offers.max_pending_per_runner = value.finite().unwrap_or(usize::MAX);
		}
		if let Some(source) = source.retry {
			target.offers.retry = resolve_retry_with_default(source, target.offers.retry);
		}
		if let Some(value) = source.timeout {
			target.offers.timeout = value;
		}
	}
	if let Some(value) = source.owner_ancestors_time_to_live {
		target.owner_ancestors_time_to_live = value;
	}
	if let Some(value) = source.runner_time_to_live {
		target.runner_time_to_live = value;
	}
	target
}

fn resolve_scheduler_cache(source: SchedulerCache) -> server::SchedulerCache {
	let mut target = server::SchedulerCache::default();
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}

	target
}

fn resolve_scheduler_request(source: SchedulerRequest) -> server::SchedulerRequest {
	let mut target = server::SchedulerRequest::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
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
