use {
	super::{Retry, message_retry_default},
	std::{collections::BTreeSet, time::Duration},
	tangram_client::prelude::*,
};

#[derive(Clone, Debug)]
pub struct Scheduler {
	pub cache: SchedulerCache,

	pub defaults: SchedulerDefaults,

	/// Whether a restarted scheduler recovers its accepted requests from the index, or ends what its previous run left.
	pub durable: bool,

	/// The hosts of the sandboxes that the scheduler accepts, which a scheduler declines for any other host.
	pub hosts: BTreeSet<String>,

	/// The scheduler's ID, which stays the same when the scheduler restarts.
	pub id: Option<tg::scheduler::Id>,

	pub offers: SchedulerOffers,

	/// How long a server that enqueues sandboxes remembers a sandbox owner's ancestors, where zero reads them for every sandbox.
	pub owner_ancestors_time_to_live: Duration,

	/// The queue length at which the scheduler stops admitting sandboxes without a parent. Child sandboxes are admitted even when the queue is full.
	pub queue_capacity: usize,

	pub request: SchedulerRequest,

	pub restart_delay: Duration,

	pub runner_time_to_live: Duration,

	/// How long a request that no runner could fit stays queued before it fails, where zero rejects the request and `None` waits indefinitely.
	pub unplaceable_timeout: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct SchedulerOffers {
	pub max_failures: usize,

	pub max_pending: usize,

	pub max_pending_per_runner: usize,

	/// The retry for sending the offer of a boot to a runner again until the runner answers.
	pub retry: Retry,

	/// How long the scheduler waits for a runner to answer the offer of a boot before it sends the offer again.
	pub timeout: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct SchedulerDefaults {
	/// The CPU bounds for a sandbox that omits them, where an omitted maximum means no limit.
	pub cpu: tg::sandbox::Cpu,

	/// The memory bounds for a sandbox that omits them, where an omitted maximum means no limit.
	pub memory: tg::sandbox::Resource<u64>,

	/// The storage bounds for a sandbox that omits them, where an omitted maximum means no limit.
	pub storage: tg::sandbox::Resource<u64>,
}

#[derive(Clone, Debug)]
pub struct SchedulerCache {
	pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct SchedulerRequest {
	pub channel_capacity: usize,

	/// The maximum number of concurrent message publications.
	pub concurrency: usize,

	pub response_time_to_live: Duration,

	pub retry: Retry,

	pub timeout: Duration,
}

impl Scheduler {
	/// Get the default bounds for a sandbox's resources.
	#[must_use]
	pub fn default_capacity(&self) -> tg::runner::Capacity {
		tg::runner::Capacity {
			cpu: self.defaults.cpu,
			memory: self.defaults.memory,
			sandboxes: 1,
			storage: self.defaults.storage,
		}
	}
}

impl Default for Scheduler {
	fn default() -> Self {
		Self {
			cache: SchedulerCache::default(),
			defaults: SchedulerDefaults::default(),
			durable: false,
			hosts: BTreeSet::from([tg::host::current().to_owned()]),
			id: None,
			offers: SchedulerOffers::default(),
			owner_ancestors_time_to_live: Duration::from_mins(1),
			queue_capacity: default_scheduler_queue_capacity(),
			request: SchedulerRequest::default(),
			restart_delay: Duration::from_secs(1),
			runner_time_to_live: Duration::from_secs(10),
			unplaceable_timeout: Some(Duration::from_secs(10)),
		}
	}
}

impl Default for SchedulerOffers {
	fn default() -> Self {
		Self {
			max_failures: 8,
			max_pending: 256,
			max_pending_per_runner: 16,
			retry: message_retry_default(),
			timeout: Duration::from_secs(10),
		}
	}
}

impl Default for SchedulerCache {
	fn default() -> Self {
		Self {
			poll_interval: Duration::from_secs(1),
		}
	}
}

impl Default for SchedulerRequest {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			concurrency: 64,
			response_time_to_live: Duration::from_mins(1),
			retry: message_retry_default(),
			timeout: Duration::from_secs(10),
		}
	}
}

fn default_scheduler_queue_capacity() -> usize {
	1024
}
