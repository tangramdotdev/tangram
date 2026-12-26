use {
	super::{Retry, Seconds},
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::{collections::BTreeSet, time::Duration},
	tangram_client::prelude::*,
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Scheduler {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<SchedulerCache>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub defaults: Option<SchedulerDefaults>,

	/// Whether a restarted scheduler recovers its accepted requests from the index, or ends what its previous run left. The default is false.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub durable: Option<bool>,

	/// The hosts of the sandboxes that the scheduler accepts, which defaults to the server's host.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub hosts: Option<BTreeSet<String>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::scheduler::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub offers: Option<SchedulerOffers>,

	/// How long a server that enqueues sandboxes remembers a sandbox owner's ancestors, where zero reads them for every sandbox.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "owner_ancestors_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "owner_ancestors_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub owner_ancestors_time_to_live: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request: Option<SchedulerRequest>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub restart_delay: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "runner_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "runner_ttl", default, skip_serializing_if = "Option::is_none")]
	pub runner_time_to_live: Option<Duration>,

	/// How long a request that no runner could fit stays queued before it fails, where zero rejects the request and null waits indefinitely.
	#[deser(default, skip_serializing_if = Option::is_none, deserialize_as = deser::adapters::FromInto<tg::update::Update<Seconds>>)]
	#[serde(
		default,
		skip_serializing_if = "Option::is_none",
		with = "serde_with::rust::unwrap_or_skip"
	)]
	pub unplaceable_timeout: Option<tg::update::Update<Seconds>>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SchedulerOffers {
	/// Discard a sandbox after this many failures to create it. An unanswered offer does not count as a failure.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_failures: Option<usize>,

	/// Limit the total number of offers awaiting a response.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pending: Option<usize>,

	/// Limit the number of pending offers to each runner.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pending_per_runner: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub timeout: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SchedulerDefaults {
	/// The CPU bounds for a sandbox that omits them, where an omitted maximum means no limit.
	#[serde_as(deserialize_as = "Option<tg::sandbox::StrictResource>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cpu: Option<tg::sandbox::Cpu>,

	/// The memory bounds for a sandbox that omits them, where an omitted maximum means no limit.
	#[serde_as(deserialize_as = "Option<tg::sandbox::StrictResource>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory: Option<tg::sandbox::Resource<u64>>,

	/// The storage bounds for a sandbox that omits them, where an omitted maximum means no limit.
	#[serde_as(deserialize_as = "Option<tg::sandbox::StrictResource>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage: Option<tg::sandbox::Resource<u64>>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SchedulerCache {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SchedulerRequest {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "response_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "response_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub response_time_to_live: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub timeout: Option<Duration>,
}

#[cfg(test)]
mod tests {
	use super::SchedulerDefaults;

	#[test]
	fn scheduler_resource_bounds_reject_unknown_fields() {
		for field in ["cpu", "memory", "storage"] {
			let value = serde_json::json!({(field): {"max": 4, "other": 1}});
			let error = serde_json::from_value::<SchedulerDefaults>(value).unwrap_err();
			assert!(error.to_string().contains("other"));
		}
	}
}
