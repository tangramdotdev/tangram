use {
	super::{ClientProcessControl, Retry, Service},
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::time::Duration,
};

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Process {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub attach: Option<ProcessAttach>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub children: Option<ProcessChildren>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control: Option<ClientProcessControl>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_service: Option<Service>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id_proof_window: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub local_control_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log: Option<ProcessLog>,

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

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub push_retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub spawn: Option<Spawn>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub status_wakeup_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio: Option<ProcessStdio>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sync_channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttt", default, skip_serializing_if = "Option::is_none")]
	pub time_to_touch: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessChildren {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_page_size: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub wakeup_interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessLog {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache_partition_total: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_read_size: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessStdio {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_batch: Option<ProcessStdioLogBatch>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub open_retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub open_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub relay: Option<StdioRelay>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub relay_retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retire_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub wakeup_interval: Option<Duration>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessAttach {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub high_priority_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub low_priority_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_operations: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pending_messages: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_unacknowledged_responses: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub service: Option<Service>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub spawn_channel_capacity: Option<usize>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessStdioLogBatch {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_chunks: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Spawn {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub authorization_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub create_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub host: Option<String>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct StdioRelay {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ack_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ack_threshold: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_overhead: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub window: Option<u64>,
}
