use {
	super::{ClientProcessControl, Retry, Service},
	std::time::Duration,
};

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct Process {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub attach: Option<ProcessAttach>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub children: Option<ProcessChildren>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub control: Option<ClientProcessControl>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub control_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub control_service: Option<Service>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub id_proof_window: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub local_control_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub log: Option<ProcessLog>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(alias = "permission_ttl", default, skip_serializing_if = Option::is_none)]
	pub permission_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub permission_time_to_touch: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub push_retry: Option<Retry>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub spawn: Option<Spawn>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub status_wakeup_interval: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub stdio: Option<ProcessStdio>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub sync_channel_capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	pub time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(alias = "ttt", default, skip_serializing_if = Option::is_none)]
	pub time_to_touch: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct ProcessChildren {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub default_page_size: Option<u64>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub wakeup_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct ProcessLog {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub cache_partition_total: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub default_read_size: Option<u64>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct ProcessStdio {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub log_batch: Option<ProcessStdioLogBatch>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub open_retry: Option<Retry>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub open_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub relay: Option<StdioRelay>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub relay_retry: Option<Retry>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub retire_timeout: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub wakeup_interval: Option<Duration>,
}

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct ProcessAttach {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub high_priority_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub low_priority_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_operations: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_pending_messages: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_unacknowledged_responses: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub service: Option<Service>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub spawn_channel_capacity: Option<usize>,
}

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct ProcessStdioLogBatch {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_chunks: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub max_size: Option<usize>,
}

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct Spawn {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub authorization_batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub create_delay: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub host: Option<String>,
}

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
#[deser(deny_unknown_fields)]
pub struct StdioRelay {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub ack_delay: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub ack_threshold: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub message_overhead: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub retry: Option<Retry>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub window: Option<u64>,
}
