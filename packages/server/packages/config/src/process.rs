use {
	super::{
		Retry, default_process_permission_time_to_live, default_time_to_live,
		default_time_to_touch, service_default, sync_retry_default,
	},
	std::time::Duration,
	tangram_client::prelude::*,
};

#[derive(Clone, Debug)]
pub struct Process {
	pub attach: ProcessAttach,
	pub children: ProcessChildren,
	pub control: tg::process::control::Config,
	pub control_channel_capacity: usize,
	pub control_service: tangram_messenger::service::Options,
	pub id_proof_window: Duration,
	pub local_control_channel_capacity: usize,
	pub log: ProcessLog,
	pub permission_time_to_live: Duration,
	pub permission_time_to_touch: Duration,
	pub push_retry: Retry,
	pub spawn: Spawn,
	pub status_wakeup_interval: Duration,
	pub stdio: ProcessStdio,
	pub sync_channel_capacity: usize,
	pub time_to_live: Duration,
	pub time_to_touch: Duration,
}

#[derive(Clone, Debug)]
pub struct ProcessChildren {
	pub default_page_size: u64,
	pub wakeup_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct ProcessLog {
	pub cache_partition_total: u64,
	pub default_read_size: u64,
	pub time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct ProcessStdio {
	pub log_batch: ProcessStdioLogBatch,
	pub open_retry: Retry,
	pub open_timeout: Duration,
	pub relay: tangram_messenger::relay::Options,
	pub relay_retry: Retry,
	pub retire_timeout: Duration,
	pub wakeup_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct ProcessAttach {
	pub high_priority_channel_capacity: usize,
	pub low_priority_channel_capacity: usize,
	pub max_operations: usize,
	pub max_pending_messages: usize,
	pub max_unacknowledged_responses: usize,
	pub service: tangram_messenger::service::Options,
	pub spawn_channel_capacity: usize,
}

#[derive(Clone, Debug)]
pub struct ProcessStdioLogBatch {
	pub channel_capacity: usize,
	pub max_chunks: usize,
	pub max_size: usize,
}

#[derive(Clone, Debug)]
pub struct Spawn {
	pub authorization_batch_size: usize,
	pub create_delay: Duration,
	pub host: Option<String>,
}

impl Default for ProcessStdio {
	fn default() -> Self {
		Self {
			log_batch: ProcessStdioLogBatch::default(),
			open_retry: Retry {
				backoff: Duration::from_millis(10),
				jitter: Duration::from_millis(10),
				max_delay: Duration::from_secs(1),
				max_retries: u64::MAX,
			},
			open_timeout: Duration::from_secs(10),
			relay: tangram_messenger::relay::Options {
				ack_delay: Duration::from_millis(100),
				ack_threshold: 1024 * 1024,
				message_overhead: 512,
				retry: tangram_futures::retry::Options {
					backoff: Duration::from_millis(250),
					jitter: Duration::from_millis(50),
					max_delay: Duration::from_secs(1),
					max_retries: 10,
				},
				window: 2 * 1024 * 1024,
			},
			relay_retry: Retry {
				backoff: Duration::from_millis(100),
				jitter: Duration::from_millis(100),
				max_delay: Duration::from_secs(1),
				max_retries: 8,
			},
			retire_timeout: Duration::from_secs(10),
			wakeup_interval: Duration::from_mins(1),
		}
	}
}

impl Default for Process {
	fn default() -> Self {
		Self {
			attach: ProcessAttach::default(),
			children: ProcessChildren::default(),
			control: tg::process::control::Config::default(),
			control_channel_capacity: 512,
			control_service: service_default(),
			id_proof_window: Duration::from_mins(2),
			local_control_channel_capacity: 256,
			log: ProcessLog::default(),
			permission_time_to_live: default_process_permission_time_to_live(),
			permission_time_to_touch: default_time_to_touch(),
			push_retry: Retry {
				max_retries: 600,
				..sync_retry_default()
			},
			spawn: Spawn::default(),
			status_wakeup_interval: Duration::from_mins(1),
			stdio: ProcessStdio::default(),
			sync_channel_capacity: 1024,
			time_to_live: default_time_to_live(),
			time_to_touch: default_time_to_touch(),
		}
	}
}

impl Default for ProcessChildren {
	fn default() -> Self {
		Self {
			default_page_size: 256,
			wakeup_interval: Duration::from_mins(1),
		}
	}
}

impl Default for ProcessLog {
	fn default() -> Self {
		Self {
			cache_partition_total: 1,
			default_read_size: 4096,
			time_to_live: Duration::from_hours(1),
		}
	}
}

impl Default for ProcessAttach {
	fn default() -> Self {
		Self {
			high_priority_channel_capacity: 64,
			low_priority_channel_capacity: 16,
			max_operations: 64,
			max_pending_messages: 64,
			max_unacknowledged_responses: 196,
			service: service_default(),
			spawn_channel_capacity: 64,
		}
	}
}

impl Default for ProcessStdioLogBatch {
	fn default() -> Self {
		Self {
			channel_capacity: 128,
			max_chunks: 64,
			max_size: 32 * 1024,
		}
	}
}

impl Default for Spawn {
	fn default() -> Self {
		Self {
			authorization_batch_size: 16,
			create_delay: Duration::from_millis(10),
			host: None,
		}
	}
}
