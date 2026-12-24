use {
	super::{resolve_retry_with_default, resolve_service},
	tangram_cli_core::config::{ClientProcessControl, Process, Spawn},
	tangram_client::prelude::*,
	tangram_server::config as server,
};

pub(super) fn resolve_process(source: Process) -> server::Process {
	let mut target = server::Process::default();
	if let Some(value) = source.control_channel_capacity {
		target.control_channel_capacity = value;
	}
	if let Some(source) = source.control_service {
		resolve_service(source, &mut target.control_service);
	}
	if let Some(source) = source.children {
		if let Some(value) = source.default_page_size {
			target.children.default_page_size = value;
		}
		if let Some(value) = source.wakeup_interval {
			target.children.wakeup_interval = value;
		}
	}
	if let Some(value) = source.id_proof_window {
		target.id_proof_window = value;
	}
	if let Some(value) = source.local_control_channel_capacity {
		target.local_control_channel_capacity = value;
	}
	if let Some(value) = source.sync_channel_capacity {
		target.sync_channel_capacity = value;
	}
	if let Some(source) = source.attach {
		if let Some(value) = source.high_priority_channel_capacity {
			target.attach.high_priority_channel_capacity = value;
		}
		if let Some(value) = source.low_priority_channel_capacity {
			target.attach.low_priority_channel_capacity = value;
		}
		if let Some(value) = source.max_operations {
			target.attach.max_operations = value;
		}
		if let Some(value) = source.spawn_channel_capacity {
			target.attach.spawn_channel_capacity = value;
		}
		if let Some(value) = source.max_pending_messages {
			target.attach.max_pending_messages = value;
		}
		if let Some(value) = source.max_unacknowledged_responses {
			target.attach.max_unacknowledged_responses = value;
		}
		if let Some(source) = source.service {
			resolve_service(source, &mut target.attach.service);
		}
	}
	if let Some(source) = source.control {
		target.control = resolve_client_process_control(source);
	}
	if let Some(source) = source.log {
		if let Some(value) = source.cache_partition_total {
			target.log.cache_partition_total = value;
		}
		if let Some(value) = source.default_read_size {
			target.log.default_read_size = value;
		}
		if let Some(value) = source.time_to_live {
			target.log.time_to_live = value;
		}
	}
	if let Some(value) = source.permission_time_to_live {
		target.permission_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_touch {
		target.permission_time_to_touch = value;
	}
	if let Some(source) = source.push_retry {
		target.push_retry = resolve_retry_with_default(source, target.push_retry);
	}
	if let Some(source) = source.spawn {
		target.spawn = resolve_spawn(source);
	}
	if let Some(value) = source.status_wakeup_interval {
		target.status_wakeup_interval = value;
	}
	if let Some(source) = source.stdio {
		if let Some(source) = source.log_batch {
			if let Some(value) = source.channel_capacity {
				target.stdio.log_batch.channel_capacity = value;
			}
			if let Some(value) = source.max_chunks {
				target.stdio.log_batch.max_chunks = value;
			}
			if let Some(value) = source.max_size {
				target.stdio.log_batch.max_size = value;
			}
		}
		if let Some(source) = source.open_retry {
			target.stdio.open_retry = resolve_retry_with_default(source, target.stdio.open_retry);
		}
		if let Some(value) = source.open_timeout {
			target.stdio.open_timeout = value;
		}
		if let Some(source) = source.relay {
			if let Some(value) = source.ack_delay {
				target.stdio.relay.ack_delay = value;
			}
			if let Some(value) = source.ack_threshold {
				target.stdio.relay.ack_threshold = value;
			}
			if let Some(value) = source.message_overhead {
				target.stdio.relay.message_overhead = value;
			}
			if let Some(value) = source.retry {
				target.stdio.relay.retry =
					resolve_retry_with_default(value, target.stdio.relay.retry.clone().into())
						.into();
			}
			if let Some(value) = source.window {
				target.stdio.relay.window = value;
			}
		}
		if let Some(source) = source.relay_retry {
			target.stdio.relay_retry = resolve_retry_with_default(source, target.stdio.relay_retry);
		}
		if let Some(value) = source.retire_timeout {
			target.stdio.retire_timeout = value;
		}
		if let Some(value) = source.wakeup_interval {
			target.stdio.wakeup_interval = value;
		}
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	if let Some(value) = source.time_to_touch {
		target.time_to_touch = value;
	}
	target
}

fn resolve_client_process_control(source: ClientProcessControl) -> tg::process::control::Config {
	let mut target = tg::process::control::Config::default();
	if let Some(value) = source.event_capacity {
		target.event_capacity = value;
	}
	if let Some(value) = source.inbox_time_to_live {
		target.inbox_time_to_live = value;
	}
	if let Some(value) = source.max_deliveries {
		target.max_deliveries = value;
	}
	if let Some(value) = source.max_untracked_messages {
		target.max_untracked_messages = value;
	}
	if let Some(value) = source.message_capacity {
		target.message_capacity = value;
	}
	if let Some(value) = source.resend_interval {
		target.resend_interval = value;
	}
	target
}

pub(super) fn resolve_spawn(source: Spawn) -> server::Spawn {
	let mut target = server::Spawn::default();
	if let Some(value) = source.authorization_batch_size {
		target.authorization_batch_size = value;
	}
	if let Some(value) = source.create_delay {
		target.create_delay = value;
	}
	target.host = source.host;
	target
}
