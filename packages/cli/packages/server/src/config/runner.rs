use {
	super::{required, resolve_bool_or},
	tangram_cli_core::config::{
		CloudHypervisorBackend, Dax, FilesystemProjectIds, IdMap, JavaScript, JavaScriptEngine,
		Limit, Runner, RunnerBackend, RunnerResources,
	},
	tangram_client::prelude::*,
	tangram_server::config as server,
};

pub(super) fn resolve_runner(source: Runner) -> tg::Result<server::Runner> {
	// Create the default runner configuration.
	let mut target = server::Runner::default();

	// Apply the capacity and channel settings.
	if let Some(value) = source.cpu_affinity {
		target.cpu_affinity = value;
	}
	if let Some(value) = source.control_channel_capacity {
		target.control_channel_capacity = value;
	}
	if let Some(source) = source.control_service {
		super::resolve_service(source, &mut target.control_service);
	}
	if let Some(value) = source.overcommit {
		target.overcommit = value;
	}
	if let Some(source) = source.log {
		if let Some(value) = source.buffer_size {
			target.log.buffer_size = value;
		}
		if let Some(value) = source.channel_capacity {
			target.log.channel_capacity = value;
		}
	}
	if let Some(value) = source.process_control_channel_capacity {
		target.process_control_channel_capacity = value;
	}
	if let Some(source) = source.progress {
		if let Some(value) = source.channel_capacity {
			target.progress.channel_capacity = value;
		}
		if let Some(value) = source.log_delay {
			target.progress.log_delay = value;
		}
		if let Some(value) = source.log_interval {
			target.progress.log_interval = value;
		}
		if let Some(value) = source.update_interval {
			target.progress.update_interval = value;
		}
	}
	if let Some(value) = source.sandbox_channel_capacity {
		target.sandbox_channel_capacity = value;
	}
	if let Some(value) = source.memory_sampling_interval {
		target.memory_sampling_interval = value;
	}

	// Resolve the backend and resource settings.
	if let Some(source) = source.backend {
		target.backend = resolve_runner_backend(source)?;
	}
	if let Some(source) = source.resources {
		target.resources = resolve_runner_resources(&source)?;
	}
	if let Some(source) = source.javascript {
		target.javascript = resolve_javascript(source);
	}

	// Apply the runner lifecycle settings.
	if let Some(value) = source.heartbeat_interval {
		target.heartbeat_interval = value;
	}
	if let Some(value) = source.process_state_time_to_live {
		target.process_state_time_to_live = value;
	}
	if let Some(value) = source.push_concurrency {
		target.push_concurrency = value.finite();
	}
	if let Some(value) = source.restart_delay {
		target.restart_delay = value;
	}
	if let Some(value) = source.sandbox_pool_size {
		target.sandbox_pool_size = Some(value);
	}
	if let Some(value) = source.sandbox_state_time_to_live {
		target.sandbox_state_time_to_live = value;
	}
	if let Some(value) = source.scheduler_time_to_live {
		target.scheduler_time_to_live = value;
	}
	if let Some(source) = source.stdio {
		if let Some(value) = source.buffer_chunks {
			target.stdio.buffer_chunks = value;
		}
		if let Some(value) = source.buffer_size {
			target.stdio.buffer_size = value;
		}
		if let Some(value) = source.drain_timeout {
			target.stdio.drain_timeout = value;
		}
		if let Some(value) = source.drained_time_to_live {
			target.stdio.drained_time_to_live = value;
		}
	}
	if let Some(value) = source.stopped_sandbox_interval {
		target.stopped_sandbox_interval = value;
	}
	if let Some(value) = source.stopped_sandbox_report_batch_size {
		target.stopped_sandbox_report_batch_size = value;
	}
	if let Some(capacity) = source.capacity {
		target.capacity = server::RunnerCapacity {
			cpus: capacity.cpus,
			memory: capacity.memory,
			sandboxes: capacity.sandboxes,
			storage: capacity.storage,
		};
	}
	if let Some(value) = source.id {
		target.id = Some(value);
	}
	if let Some(value) = source.remote {
		target.remote = Some(value);
	}
	if let Some(value) = source.token {
		target.token = Some(value);
	}

	Ok(target)
}

fn resolve_runner_backend(source: RunnerBackend) -> tg::Result<server::RunnerBackend> {
	let backend = match source {
		RunnerBackend::Builtin(source) => {
			let ids = match (source.uid_map, source.gid_map) {
				(Some(uid), Some(gid)) => server::Ids::Mapped(server::IdMaps {
					gid: resolve_runner_id_map(gid, "/usr/bin/newgidmap"),
					uid: resolve_runner_id_map(uid, "/usr/bin/newuidmap"),
				}),
				(None, None) if source.subordinate_ids.unwrap_or(true) => server::Ids::Detect,
				(None, None) => server::Ids::Single,
				(Some(_), None) | (None, Some(_)) => {
					return Err(tg::error!(
						"builtin uid and gid maps must be configured together"
					));
				},
			};
			let config = server::BuiltinBackend {
				harden: source.harden.unwrap_or_default(),
				ids,
				max_filesystem_inodes: source.max_filesystem_inodes.and_then(Limit::finite),
				max_filesystem_size: source.max_filesystem_size.and_then(Limit::finite),
				max_open_files: source.max_open_files.and_then(Limit::finite),
				seccomp: source.seccomp,
				storage_limits: source.storage_limits.unwrap_or_default(),
			};
			server::RunnerBackend::Builtin(config)
		},
		RunnerBackend::Bubblewrap(source) => {
			let config = server::BubblewrapBackend {
				harden: source.harden.unwrap_or_default(),
				max_filesystem_inodes: source.max_filesystem_inodes.and_then(Limit::finite),
				max_filesystem_size: source.max_filesystem_size.and_then(Limit::finite),
				max_open_files: source.max_open_files.and_then(Limit::finite),
				path: source.path.unwrap_or_else(|| "bwrap".into()),
				seccomp: source.seccomp,
				storage_limits: source.storage_limits.unwrap_or_default(),
			};
			server::RunnerBackend::Bubblewrap(config)
		},
		RunnerBackend::CloudHypervisor(source) => {
			server::RunnerBackend::CloudHypervisor(resolve_cloud_hypervisor_backend(source)?)
		},
		RunnerBackend::Gvisor(source) => {
			let config = server::GvisorBackend {
				harden: source.harden.unwrap_or_default(),
				max_filesystem_inodes: source.max_filesystem_inodes.and_then(Limit::finite),
				max_filesystem_size: source.max_filesystem_size.and_then(Limit::finite),
				max_open_files: source.max_open_files.and_then(Limit::finite),
				path: source.path.unwrap_or_else(|| "runsc".into()),
				platform: source.platform,
				storage_limits: source.storage_limits.unwrap_or_default(),
			};
			server::RunnerBackend::Gvisor(config)
		},
		RunnerBackend::Seatbelt {} => server::RunnerBackend::Seatbelt,
	};
	Ok(backend)
}

fn resolve_runner_resources(source: &RunnerResources) -> tg::Result<server::RunnerResources> {
	let filesystem_project_ids = source
		.filesystem_project_ids
		.map(resolve_filesystem_project_ids)
		.transpose()?
		.unwrap_or_default();
	let target = server::RunnerResources {
		filesystem_project_ids,
		max_duration: source
			.max_duration
			.and_then(Limit::finite)
			.map(|seconds| seconds.0),
		max_pids: source.max_pids.and_then(Limit::finite),
	};
	Ok(target)
}

fn resolve_runner_id_map(source: IdMap, helper: &str) -> server::IdMap {
	server::IdMap {
		count: source.count.unwrap_or(65_536),
		helper: source.helper.unwrap_or_else(|| helper.into()),
		host: source.host,
	}
}

fn resolve_filesystem_project_ids(
	source: FilesystemProjectIds,
) -> tg::Result<server::FilesystemProjectIds> {
	let count = required(
		source.count,
		"runner.resources.filesystem_project_ids.count",
	)?;
	let start = required(
		source.start,
		"runner.resources.filesystem_project_ids.start",
	)?;
	let target = server::FilesystemProjectIds { count, start };
	Ok(target)
}

fn resolve_javascript(source: JavaScript) -> server::JavaScript {
	let mut target = server::JavaScript::default();
	if let Some(value) = source.engine {
		target.engine = resolve_javascript_engine(value);
	}
	target
}

fn resolve_javascript_engine(source: JavaScriptEngine) -> server::JavaScriptEngine {
	match source {
		JavaScriptEngine::Auto => server::JavaScriptEngine::Auto,
		JavaScriptEngine::QuickJs => server::JavaScriptEngine::QuickJs,
		JavaScriptEngine::V8 => server::JavaScriptEngine::V8,
	}
}

fn resolve_cloud_hypervisor_backend(
	source: CloudHypervisorBackend,
) -> tg::Result<server::CloudHypervisorBackend> {
	let dax = match source.dax {
		Some(source) => resolve_bool_or(source, |source| Ok(resolve_dax(source)))?,
		None => Some(server::Dax::default()),
	};
	let kernel_path = required(source.kernel_path, "runner.backend.kernel_path")?;
	let default = server::CloudHypervisorBackend::default();
	let target = server::CloudHypervisorBackend {
		cloud_hypervisor_path: source.cloud_hypervisor_path,
		dax,
		kernel_path,
		listener_port: source.listener_port.unwrap_or(default.listener_port),
		max_cpu: source.max_cpu.unwrap_or(default.max_cpu),
		max_memory: source.max_memory.unwrap_or(default.max_memory),
		network_interface_timeout: source
			.network_interface_timeout
			.unwrap_or(default.network_interface_timeout),
		ready_timeout: source.ready_timeout.unwrap_or(default.ready_timeout),
		serial_connect_interval: source
			.serial_connect_interval
			.unwrap_or(default.serial_connect_interval),
		serial_connect_timeout: source
			.serial_connect_timeout
			.unwrap_or(default.serial_connect_timeout),
		snapshot: source.snapshot,
		snapshot_cpu: source.snapshot_cpu.unwrap_or(default.snapshot_cpu),
		snapshot_memory: source.snapshot_memory.unwrap_or(default.snapshot_memory),
	};

	Ok(target)
}

fn resolve_dax(source: Dax) -> server::Dax {
	let mut target = server::Dax::default();
	if let Some(value) = source.window_size {
		target.window_size = value;
	}
	target
}
