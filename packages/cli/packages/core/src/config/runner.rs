use {
	super::BoolOr,
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::{path::PathBuf, time::Duration},
	tangram_client::prelude::*,
};

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Runner {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub backend: Option<RunnerBackend>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<RunnerCapacity>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_channel_capacity: Option<usize>,

	/// Whether to pin sandboxes with a CPU maximum to that many hardware threads. Enabled by default.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cpu_affinity: Option<bool>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub heartbeat_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::runner::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub javascript: Option<JavaScript>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log: Option<RunnerLog>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory_sampling_interval: Option<Duration>,

	/// The shared CPU capacity admitted per hardware thread.
	#[serde_as(deserialize_as = "Option<tg::runner::OvercommitArg>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub overcommit: Option<tg::runner::Overcommit>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_control_channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "process_state_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub process_state_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress: Option<RunnerProgress>,

	/// The maximum number of object pushes that the runner runs concurrently. Unlimited by default.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub push_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub remote: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub resources: Option<RunnerResources>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub restart_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox_pool_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "sandbox_state_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub sandbox_state_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "scheduler_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub scheduler_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio: Option<RunnerStdio>,

	/// The interval at which the runner reports its stopped sandboxes and destroys its expired stopped sandboxes.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stopped_sandbox_interval: Option<Duration>,

	/// The number of stopped sandboxes that each of the runner's reports covers.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stopped_sandbox_report_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacity {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cpus: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory: Option<u64>,

	/// The number of sandboxes that the runner runs at once, which defaults to its configured CPU count.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandboxes: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerLog {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub buffer_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerProgress {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_delay: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub update_interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerStdio {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub buffer_chunks: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub buffer_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub drain_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "drained_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub drained_time_to_live: Option<Duration>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case", tag = "kind", deny_unknown_fields)]
pub enum RunnerBackend {
	Builtin(BuiltinBackend),
	Bubblewrap(BubblewrapBackend),
	CloudHypervisor(CloudHypervisorBackend),
	Gvisor(GvisorBackend),
	Seatbelt {},
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct BuiltinBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub gid_map: Option<IdMap>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,

	/// Whether to map the subordinate ranges of `/etc/subuid` and `/etc/subgid` into sandboxes when `uid_map` and `gid_map` are not set, which defaults to true.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub subordinate_ids: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub uid_map: Option<IdMap>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct BubblewrapBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct GvisorBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default)]
	pub platform: tangram_sandbox::Platform,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerResources {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub filesystem_project_ids: Option<FilesystemProjectIds>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_duration: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pids: Option<u64>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IdMap {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub count: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub helper: Option<PathBuf>,

	pub host: u32,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FilesystemProjectIds {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub count: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<u32>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct JavaScript {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub engine: Option<JavaScriptEngine>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JavaScriptEngine {
	Auto,

	#[serde(alias = "quick_javascript", rename = "quickjs")]
	QuickJs,

	V8,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CloudHypervisorBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cloud_hypervisor_path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub dax: Option<BoolOr<Dax>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kernel_path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub listener_port: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_cpu: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_memory: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub network_interface_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ready_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub serial_connect_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub serial_connect_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot_cpu: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot_memory: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Dax {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub window_size: Option<usize>,
}
