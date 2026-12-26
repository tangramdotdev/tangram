#![allow(
	clippy::unnested_or_patterns,
	reason = "Deser generates unnested patterns for aliases."
)]

use {
	super::BoolOr,
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::{path::PathBuf, time::Duration},
	tangram_client::prelude::*,
};

#[serde_as]
#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Runner {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub backend: Option<RunnerBackend>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<RunnerCapacity>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_channel_capacity: Option<usize>,

	/// Whether to pin sandboxes with a CPU maximum to that many hardware threads. Enabled by default.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cpu_affinity: Option<bool>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub heartbeat_interval: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::runner::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub javascript: Option<JavaScript>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log: Option<RunnerLog>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory_sampling_interval: Option<Duration>,

	/// The shared CPU capacity admitted per hardware thread.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub overcommit: Option<tg::runner::Overcommit>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_control_channel_capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "process_state_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "process_state_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub process_state_time_to_live: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress: Option<RunnerProgress>,

	/// The maximum number of object pushes that the runner runs concurrently. Unlimited by default.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub push_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub remote: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub resources: Option<RunnerResources>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub restart_delay: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox_pool_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "sandbox_state_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "sandbox_state_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub sandbox_state_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "scheduler_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "scheduler_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub scheduler_time_to_live: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio: Option<RunnerStdio>,

	/// The interval at which the runner reports its stopped sandboxes and destroys its expired stopped sandboxes.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stopped_sandbox_interval: Option<Duration>,

	/// The number of stopped sandboxes that each of the runner's reports covers.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stopped_sandbox_report_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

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
pub struct RunnerCapacity {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cpus: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory: Option<u64>,

	/// The number of sandboxes that the runner runs at once, which defaults to its configured CPU count.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandboxes: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage: Option<u64>,
}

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
pub struct RunnerLog {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub buffer_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,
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
pub struct RunnerProgress {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_delay: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_interval: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub update_interval: Option<Duration>,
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
pub struct RunnerStdio {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub buffer_chunks: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub buffer_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub drain_timeout: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "drained_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "drained_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub drained_time_to_live: Option<Duration>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "kebab-case", tag = "kind", deny_unknown_fields)]
#[serde(rename_all = "kebab-case", tag = "kind", deny_unknown_fields)]
pub enum RunnerBackend {
	Builtin(BuiltinBackend),
	Bubblewrap(BubblewrapBackend),
	CloudHypervisor(CloudHypervisorBackend),
	Gvisor(GvisorBackend),
	Seatbelt {},
}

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
pub struct BuiltinBackend {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub gid_map: Option<IdMap>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,

	/// Whether to map the subordinate ranges of `/etc/subuid` and `/etc/subgid` into sandboxes when `uid_map` and `gid_map` are not set, which defaults to true.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub subordinate_ids: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub uid_map: Option<IdMap>,
}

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
pub struct BubblewrapBackend {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,
}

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
pub struct GvisorBackend {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default)]
	#[serde(default)]
	pub platform: tangram_sandbox::Platform,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,
}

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
pub struct RunnerResources {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub filesystem_project_ids: Option<FilesystemProjectIds>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_duration: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pids: Option<u64>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct IdMap {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub count: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub helper: Option<PathBuf>,

	pub host: u32,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct FilesystemProjectIds {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub count: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<u32>,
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
pub struct JavaScript {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub engine: Option<JavaScriptEngine>,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum JavaScriptEngine {
	Auto,

	#[deser(alias = "quick_javascript", rename = "quickjs")]
	#[serde(alias = "quick_javascript", rename = "quickjs")]
	QuickJs,

	V8,
}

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
pub struct CloudHypervisorBackend {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cloud_hypervisor_path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub dax: Option<BoolOr<Dax>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kernel_path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub listener_port: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_cpu: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_memory: Option<u64>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub network_interface_timeout: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ready_timeout: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub serial_connect_interval: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub serial_connect_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot_cpu: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot_memory: Option<u64>,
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
pub struct Dax {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub window_size: Option<usize>,
}
