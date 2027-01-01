use {
	std::{path::PathBuf, time::Duration},
	tangram_client::prelude::*,
};

#[derive(Clone, derive_more::Debug)]
pub struct Runner {
	pub backend: RunnerBackend,

	pub capacity: RunnerCapacity,

	pub control_channel_capacity: usize,
	pub control_service: tangram_messenger::service::Options,

	/// Whether to pin each sandbox with a CPU maximum to that many hardware threads.
	pub cpu_affinity: bool,

	pub heartbeat_interval: Duration,

	pub id: Option<tg::runner::Id>,

	pub javascript: JavaScript,

	pub log: RunnerLog,

	pub memory_sampling_interval: Duration,

	/// The maximum overcommit factor for each resource.
	pub overcommit: tg::runner::Overcommit,

	pub process_control_channel_capacity: usize,

	pub process_state_time_to_live: Duration,

	pub progress: RunnerProgress,

	/// The maximum number of object pushes that the runner runs concurrently. Unlimited by default.
	pub push_concurrency: Option<usize>,

	pub remote: Option<String>,

	pub resources: RunnerResources,

	pub restart_delay: Duration,

	pub sandbox_channel_capacity: usize,

	/// The number of warm sandboxes that the runner keeps ready to claim, which defaults to its number of hardware threads.
	pub sandbox_pool_size: Option<usize>,

	pub sandbox_state_time_to_live: Duration,

	/// How long the runner waits for its scheduler to answer a heartbeat before it connects again. This must be well below the scheduler's `runner_time_to_live`, which is how long a scheduler that restarted waits for the runner to connect before it ends the runner's boots.
	pub scheduler_time_to_live: Duration,

	pub stdio: RunnerStdio,

	/// The interval at which the runner reports its stopped sandboxes and destroys its expired stopped sandboxes.
	pub stopped_sandbox_interval: Duration,

	/// The number of stopped sandboxes that each of the runner's reports covers.
	pub stopped_sandbox_report_batch_size: usize,

	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct RunnerCapacity {
	pub cpus: Option<u64>,

	pub memory: Option<u64>,

	/// The number of sandboxes that the runner runs at once, which defaults to its configured CPU count.
	pub sandboxes: Option<u64>,

	pub storage: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct RunnerLog {
	pub buffer_size: usize,
	pub channel_capacity: usize,
}

#[derive(Clone, Debug)]
pub struct RunnerProgress {
	pub channel_capacity: usize,
	pub log_delay: Duration,
	pub log_interval: Duration,
	pub update_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct RunnerStdio {
	pub buffer_chunks: usize,
	pub buffer_size: usize,
	pub drain_timeout: Duration,
	pub drained_time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub enum RunnerBackend {
	Builtin(BuiltinBackend),
	Bubblewrap(BubblewrapBackend),
	CloudHypervisor(CloudHypervisorBackend),
	Gvisor(GvisorBackend),
	Seatbelt,
}

#[derive(Clone, Debug, Default)]
pub struct BuiltinBackend {
	pub harden: bool,
	pub ids: Ids,
	pub max_filesystem_inodes: Option<u64>,
	pub max_filesystem_size: Option<u64>,
	pub max_open_files: Option<u64>,
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,
	pub storage_limits: bool,
}

#[derive(Clone, Debug)]
pub struct BubblewrapBackend {
	pub harden: bool,
	pub max_filesystem_inodes: Option<u64>,
	pub max_filesystem_size: Option<u64>,
	pub max_open_files: Option<u64>,
	pub path: PathBuf,
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,
	pub storage_limits: bool,
}

#[derive(Clone, Debug)]
pub struct GvisorBackend {
	pub harden: bool,
	pub max_filesystem_inodes: Option<u64>,
	pub max_filesystem_size: Option<u64>,
	pub max_open_files: Option<u64>,
	pub path: PathBuf,
	pub platform: tangram_sandbox::Platform,
	pub storage_limits: bool,
}

#[derive(Clone, Debug, Default)]
pub struct RunnerResources {
	pub filesystem_project_ids: FilesystemProjectIds,
	pub max_duration: Option<Duration>,
	pub max_pids: Option<u64>,
}

/// The identities that a builtin runner maps into its sandboxes.
#[derive(Clone, Debug, Default)]
pub enum Ids {
	/// Map the first subordinate ranges of `/etc/subuid` and `/etc/subgid` when the runner starts, of the `tangram` entry in the mapped layout for a runner that runs as root and of the runner's user in the rootless layout otherwise, or map only the runner's identities if the host cannot map them.
	#[default]
	Detect,

	/// Map the ranges in the mapped layout, which shows the runner's files to the workload through ID-mapped mounts.
	Mapped(IdMaps),

	/// Map the ranges in the rootless layout, which maps the workload's root to the runner's identities.
	Rootless(IdMaps),

	/// Map only the runner's identities.
	Single,
}

#[derive(Clone, Debug)]
pub struct IdMaps {
	pub gid: IdMap,
	pub uid: IdMap,
}

#[derive(Clone, Debug)]
pub struct IdMap {
	pub count: u32,
	pub helper: PathBuf,
	pub host: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct FilesystemProjectIds {
	pub count: u32,
	pub start: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct JavaScript {
	pub engine: JavaScriptEngine,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum JavaScriptEngine {
	#[default]
	Auto,

	QuickJs,

	V8,
}

#[derive(Clone, Debug)]
pub struct CloudHypervisorBackend {
	pub cloud_hypervisor_path: Option<PathBuf>,
	pub dax: Option<Dax>,
	pub kernel_path: PathBuf,
	pub listener_port: u32,
	pub max_cpu: u64,
	pub max_memory: u64,
	pub network_interface_timeout: Duration,
	pub ready_timeout: Duration,
	pub serial_connect_interval: Duration,
	pub serial_connect_timeout: Duration,
	pub snapshot: Option<PathBuf>,
	pub snapshot_cpu: u64,
	pub snapshot_memory: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Dax {
	pub window_size: usize,
}

impl RunnerBackend {
	#[must_use]
	pub fn harden(&self) -> bool {
		match self {
			Self::Builtin(config) => config.harden,
			Self::Bubblewrap(config) => config.harden,
			Self::CloudHypervisor(_) | Self::Seatbelt => false,
			Self::Gvisor(config) => config.harden,
		}
	}

	#[must_use]
	pub fn storage_limits(&self) -> bool {
		let enabled = match self {
			Self::Builtin(config) => config.storage_limits,
			Self::Bubblewrap(config) => config.storage_limits,
			Self::CloudHypervisor(_) | Self::Seatbelt => false,
			Self::Gvisor(config) => config.storage_limits,
		};
		enabled || self.harden()
	}

	#[must_use]
	pub fn resources(&self, common: &RunnerResources) -> tangram_sandbox::Resources {
		// Resolve the backend resources.
		let mut resources = match self {
			Self::Builtin(config) => tangram_sandbox::Resources {
				ids: self.ids(),
				max_filesystem_inodes: config.max_filesystem_inodes,
				max_filesystem_size: config.max_filesystem_size,
				max_open_files: config.max_open_files,
				seccomp: config.seccomp.or(config
					.harden
					.then_some(tangram_sandbox::SeccompPolicy::Default)),
				..Default::default()
			},
			Self::Bubblewrap(config) => tangram_sandbox::Resources {
				max_filesystem_inodes: config.max_filesystem_inodes,
				max_filesystem_size: config.max_filesystem_size,
				max_open_files: config.max_open_files,
				seccomp: config.seccomp.or(config
					.harden
					.then_some(tangram_sandbox::SeccompPolicy::Default)),
				..Default::default()
			},
			Self::CloudHypervisor(_) | Self::Seatbelt => tangram_sandbox::Resources::default(),
			Self::Gvisor(config) => tangram_sandbox::Resources {
				max_filesystem_inodes: config.max_filesystem_inodes,
				max_filesystem_size: config.max_filesystem_size,
				max_open_files: config.max_open_files,
				..Default::default()
			},
		};

		// Apply the common resource settings.
		let harden = self.harden();
		resources.cgroup_readonly = harden;
		resources.max_duration = common
			.max_duration
			.or(harden.then_some(Duration::from_hours(1)));
		resources.max_pids = common.max_pids.or(harden.then_some(1024));

		// Apply the hardened resource defaults.
		if harden {
			resources.max_filesystem_inodes.get_or_insert(262_144);
			resources.max_open_files.get_or_insert(4096);
		}

		resources
	}

	/// Get the identities that the backend maps into its sandboxes, which are only the runner's identities until a runner that detects its subordinate ranges starts.
	#[must_use]
	pub fn ids(&self) -> tangram_sandbox::Ids {
		match self {
			Self::Builtin(config) => match &config.ids {
				Ids::Detect | Ids::Single => tangram_sandbox::Ids::Single,
				Ids::Mapped(maps) => tangram_sandbox::Ids::Mapped(maps.into()),
				Ids::Rootless(maps) => tangram_sandbox::Ids::Rootless(maps.into()),
			},
			Self::Bubblewrap(_) | Self::CloudHypervisor(_) | Self::Gvisor(_) | Self::Seatbelt => {
				tangram_sandbox::Ids::Single
			},
		}
	}
}

impl FilesystemProjectIds {
	pub(crate) fn validate(self) -> tg::Result<()> {
		if self.count == 0 {
			return Err(tg::error!(
				"the container filesystem project ID count must be greater than zero"
			));
		}
		if self.start == 0 {
			return Err(tg::error!(
				"the container filesystem project ID start must be greater than zero"
			));
		}
		let end = self.start.checked_add(self.count).ok_or_else(|| {
			tg::error!("the container filesystem project ID range exceeds the valid range")
		})?;

		// Keep the project IDs within the range that the filesystems support.
		if end > i32::MAX.cast_unsigned() + 1 {
			return Err(tg::error!(
				"the container filesystem project ID range exceeds the valid range"
			));
		}

		Ok(())
	}
}

impl IdMap {
	/// Validate a range of the mapped layout, which maps the sandbox identities below its count, including the workload's identity, to the range.
	pub fn validate_mapped(&self, id: u32, kind: &str) -> tg::Result<()> {
		if self.count == 0 {
			return Err(tg::error!(
				"the container {kind} map count must be greater than zero"
			));
		}
		if id >= self.count {
			return Err(tg::error!(
				count = %self.count,
				id = %id,
				"the container {kind} map does not contain the runner identity"
			));
		}
		self.validate_range(id, kind)?;
		self.validate_helper(kind)?;
		Ok(())
	}

	/// Validate a range of the rootless layout, which maps the runner's host identity at the workload's identity and the other sandbox identities to the range.
	pub fn validate_rootless(&self, id: u32, kind: &str) -> tg::Result<()> {
		if self.count == 0 {
			return Err(tg::error!(
				"the container {kind} map count must be greater than zero"
			));
		}
		if self.count == u32::MAX {
			return Err(tg::error!(
				"the container {kind} map exceeds the sandbox identity range"
			));
		}
		self.validate_range(id, kind)?;
		self.validate_helper(kind)?;
		Ok(())
	}

	fn validate_range(&self, id: u32, kind: &str) -> tg::Result<()> {
		let end = self.host.checked_add(self.count).ok_or_else(|| {
			tg::error!("the container {kind} map exceeds the host identity range")
		})?;
		if self.host <= id && id < end {
			return Err(tg::error!(
				"the container {kind} map must not contain the runner host identity"
			));
		}
		Ok(())
	}

	fn validate_helper(&self, kind: &str) -> tg::Result<()> {
		if !self.helper.is_absolute() {
			return Err(tg::error!(
				"the container {kind} map helper path must be absolute"
			));
		}

		// SAFETY: This function has no preconditions.
		if unsafe { libc::geteuid() } == 0 {
			return Ok(());
		}
		let metadata = std::fs::metadata(&self.helper).map_err(|error| {
			tg::error!(
				error = %error,
				path = %self.helper.display(),
				"failed to access the container {kind} map helper"
			)
		})?;
		if !metadata.is_file() {
			return Err(tg::error!(
				path = %self.helper.display(),
				"the container {kind} map helper must be a file"
			));
		}
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt as _;
			if metadata.permissions().mode() & 0o111 == 0 {
				return Err(tg::error!(
					path = %self.helper.display(),
					"the container {kind} map helper must be executable"
				));
			}
		}

		Ok(())
	}
}

impl Default for FilesystemProjectIds {
	fn default() -> Self {
		Self {
			count: i32::MAX.cast_unsigned(),
			start: 1,
		}
	}
}

impl Default for RunnerBackend {
	fn default() -> Self {
		if cfg!(target_os = "macos") {
			Self::Seatbelt
		} else {
			Self::Builtin(BuiltinBackend::default())
		}
	}
}

impl From<&IdMaps> for tangram_sandbox::IdMaps {
	fn from(value: &IdMaps) -> Self {
		Self {
			gid: (&value.gid).into(),
			uid: (&value.uid).into(),
		}
	}
}

impl From<&tangram_sandbox::IdMaps> for IdMaps {
	fn from(value: &tangram_sandbox::IdMaps) -> Self {
		Self {
			gid: (&value.gid).into(),
			uid: (&value.uid).into(),
		}
	}
}

impl From<&IdMap> for tangram_sandbox::IdMap {
	fn from(value: &IdMap) -> Self {
		Self {
			count: value.count,
			helper: value.helper.clone(),
			host: value.host,
		}
	}
}

impl From<&tangram_sandbox::IdMap> for IdMap {
	fn from(value: &tangram_sandbox::IdMap) -> Self {
		Self {
			count: value.count,
			helper: value.helper.clone(),
			host: value.host,
		}
	}
}

impl Default for RunnerProgress {
	fn default() -> Self {
		Self {
			channel_capacity: 16,
			log_delay: Duration::from_secs(2),
			log_interval: Duration::from_secs(1),
			update_interval: Duration::from_millis(100),
		}
	}
}

impl Default for RunnerStdio {
	fn default() -> Self {
		Self {
			buffer_chunks: 16 * 1024,
			buffer_size: 8 * 1024 * 1024,
			drain_timeout: Duration::from_secs(1),
			drained_time_to_live: Duration::from_secs(10),
		}
	}
}

impl Default for Runner {
	fn default() -> Self {
		Self {
			backend: RunnerBackend::default(),
			capacity: RunnerCapacity::default(),
			control_channel_capacity: 256,
			control_service: crate::service_default(),
			cpu_affinity: true,
			heartbeat_interval: Duration::from_secs(1),
			id: None,
			javascript: JavaScript::default(),
			log: RunnerLog::default(),
			memory_sampling_interval: Duration::from_secs(1),
			overcommit: tg::runner::Overcommit::default(),
			process_control_channel_capacity: 256,
			process_state_time_to_live: Duration::from_mins(1),
			progress: RunnerProgress::default(),
			push_concurrency: None,
			remote: None,
			resources: RunnerResources::default(),
			restart_delay: Duration::from_secs(1),
			sandbox_channel_capacity: 256,
			sandbox_pool_size: None,
			sandbox_state_time_to_live: Duration::from_mins(1),
			scheduler_time_to_live: Duration::from_secs(5),
			stdio: RunnerStdio::default(),
			stopped_sandbox_interval: Duration::from_mins(1),
			stopped_sandbox_report_batch_size: 256,
			token: None,
		}
	}
}

impl Default for RunnerLog {
	fn default() -> Self {
		Self {
			buffer_size: 16 * 1024 * 1024,
			channel_capacity: 256,
		}
	}
}

impl Default for CloudHypervisorBackend {
	fn default() -> Self {
		Self {
			cloud_hypervisor_path: None,
			dax: Some(Dax::default()),
			kernel_path: PathBuf::new(),
			listener_port: 8476,
			max_cpu: 8,
			max_memory: 8 * 1024 * 1024 * 1024,
			network_interface_timeout: Duration::from_secs(5),
			ready_timeout: Duration::from_mins(1),
			serial_connect_interval: Duration::from_millis(10),
			serial_connect_timeout: Duration::from_secs(10),
			snapshot: None,
			snapshot_cpu: 1,
			snapshot_memory: 512 * 1024 * 1024,
		}
	}
}

impl Default for Dax {
	fn default() -> Self {
		Self {
			window_size: 8 * 1024 * 1024 * 1024,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn hardening_preserves_optional_storage_limits() {
		for maximum in [None, Some(2_147_483_648)] {
			let config = BuiltinBackend {
				harden: true,
				max_filesystem_size: maximum,
				..Default::default()
			};
			let backend = RunnerBackend::Builtin(config);
			let resources = backend.resources(&RunnerResources::default());
			assert_eq!(resources.max_filesystem_size, maximum);
		}
	}
}
