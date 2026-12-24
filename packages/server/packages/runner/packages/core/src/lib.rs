use {
	std::sync::{
		Mutex,
		atomic::{AtomicU64, Ordering},
	},
	tangram_client::prelude::*,
};

pub mod capacity;
pub mod handoff;
pub mod process;
#[cfg(target_os = "linux")]
pub mod project;
pub mod sandbox;

#[derive(Clone, Copy, Debug)]
pub struct Config {
	pub capacity: tg::runner::Capacity,

	#[cfg(target_os = "linux")]
	pub filesystem_project_ids: tangram_server_config::FilesystemProjectIds,

	pub overcommit: tg::runner::Overcommit,

	pub sandbox_pool_size: usize,
}

pub struct State {
	/// The boots that the runner holds, from the runner's yes until each boot ends locally.
	pub boots: crate::sandbox::Boots,

	pub capacity: crate::capacity::Pool,

	#[cfg(target_os = "linux")]
	pub cpu_shares: tangram_sandbox::cpu::Shares,

	#[cfg(target_os = "linux")]
	pub cpu_threads: tangram_sandbox::cpu::Threads,

	#[cfg(target_os = "linux")]
	pub filesystem_project_ids: crate::project::Pool,

	pub handoffs: crate::handoff::Handoffs,

	pub heartbeat_index: AtomicU64,

	pub id: Mutex<Option<tg::runner::Id>>,

	pub next_sandbox_index: AtomicU64,

	pub process_for_token: dashmap::DashMap<String, (u64, tg::process::Id)>,

	pub processes: tangram_server_process_core::Map,

	pub reservations: crate::capacity::Reservations,

	/// The directory of each sandbox with a directory on this runner.
	pub sandbox_directories: dashmap::DashMap<tg::sandbox::Id, crate::sandbox::directory::Id>,

	pub sandboxes: crate::sandbox::Sandboxes,

	pub scheduler: tokio::sync::watch::Sender<Option<tg::scheduler::Id>>,

	/// The number of times that the runner has connected to a scheduler, which changes even when a restarted scheduler keeps its ID.
	pub scheduler_connections: tokio::sync::watch::Sender<u64>,

	#[cfg(target_os = "linux")]
	pub stopped_project_ids: dashmap::DashMap<tg::sandbox::Id, crate::project::Id>,

	/// The storage that each stopped sandbox's directory keeps reserved, which a start of the sandbox releases before it acquires its capacity.
	pub stopped_storage: dashmap::DashMap<tg::sandbox::Id, crate::capacity::Allocation>,

	#[cfg(target_os = "linux")]
	pub storage_pool: tangram_sandbox::budget::Pool,
}

impl State {
	#[must_use]
	pub fn new(config: Config) -> Self {
		let (scheduler, _) = tokio::sync::watch::channel(None);
		let (scheduler_connections, _) = tokio::sync::watch::channel(0);
		Self {
			boots: crate::sandbox::Boots::default(),

			capacity: crate::capacity::Pool::new(config.capacity, config.overcommit),

			#[cfg(target_os = "linux")]
			cpu_shares: tangram_sandbox::cpu::Shares::new(config.capacity.cpu.min.millis()),

			#[cfg(target_os = "linux")]
			cpu_threads: tangram_sandbox::cpu::Threads::new(),

			#[cfg(target_os = "linux")]
			filesystem_project_ids: crate::project::Pool::new(config.filesystem_project_ids),

			handoffs: crate::handoff::Handoffs::new(),

			heartbeat_index: AtomicU64::new(0),

			id: Mutex::new(None),

			next_sandbox_index: AtomicU64::new(1),

			process_for_token: dashmap::DashMap::new(),

			processes: tangram_server_process_core::Map::default(),

			reservations: crate::capacity::Reservations::new(),

			sandbox_directories: dashmap::DashMap::new(),

			sandboxes: crate::sandbox::Sandboxes::default(),

			scheduler,

			scheduler_connections,

			#[cfg(target_os = "linux")]
			stopped_project_ids: dashmap::DashMap::new(),

			stopped_storage: dashmap::DashMap::new(),

			#[cfg(target_os = "linux")]
			storage_pool: tangram_sandbox::budget::Pool::new(
				config.capacity.storage.min,
				4096,
				4096,
			),
		}
	}

	#[must_use]
	pub fn handoffs(&self) -> &crate::handoff::Handoffs {
		&self.handoffs
	}

	#[must_use]
	pub fn heartbeat_index(&self) -> u64 {
		self.heartbeat_index.load(Ordering::Acquire)
	}

	#[must_use]
	pub fn capacity(&self) -> &crate::capacity::Pool {
		&self.capacity
	}

	#[must_use]
	pub fn processes(&self) -> &tangram_server_process_core::Map {
		&self.processes
	}

	#[must_use]
	pub fn process_for_token(&self) -> &dashmap::DashMap<String, (u64, tg::process::Id)> {
		&self.process_for_token
	}

	#[must_use]
	pub fn reservations(&self) -> &crate::capacity::Reservations {
		&self.reservations
	}

	#[must_use]
	pub fn sandboxes(&self) -> &crate::sandbox::Sandboxes {
		&self.sandboxes
	}

	pub async fn wait_for_scheduler(&self) -> tg::scheduler::Id {
		let mut scheduler = self.scheduler.subscribe();
		loop {
			if let Some(scheduler) = scheduler.borrow_and_update().clone() {
				return scheduler;
			}
			scheduler.changed().await.unwrap();
		}
	}

	#[must_use]
	pub fn scheduler_connection(&self) -> u64 {
		*self.scheduler_connections.borrow()
	}

	pub async fn wait_for_scheduler_connection_change(&self, current: u64) {
		let mut connections = self.scheduler_connections.subscribe();
		connections
			.wait_for(|connection| *connection != current)
			.await
			.ok();
	}

	pub fn set_scheduler(&self, scheduler: Option<tg::scheduler::Id>) {
		self.heartbeat_index.store(0, Ordering::Release);
		let connected = scheduler.is_some();
		self.scheduler.send_replace(scheduler);
		if connected {
			self.scheduler_connections
				.send_modify(|connection| *connection = connection.wrapping_add(1));
		}
	}

	#[must_use]
	pub fn create_sandbox_index(&self) -> u64 {
		let index = self.next_sandbox_index.fetch_add(1, Ordering::Relaxed);
		assert_ne!(index, u64::MAX, "exhausted the sandbox indexes");

		index
	}

	#[cfg(target_os = "linux")]
	pub fn create_filesystem_project_id(&self) -> tg::Result<crate::project::Id> {
		self.filesystem_project_ids
			.acquire()
			.ok_or_else(|| tg::error!("the container filesystem project ID range is exhausted"))
	}

	#[must_use]
	pub fn id(&self) -> Option<tg::runner::Id> {
		self.id.lock().unwrap().clone()
	}

	#[must_use]
	pub fn started_process_count(&self) -> u64 {
		self.sandboxes
			.iter()
			.map(|sandbox| {
				sandbox
					.processes
					.iter()
					.filter(|process| process.value().data.status == tg::process::Status::Started)
					.count()
			})
			.sum::<usize>()
			.try_into()
			.unwrap()
	}

	#[must_use]
	pub fn try_get_sandbox(&self, id: &tg::sandbox::Id) -> Option<tg::sandbox::get::Output> {
		Some(self.try_get_held_boot(id)?.data())
	}

	#[must_use]
	pub fn try_get_process(&self, id: &tg::process::Id) -> Option<tg::process::Data> {
		let sandbox = self.try_get_process_sandbox(id)?;
		let sandbox = self.try_get_held_boot(&sandbox)?;
		let process = sandbox.processes.get(id)?;
		Some(process.data.clone())
	}

	#[must_use]
	pub fn try_get_process_children(
		&self,
		id: &tg::process::Id,
		position: u64,
		length: u64,
	) -> Option<tg::process::control::GetChildrenClientResponseOutput> {
		let sandbox = self.try_get_process_sandbox(id)?;
		let sandbox = self.try_get_held_boot(&sandbox)?;
		let process = sandbox.processes.get(id)?;
		let children_length = u64::try_from(process.children.len()).unwrap();
		let start = usize::try_from(position.min(children_length)).unwrap();
		let end = usize::try_from(position.saturating_add(length).min(children_length)).unwrap();
		let children = process
			.children
			.get_range(start..end)
			.unwrap()
			.values()
			.map(|child| child.data.clone())
			.collect();
		Some(tg::process::control::GetChildrenClientResponseOutput {
			children,
			length: children_length,
			status: process.data.status,
		})
	}

	pub fn try_update_process<T>(
		&self,
		id: &tg::process::Id,
		update: impl FnOnce(&mut tangram_server_process_core::State) -> T,
	) -> Option<T> {
		let sandbox = self.try_get_process_sandbox(id)?;
		let sandbox = self.try_get_held_boot(&sandbox)?;
		let mut process = sandbox.processes.get_mut(id)?;
		Some(update(&mut process))
	}

	/// Get the state of a sandbox whose latest boot the runner did not abandon, which is the lookup through which the runner answers and acts as the holder of a sandbox's boot and of its processes, so that a boot that the runner abandoned answers nothing.
	#[must_use]
	pub fn try_get_held_boot(
		&self,
		id: &tg::sandbox::Id,
	) -> Option<dashmap::mapref::one::Ref<'_, u64, crate::sandbox::State>> {
		let sandbox = self.sandboxes.get_by_id(id)?;
		if sandbox.boot.abandoned().is_some() {
			return None;
		}

		Some(sandbox)
	}

	#[must_use]
	pub fn try_get_process_sandbox(&self, id: &tg::process::Id) -> Option<tg::sandbox::Id> {
		self.processes
			.get(id)
			.map(|sandbox| sandbox.value().clone())
	}

	pub fn remove_process(&self, id: &tg::process::Id) {
		let Some((_, sandbox)) = self.processes.remove(id) else {
			return;
		};
		if let Some(sandbox) = self.sandboxes.get_by_id(&sandbox) {
			sandbox.processes.remove(id);
		}
	}

	pub fn remove_sandbox(&self, id: &tg::sandbox::Id) {
		let Some(index) = self.sandboxes.get_by_id(id).map(|sandbox| *sandbox.key()) else {
			return;
		};
		if let Some(sandbox) = self.sandboxes.remove(index) {
			for process in sandbox.processes.iter() {
				self.processes.remove(process.key());
			}
			sandbox.processes.clear();
		}
	}
}
