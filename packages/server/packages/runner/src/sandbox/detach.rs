use tangram_client::prelude::*;
#[cfg(target_os = "linux")]
use {
	super::{Boot, SpawnSandboxArg, SpawnSandboxTaskArg},
	crate::Component,
	std::sync::Arc,
	tangram_index::prelude::*,
	tangram_server_core::{Server, Session},
};

#[cfg(target_os = "linux")]
#[derive(deser::Deserialize, deser::Serialize)]
pub(crate) struct Detached {
	allocation: tg::runner::Capacity,
	create: tg::sandbox::create::Arg,
	creator: tg::Principal,
	location: tg::Location,
	owner: tg::Principal,
	pub(super) physical: tangram_sandbox::Detached,
	pub(super) process_ids: Vec<tg::process::Id>,
	pub(super) processes: Vec<Process>,
	proof: Option<tg::sandbox::id::Proof>,
	scheduled: bool,
	sequence: u64,

	/// The responses to the spawns that the boot answered, which the sandbox's scheduler may not have received yet. A runner without this field did not save them.
	#[deser(default)]
	spawns: Vec<Spawn>,

	token: String,
}

#[derive(deser::Deserialize, deser::Serialize)]
pub(crate) struct Process {
	pub(crate) children: Vec<Child>,
	pub(crate) data: tg::process::Data,
	pub(crate) index: u64,
	pub(crate) leases: std::collections::BTreeSet<tg::process::Lease>,
	pub(crate) local: bool,
	pub(crate) log: crate::process::Log,
	pub(crate) pipe: crate::process::Pipe,
	pub(crate) request: tg::runner::control::Process,
	pub(crate) token: String,
}

#[derive(deser::Deserialize, deser::Serialize)]
pub(crate) struct Child {
	pub(crate) data: tg::process::data::Child,
	pub(crate) lease: Option<tg::process::Lease>,
	pub(crate) location: Option<tg::location::Arg>,
}

/// The response to a spawn that a boot answered.
#[cfg(target_os = "linux")]
#[derive(deser::Deserialize, deser::Serialize)]
struct Spawn {
	error: Option<tg::Either<tg::error::Data, tg::error::Id>>,
	id: String,
	output: Option<tg::sandbox::control::SpawnProcessClientResponseOutput>,
}

#[cfg(target_os = "linux")]
pub(crate) struct Pending {
	allocation: tangram_server_runner_core::capacity::Allocation,
	boot: Arc<Boot>,
	detached: Detached,
}

#[cfg(target_os = "linux")]
impl Component {
	pub(crate) async fn load_detached_sandboxes(
		&self,
		server: &Server,
		runner: &tg::runner::Id,
	) -> tg::Result<()> {
		let Some(record) = server.index.try_get_runner(runner).await? else {
			return Ok(());
		};
		let mut pending = Vec::new();
		for entry in record.detached_sandboxes {
			let mut detached: Detached = deser_json::from_slice(&entry.state)
				.map_err(|error| tg::error!(!error, "failed to read the detached sandbox"))?;
			detached
				.physical
				.reserve_network(&self.ip_pool, &server.path);
			self.state.next_sandbox_index.fetch_max(
				detached.physical.index.saturating_add(1),
				std::sync::atomic::Ordering::Relaxed,
			);
			let allocation = self
				.state
				.capacity
				.try_acquire(detached.allocation)
				.ok_or_else(
					|| tg::error!(sandbox = %entry.id, "insufficient capacity for the detached sandbox"),
				)?;
			let boot = Arc::new(Boot::new(
				entry.boot,
				entry.id,
				detached.location.clone(),
				detached.proof.clone(),
				detached.scheduled,
				detached.sequence,
			));
			for process in &detached.processes {
				if !boot.accept(process.request.clone(), process.local) {
					return Err(tg::error!("the detached boot refused its process"));
				}
			}
			for spawn in std::mem::take(&mut detached.spawns) {
				let output = match (spawn.error, spawn.output) {
					(Some(error), _) => Err(error.try_into()?),
					(None, Some(output)) => Ok(output),
					(None, None) => {
						return Err(tg::error!("missing the output of the detached spawn"));
					},
				};
				boot.restore_spawn(spawn.id, output);
			}
			self.state.boots.insert(boot.clone());
			pending.push(Pending {
				allocation,
				boot,
				detached,
			});
		}
		*self.pending.lock().unwrap() = pending;
		Ok(())
	}

	pub(crate) async fn reattach_sandboxes(
		&self,
		session: &Session,
		runner: &tg::runner::Id,
	) -> tg::Result<()> {
		if self.pending.lock().unwrap().is_empty() {
			return Ok(());
		}
		// Consume the saved state before resuming any writes, so a crash cannot replay old sequence numbers.
		self.write_detached_sandboxes(session, runner, Vec::new())
			.await?;
		let pending = std::mem::take(&mut *self.pending.lock().unwrap());
		for Pending {
			allocation,
			boot,
			detached,
		} in pending
		{
			let (event_sender, _) = tokio::sync::mpsc::unbounded_channel();
			let arg = SpawnSandboxTaskArg {
				allocation,
				arg: detached.create.clone(),
				boot: boot.number,
				creator: detached.creator.clone(),
				handoff: None,
				id: Some(boot.sandbox.clone()),
				location: detached.location.clone(),
				owner: detached.owner.clone(),
				placed: true,
				process: None,
				public: false,
				scheduled: detached.scheduled,
				sequence: detached.sequence,
				token: Some(detached.token.clone()),
			};
			let server = session.server.clone();
			let component = self.clone();
			let mut task = self.sandbox_tasks.spawn(
				tangram_server_core::control::id(),
				move |stopper| async move {
					let session = server.session(&server.context);
					let arg = SpawnSandboxArg {
						arg,
						boot,
						detached: Some(detached),
						event_sender,
						stopper,
					};
					component.sandbox_task(&session, arg).await;
				},
			);
			task.detach();
		}
		Ok(())
	}

	pub(super) async fn detach_sandbox(
		&self,
		session: &Session,
		boot: &Boot,
		sandbox: &tangram_sandbox::Sandbox,
		vfs: &mut Option<Box<dyn tangram_server_vfs_core::Server>>,
		tasks: &mut tokio::task::JoinSet<tg::Result<()>>,
	) -> tg::Result<bool> {
		// Save the exact process identities, including the tokens already in the guest environment.
		let id = &boot.sandbox;
		let (allocation, create, creator, owner, process_ids, mut processes, token) = {
			let state = self
				.state
				.sandboxes
				.get_by_id(id)
				.ok_or_else(|| tg::error!("missing the sandbox state"))?;
			let token = state
				.token
				.borrow()
				.clone()
				.ok_or_else(|| tg::error!("missing the sandbox token"))?;
			let mut processes = Vec::new();
			for mut request in boot.unanswered() {
				let local = boot.local(&request);
				let process_id = request
					.id
					.as_ref()
					.ok_or_else(|| tg::error!("missing the process id"))?;
				let process = state
					.processes
					.get(process_id)
					.ok_or_else(|| tg::error!("missing the process state"))?;
				if process.finish.is_some() || process.data.status.is_finished() {
					return Ok(false);
				}
				let index = process
					.process
					.as_ref()
					.ok_or_else(|| tg::error!("the process is starting"))?
					.index();
				let token = self
					.process_io
					.get(process_id)
					.ok_or_else(|| tg::error!("missing the guest token"))?
					.token
					.clone();
				request.token = Some(
					process
						.inner_token
						.borrow()
						.clone()
						.ok_or_else(|| tg::error!("missing the process token"))?,
				);
				request.open.clear();
				let children = process
					.children
					.values()
					.map(|child| Child {
						data: child.data.clone(),
						lease: child.lease,
						location: child.location.clone(),
					})
					.collect();
				let data = process.data.clone();
				let leases = process.leases.clone();
				processes.push(Process {
					children,
					data,
					index,
					leases,
					local,
					log: crate::process::Log::default(),
					pipe: crate::process::Pipe::default(),
					request,
					token,
				});
			}
			(
				state.capacity,
				state.create.clone(),
				state.creator.clone(),
				state.owner.clone(),
				state.process_ids.keys().cloned().collect(),
				processes,
				token,
			)
		};
		let duration = *self.detach_timeout.lock().unwrap();
		let streams = processes
			.iter()
			.map(|process| {
				let id = process.request.id.as_ref().unwrap();
				self.process_io
					.get(id)
					.map(|io| io.clone())
					.ok_or_else(|| tg::error!("missing the process streams"))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		for io in &streams {
			io.pause.stop();
		}
		boot.close();
		let queues = if let Some(vfs) = vfs.as_ref() {
			let prefix = format!(".tangram-{}-", tg::Nonce::new());
			let count = vfs.prepare_detach(prefix.clone())?;
			Some((prefix, count))
		} else {
			None
		};
		let mut physical = sandbox.prepare_detach(duration, queues).await?;
		let pause = async {
			for (process, io) in processes.iter_mut().zip(streams) {
				let streams = [&process.data.stdout, &process.data.stderr];
				if streams
					.iter()
					.any(|stream| matches!(stream, tg::process::Stdio::Log))
				{
					let mut log = io.log.subscribe();
					log.wait_for(Option::is_some)
						.await
						.map_err(|error| tg::error!(!error, "failed to pause the log"))?;
					process.log = io.log.send_replace(None).unwrap();
				}
				if streams.iter().any(|stream| {
					matches!(stream, tg::process::Stdio::Pipe | tg::process::Stdio::Tty)
				}) {
					let mut pipe = io.pipe.subscribe();
					pipe.wait_for(Option::is_some)
						.await
						.map_err(|error| tg::error!(!error, "failed to pause the pipe"))?;
					process.pipe = io.pipe.send_replace(None).unwrap();
				}
			}

			Ok::<_, tg::Error>(())
		};
		tokio::time::timeout(session.server.config.sandbox.shutdown_timeout, pause)
			.await
			.map_err(|error| tg::error!(!error, "timed out pausing the sandbox streams"))??;

		// Stop the old writers before obtaining the first number available to the replacement runner.
		tasks.shutdown().await;
		if let Some(mount) = vfs.as_mut() {
			let detached = mount.detach().await?;
			sandbox.send_files(detached.files).await?;
			physical.vfs = Some(detached.state);
			vfs.take();
		} else {
			sandbox.send_files(Vec::new()).await?;
		}
		let sequence = boot
			.next()
			.ok_or_else(|| tg::error!("the boot has ended"))?;
		let spawns = boot
			.answered_spawns()
			.into_iter()
			.map(|(id, result)| {
				let (error, output) = match result {
					Ok(output) => (None, Some(output)),
					Err(error) => (Some(error.to_data_or_id()), None),
				};
				Spawn { error, id, output }
			})
			.collect();
		let detached = Detached {
			allocation,
			create,
			creator,
			location: boot.location.clone(),
			owner,
			physical,
			process_ids,
			processes,
			proof: boot.proof.clone(),
			scheduled: boot.scheduled,
			sequence,
			spawns,
			token,
		};
		let state = tangram_util::json::to_vec(&detached)
			.map_err(|error| tg::error!(!error, "failed to save the detached sandbox"))?;
		let entry = tangram_index::runner::DetachedSandbox {
			boot: boot.number,
			id: id.clone(),
			state,
		};
		self.detached.lock().unwrap().push((entry, sandbox.clone()));
		tracing::info!(sandbox = %id, "prepared the sandbox for detach");
		Ok(true)
	}

	pub(crate) async fn write_detached_sandboxes(
		&self,
		session: &Session,
		id: &tg::runner::Id,
		detached_sandboxes: Vec<tangram_index::runner::DetachedSandbox>,
	) -> tg::Result<()> {
		let runner = tangram_index::runner::Runner { detached_sandboxes };
		let arg = tangram_index::runner::put::Arg {
			id: id.clone(),
			runner,
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutRunner(Box::new(arg))],
		};
		session.server.index.write(arg).await??;
		Ok(())
	}
}
