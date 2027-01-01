use {
	self::pool::CreateSandboxOutput,
	super::process::{Event as ProcessEvent, SpawnProcessTaskArg, SpawnProcessTaskOutput},
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		future::{self, BoxFuture},
		stream::{BoxStream, FuturesUnordered},
	},
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		pin::pin,
		sync::{
			Arc,
			atomic::{AtomicBool, Ordering},
		},
	},
	tangram_client::prelude::*,
	tangram_futures::task::{Stopper, Task},
	tangram_server_runner_core::{
		process::ConnectedEvent,
		sandbox::{
			Boot, Event, ReadyEvent, SpawnResponse, SpawnSandboxTaskArg, SpawnSandboxTaskOutput,
			Teardown, directory,
		},
	},
	tangram_server_sandbox_core::control::local::{Message, Responder},
	tokio::task::JoinSet,
	tokio_stream::{StreamMap, wrappers::UnboundedReceiverStream},
	tracing::Instrument as _,
	{
		crate::Component,
		tangram_server_core::{
			Server, Session, Shutdown,
			context::{Context, Origin},
			temp::Temp,
		},
	},
};

mod control;
pub(crate) mod detach;
mod get;
mod listener;
#[cfg(test)]
mod tests;

pub(crate) mod pool;

type ConnectionReady = futures::future::Shared<BoxFuture<'static, tg::Result<()>>>;

type PendingProcess = BoxFuture<
	'static,
	(
		tg::Result<ConnectedEvent>,
		tokio::sync::mpsc::UnboundedReceiver<tg::Result<ProcessEvent>>,
		tg::runner::control::Process,
		Option<Responder>,
	),
>;

type SandboxControlSender = tangram_server_core::control::Sender<
	tg::sandbox::control::ServerMessage,
	tg::sandbox::control::ClientMessage,
>;

struct SpawnSandboxArg {
	#[cfg(target_os = "linux")]
	detached: Option<detach::Detached>,
	arg: SpawnSandboxTaskArg,
	boot: Arc<Boot>,
	event_sender: tokio::sync::mpsc::UnboundedSender<tg::Result<Event>>,
	stopper: Stopper,
}

struct SandboxTaskArg {
	#[cfg(target_os = "linux")]
	detached: Option<detach::Detached>,
	allocation: tangram_server_runner_core::capacity::Allocation,
	arg: tg::sandbox::create::Arg,
	boot: Arc<Boot>,
	created_at: i64,
	creator: tg::Principal,
	event_sender: tokio::sync::mpsc::UnboundedSender<tg::Result<Event>>,
	handoff: Option<tangram_server_runner_core::handoff::Handoff>,
	id: tg::sandbox::Id,
	kept: Arc<AtomicBool>,
	location: tg::Location,
	owner: tg::Principal,
	placed: bool,
	process: Option<tg::runner::control::Process>,
	public: bool,
	stopper: Stopper,
	token: Option<String>,
}

/// The output of a boot's task once the boot ended locally, with the boot's control stream, on which the end of the boot is written, and the state that the runner retains after the end.
struct SandboxTaskOutput {
	connected: ConnectionReady,

	control: control::Control,

	ending: Ending,

	/// The guard that discards the boot's state when it is dropped.
	guard: Box<dyn Send>,

	process_tasks: JoinSet<tg::Result<()>>,

	session: Session,
}

/// A boot's task that failed, with the boot's control stream if it is connected, on which the end of the boot records the failure.
struct Failed {
	control: Option<control::Control>,
	error: tg::Error,
}

/// What the end of a boot needs, which the boot's task gets before it runs.
struct EndBootArg {
	allocation: tg::runner::Capacity,

	boot: Arc<Boot>,

	create: tg::sandbox::create::Arg,

	created_at: i64,

	creator: tg::Principal,

	event_sender: tokio::sync::mpsc::UnboundedSender<tg::Result<Event>>,

	/// Whether a failed boot's task kept the sandbox's directory, so that the sandbox can start again.
	kept: Arc<AtomicBool>,

	location: tg::Location,

	owner: tg::Principal,

	stopper: Stopper,
}

/// The end of a boot that the runner wrote: the end's number, whether the boot's control stream recorded it, and the processes that the end finished from the runner's memory.
struct WrittenEnd {
	recorded: bool,
	sequence: u64,
	unfinished: Vec<tg::runner::control::Process>,
}

/// What the data of a sandbox whose boot failed is made from.
struct EndedBootDataArg {
	allocation: tg::runner::Capacity,
	boot: u64,
	create: tg::sandbox::create::Arg,
	creator: tg::Principal,
	error: tg::Either<tg::error::Data, tg::error::Id>,
	id: tg::sandbox::Id,
	location: tg::Location,
	owner: tg::Principal,
	status: tg::sandbox::Status,
}

struct GetSandboxControlStreamArg<'a> {
	allocation: tg::runner::Capacity,
	boot: u64,
	create: tg::sandbox::create::Arg,
	created_at: i64,
	creator: tg::Principal,
	held: &'a Arc<Boot>,
	id: &'a tg::sandbox::Id,
	input_stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	location: &'a tg::Location,
	owner: tg::Principal,
	proof: Option<tg::sandbox::id::Proof>,
	sequence: u64,
}

struct ConnectedSandboxControl {
	requests:
		BoxStream<'static, tg::Result<tg::control::Event<tg::sandbox::control::ServerMessage>>>,
	token: String,
}

struct SandboxTaskInnerArg {
	boot: Arc<Boot>,
	connected: ConnectionReady,
	control: control::Control,
	create_output: CreateSandboxOutput,
	event_sender: tokio::sync::mpsc::UnboundedSender<tg::Result<Event>>,
	id: tg::sandbox::Id,
	kept: Arc<AtomicBool>,
	location: tg::Location,
	process_stopper: Stopper,
	process_task_output: Vec<SpawnProcessTaskOutput>,
	process_tasks: JoinSet<tg::Result<()>>,
	processes: Arc<tangram_server_process_core::Processes>,
	state: tg::sandbox::get::Output,
	stopper: Stopper,
}

struct RunSandboxTaskArg {
	boot: Arc<Boot>,
	connected: ConnectionReady,
	control: control::Control,
	directory: directory::Id,
	event_sender: tokio::sync::mpsc::UnboundedSender<tg::Result<Event>>,
	guest_url: tangram_uri::Uri,
	id: tg::sandbox::Id,
	location: tg::Location,
	process_stopper: Stopper,
	process_task_output: Vec<SpawnProcessTaskOutput>,
	process_tasks: JoinSet<tg::Result<()>>,
	processes: Arc<tangram_server_process_core::Processes>,
	sandbox: tangram_sandbox::Sandbox,
	serve_interrupt: Stopper,
	serve_ready: Option<tokio::sync::oneshot::Sender<()>>,
	serve_task: Task<()>,
	state: tg::sandbox::get::Output,
	stopper: Stopper,
}

/// The end of a boot's task, with the boot's control stream, how the boot ended, and the process tasks that the runner retains.
struct RunSandboxTaskOutput {
	control: control::Control,
	ending: Ending,
	process_tasks: JoinSet<tg::Result<()>>,
}

/// How a boot ended locally, which the end of the boot records: the sandbox's data at the end, the boot's processes, and whether the end stops the sandbox or destroys it.
struct Ending {
	data: tg::sandbox::get::Output,
	processes: Vec<tg::process::Id>,
	teardown: Teardown,
}

struct LingerSandboxTaskArg {
	boot: Arc<Boot>,
	control: Option<control::Control>,
	process_tasks: JoinSet<tg::Result<()>>,
	stopper: Stopper,
}

/// The phase of a boot in which the boot's control stream serves a request.
#[derive(Clone, Copy)]
enum Phase<'a> {
	/// The boot's sandbox is being destroyed, or the boot ended locally.
	Ended,

	/// The sandbox is started at the boot. A boot on the shortcut path is reported once its scheduler acknowledged it.
	Started { reported: bool },

	/// The sandbox is stopping at the boot, and a destroy that arrives turns the stop into a destroy.
	Stopping {
		destroy: &'a std::sync::Mutex<Option<DestroyRequest>>,
	},
}

/// A destroy that arrived while a sandbox was stopping.
struct DestroyRequest {
	error: Option<tg::error::Data>,
}

/// What serving a request of a boot's control stream leaves for the loop of the boot's task.
enum Handled {
	/// The request was answered.
	Done,

	/// The request ends the boot, which stops the sandbox or destroys it.
	End(Teardown),

	/// The request spawns a process that the boot accepted.
	Spawn(Spawn),
}

/// A spawn that the boot of a started sandbox accepted, which the loop of the boot's task starts.
struct Spawn {
	process: tg::runner::control::Process,
	public: bool,
	responder: Responder,
}

/// The answer of a boot to a spawn before the boot accepts the spawn's process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SpawnAnswer {
	/// The sandbox is started at the boot, which says yes if it accepts the process and no otherwise.
	Accept,

	/// The boot says no, because the spawn is for an earlier boot of the sandbox, which is over.
	Earlier,

	/// The boot says no, because it is over.
	Over,

	/// The boot asks the sender to send the spawn again.
	Retry(tg::control::Retry),
}

/// The directory on which a sandbox is created.
enum Directory {
	/// The directory of a stopped sandbox, which starts again on its files.
	Existing {
		#[cfg(target_os = "linux")]
		detached: Option<tangram_sandbox::Detached>,
		#[cfg(target_os = "linux")]
		filesystem_project_id: Option<u32>,
		id: directory::Id,
	},

	/// A new directory for a sandbox's first boot, which is assigned to the sandbox.
	New { sandbox: tg::sandbox::Id },

	/// A new directory for a pooled sandbox, which is assigned to a sandbox when the sandbox claims it.
	Pooled,
}

impl Component {
	pub(crate) fn resolve_sandbox_backend(
		&self,
		server: &Server,
	) -> tg::Result<tangram_sandbox::Backend> {
		let backend = match &server.config.runner.backend {
			tangram_server_core::config::RunnerBackend::Builtin(_) => {
				tangram_sandbox::Backend::Builtin
			},
			tangram_server_core::config::RunnerBackend::Bubblewrap(config) => {
				tangram_sandbox::Backend::Bubblewrap {
					path: config.path.clone(),
				}
			},
			tangram_server_core::config::RunnerBackend::CloudHypervisor(config) => {
				let image_path = self
					.sandbox_assets
					.image
					.clone()
					.ok_or_else(|| tg::error!("the cloud-hypervisor image is unavailable"))?;
				let snapshot = self.sandbox_assets.snapshot.clone();
				tangram_sandbox::Backend::CloudHypervisor(tangram_sandbox::CloudHypervisor {
					cloud_hypervisor_path: config.cloud_hypervisor_path.clone(),
					dax: config.dax.map(|dax| dax.window_size as u64),
					image_path,
					kernel_path: config.kernel_path.clone(),
					max_cpu: config.max_cpu,
					max_memory: config.max_memory,
					network_interface_timeout: config.network_interface_timeout,
					ready_timeout: config.ready_timeout,
					serial_connect_interval: config.serial_connect_interval,
					serial_connect_timeout: config.serial_connect_timeout,
					snapshot,
					snapshot_cpu: config.snapshot_cpu,
					snapshot_memory: config.snapshot_memory,
				})
			},
			tangram_server_core::config::RunnerBackend::Gvisor(config) => {
				tangram_sandbox::Backend::Gvisor {
					path: config.path.clone(),
					platform: config.platform,
				}
			},
			tangram_server_core::config::RunnerBackend::Seatbelt => {
				tangram_sandbox::Backend::Seatbelt
			},
		};
		if cfg!(target_os = "linux") && matches!(backend, tangram_sandbox::Backend::Seatbelt) {
			return Err(tg::error!("the seatbelt backend requires macos"));
		}
		if cfg!(target_os = "macos") && !matches!(backend, tangram_sandbox::Backend::Seatbelt) {
			return Err(tg::error!("the selected backend requires linux"));
		}
		Ok(backend)
	}

	pub fn spawn_sandbox_task(
		&self,
		server: &Server,
		arg: SpawnSandboxTaskArg,
	) -> SpawnSandboxTaskOutput {
		let (event_sender, event_receiver) = tokio::sync::mpsc::unbounded_channel();

		// Use the sandbox's ID and token from its assignment, or, on the shortcut path, derive the ID and receive the token in the control connection's header.
		let mut arg = arg;
		let (id, token, proof) =
			match self.create_sandbox_identity(arg.scheduled, arg.id.take(), arg.token.take()) {
				Ok(identity) => identity,
				Err(error) => {
					tracing::error!(error = %error.trace(), "the sandbox task failed");
					event_sender.send(Err(error)).ok();
					return SpawnSandboxTaskOutput {
						events: event_receiver,
					};
				},
			};
		arg.id = Some(id.clone());
		arg.token = token;

		// Hold the boot from now on, remembering the boot's initial process, so that the end of the boot finishes it if it does not finish. This server spawned the initial process of a boot on the shortcut path, and the sandbox's scheduler offered the initial process of any other boot.
		let boot = Boot::new(
			arg.boot,
			id,
			arg.location.clone(),
			proof,
			arg.scheduled,
			arg.sequence,
		);
		let boot = Arc::new(boot);
		if let Some(process) = &arg.process {
			let accepted = boot.accept(process.clone(), !arg.scheduled);
			debug_assert!(accepted, "a new boot accepts its initial process");
		}
		self.state.boots.insert(boot.clone());

		let task_id = tangram_server_core::control::id();
		let mut task = self.sandbox_tasks.spawn(task_id, |stopper| {
			let component = self.clone();
			let server = server.clone();
			async move {
				// Run the sandbox task.
				let session = server.session(&server.context);
				let arg = SpawnSandboxArg {
					#[cfg(target_os = "linux")]
					detached: None,
					arg,
					boot,
					event_sender,
					stopper,
				};
				component.sandbox_task(&session, arg).boxed().await;
			}
			.in_current_span()
		});
		task.detach();
		SpawnSandboxTaskOutput {
			events: event_receiver,
		}
	}
}

impl Component {
	/// Record that the runner accepted a stop or destroy, so that reads report it before the teardown finishes.
	fn set_sandbox_status(session: &Session, id: &tg::sandbox::Id, status: tg::sandbox::Status) {
		if let Some(mut state) = session
			.server
			.components
			.runner
			.state()
			.sandboxes
			.get_mut_by_id(id)
		{
			state.status = status;
			state.changed.send_replace(());
		}
	}

	/// Respond that the runner does not hold the boot, which asks the request's sender to send the request again.
	async fn send_sandbox_not_holder_response(responder: Responder) -> tg::Result<()> {
		responder
			.send_retry(tg::control::Retry::NotHolder)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the sandbox control response"))
	}

	#[tracing::instrument(name = "sandbox.lifecycle", level = "info", skip_all, fields(runner = self.state.id().as_ref().map(ToString::to_string), sandbox = arg.arg.id.as_ref().map(ToString::to_string)))]
	async fn sandbox_task(&self, session: &Session, arg: SpawnSandboxArg) {
		let SpawnSandboxArg {
			#[cfg(target_os = "linux")]
			detached,
			arg,
			boot,
			event_sender,
			stopper,
		} = arg;
		let id = boot.sandbox.clone();

		// Run the sandbox task.
		let created_at = session.server.clock.unix_timestamp();
		let kept = Arc::new(AtomicBool::new(false));
		let end = EndBootArg {
			allocation: arg.allocation.capacity(),
			boot: boot.clone(),
			create: arg.arg.clone(),
			created_at,
			creator: arg.creator.clone(),
			event_sender: event_sender.clone(),
			kept: kept.clone(),
			location: arg.location.clone(),
			owner: arg.owner.clone(),
			stopper: stopper.clone(),
		};
		let task_arg = SandboxTaskArg {
			#[cfg(target_os = "linux")]
			detached,
			allocation: arg.allocation,
			arg: arg.arg,
			boot: boot.clone(),
			created_at,
			creator: arg.creator,
			event_sender,
			handoff: arg.handoff,
			id: id.clone(),
			kept,
			location: arg.location,
			owner: arg.owner,
			placed: arg.placed,
			process: arg.process,
			public: arg.public,
			stopper,
			token: arg.token,
		};
		// Reattach a saved sandbox even during shutdown so its processes can be canceled normally.
		#[cfg(target_os = "linux")]
		let resuming = task_arg.detached.is_some();
		#[cfg(not(target_os = "linux"))]
		let resuming = false;
		let result = if !resuming && session.server.shutdown.borrow().is_some() {
			Err(Failed::from(tg::error!("the server is shutting down")))
		} else {
			std::panic::AssertUnwindSafe(self.sandbox_task_with_id(session, task_arg).boxed())
				.catch_unwind()
				.await
				.unwrap_or_else(|_| Err(Failed::from(tg::error!("the sandbox task panicked"))))
		};

		// End the boot, and then forget it, which lets a later boot of the sandbox create.
		let lingered = match result {
			Ok(None) => return,
			Ok(Some(output)) => {
				let SandboxTaskOutput {
					connected,
					mut control,
					ending,
					guard,
					process_tasks,
					session: linger_session,
				} = output;
				let teardown = ending.teardown;
				self.end_boot(session, &end, ending, Some(&mut control), connected)
					.boxed()
					.await;

				// Close the control stream of a stopped sandbox, so that the index serves it and its next boot's control stream is the only one.
				let control = match teardown {
					Teardown::Destroy => Some(control),
					Teardown::Stop => None,
				};
				let linger = LingerSandboxTaskArg {
					boot: boot.clone(),
					control,
					process_tasks,
					stopper: end.stopper.clone(),
				};
				Some((guard, linger, linger_session))
			},
			Err(Failed { control, error }) => {
				let ending = self.failed_boot_ending(session, &end, &error).await;
				let mut control = control;
				let connected = future::ok(()).boxed().shared();
				self.end_boot(session, &end, ending, control.as_mut(), connected)
					.boxed()
					.await;
				None
			},
		};
		self.state.boots.remove(&id, boot.number);
		self.state.sandboxes.notify_updated();

		// Linger the ended boot's state and control stream, and then discard them.
		if let Some((guard, linger, session)) = lingered {
			if let Err(error) = self.linger_sandbox_task(&session, linger).boxed().await {
				tracing::error!(error = %error.trace(), sandbox = %id, "failed to linger the sandbox");
			}
			drop(guard);
		}
	}

	/// End a boot that the runner held, which is the only function that writes a boot's end and reports it, whether its sandbox stopped or was destroyed, or the boot failed. Write the end while serving the boot's control stream, and then report the end to the runner's scheduler, which records the end itself if the boot's control stream could not. Record and report nothing for a boot that the runner abandoned, whose end the index already records, or for a boot on the shortcut path that numbered no write, because no index has a record of it.
	async fn end_boot(
		&self,
		session: &Session,
		arg: &EndBootArg,
		ending: Ending,
		control: Option<&mut control::Control>,
		connected: ConnectionReady,
	) {
		let boot = &arg.boot;
		let id = &boot.sandbox;

		// Write the end while serving the boot's control stream, unless the runner abandoned the boot or the boot is on the shortcut path and numbered no write.
		let write = boot.writes_end();
		let sender = control.as_ref().map(|control| control.sender());
		let end = async {
			let written = if write {
				let control = sender.map(|sender| (sender, connected));
				self.write_boot_end(session, arg, &ending, control).await
			} else {
				None
			};
			match ending.teardown {
				Teardown::Destroy => {
					tangram_server_core::checkpoint!(session.server, "runner.sandbox.destroyed", sandbox = %id)
						.await;
					tracing::info!(sandbox = %id, "destroyed the sandbox");
				},
				Teardown::Stop => {
					tangram_server_core::checkpoint!(session.server, "runner.sandbox.stopped", sandbox = %id)
						.await;
					tracing::info!(sandbox = %id, "stopped the sandbox");
				},
			}
			written
		}
		.boxed();
		let written = match control {
			Some(control) => {
				self.serve_control_while(session, boot, Phase::Ended, control, end)
					.await
			},
			None => end.await,
		};
		let Some(WrittenEnd {
			recorded,
			sequence,
			unfinished,
		}) = written
		else {
			arg.event_sender.send(Ok(Event::Destroyed)).ok();
			return;
		};

		// Record the end in this server's local copies of a sandbox whose home is remote.
		let Ending {
			data, processes, ..
		} = ending;
		if let Err(error) = self
			.record_ended_boot_local(
				session,
				id,
				&arg.location,
				arg.created_at,
				&data,
				&processes,
				&unfinished,
			)
			.await
		{
			tracing::error!(error = %error.trace(), sandbox = %id, "failed to record the end of the boot locally");
		}
		arg.event_sender.send(Ok(Event::Destroyed)).ok();

		// Report the end to the runner's scheduler with the end's number.
		let report = tg::runner::control::BootEndedClientRequestArg {
			boot: boot.number,
			created_at: arg.created_at,
			data,
			processes,
			proof: boot.proof.clone(),
			recorded,
			sandbox: id.clone(),
			sequence,
		};
		if let Err(error) = self.report_ended_boot_with_runner_control(report).await {
			tracing::error!(error = %error.trace(), sandbox = %id, "failed to report the end of the boot");
		}
	}

	/// Write the end of a boot. Finish the boot's unfinished processes from the runner's memory, wait for a server to answer every finish of the boot's processes, finishing again from memory a process whose finish was dropped before a server answered it, take the number of the end, and write the end on the boot's control stream once it is connected, which destroys a destroyed sandbox in the same write. Return the end's number, whether the control stream recorded the end, and the processes that the end finished from memory, or `None` if the runner abandoned the boot meanwhile.
	async fn write_boot_end(
		&self,
		session: &Session,
		arg: &EndBootArg,
		ending: &Ending,
		control: Option<(SandboxControlSender, ConnectionReady)>,
	) -> Option<WrittenEnd> {
		let boot = &arg.boot;
		let id = &boot.sandbox;

		// Finish the unfinished processes from the runner's memory, and take the number of the end once a server answered every finish of the boot's processes, unless the runner abandons the boot meanwhile.
		let error = Self::ended_process_error(&ending.data);
		let (sequence, finished) = boot
			.end_after_finishes(|processes| {
				self.finish_accepted_processes(session, boot, processes, error.clone());
			})
			.await?;

		// Write the end on the boot's control stream once it is connected.
		let Some((sender, connected)) = control else {
			let written = WrittenEnd {
				recorded: false,
				sequence,
				unfinished: finished,
			};
			return Some(written);
		};
		let result = async {
			// Let the scheduler record the end if the runner stops before control connects.
			tokio::select! {
				biased;
				result = connected => result?,
				() = arg.stopper.wait() => return Ok(false),
			}
			match ending.teardown {
				Teardown::Destroy => {
					Self::request_sandbox_destroy(
						&sender,
						id,
						ending.data.clone(),
						ending.processes.clone(),
						sequence,
					)
					.await
				},
				Teardown::Stop => {
					Self::request_sandbox_stop(
						&sender,
						id,
						ending.data.clone(),
						ending.processes.clone(),
						sequence,
					)
					.await
				},
			}?;
			Ok::<_, tg::Error>(true)
		}
		.await;
		if let Err(error) = &result {
			tracing::error!(error = %error.trace(), sandbox = %id, "failed to write the end of the boot");
		}

		let written = WrittenEnd {
			recorded: result.unwrap_or(false),
			sequence,
			unfinished: finished,
		};

		Some(written)
	}

	/// Get how a boot whose task failed ended, as `failed_teardown` decides.
	async fn failed_boot_ending(
		&self,
		session: &Session,
		arg: &EndBootArg,
		error: &tg::Error,
	) -> Ending {
		let boot = &arg.boot;
		let id = &boot.sandbox;
		tracing::error!(error = %error.trace(), sandbox = %id, "the sandbox task failed");
		arg.event_sender.send(Err(error.clone())).ok();

		// Get how the failed boot ends. Reserve the storage of a stopped sandbox's remaining directory again, which the failed boot's allocation released, and remove the remaining directory of a sandbox that the scheduler destroyed when it ended the boot that the runner abandoned.
		let exists = self.state.sandbox_directories.contains_key(id);
		let kept = arg.kept.load(Ordering::Acquire);
		let teardown = failed_teardown(boot.abandoned(), kept, boot.number, exists);
		match teardown {
			Teardown::Destroy if exists && boot.abandoned().is_some() => {
				if let Err(error) = self.remove_stopped_sandbox_directory(session, id).await {
					tracing::error!(error = %error.trace(), sandbox = %id, "failed to remove the sandbox directory");
				}
			},
			Teardown::Stop if exists => {
				self.reserve_stopped_sandbox_storage(id, arg.allocation.storage);
			},
			Teardown::Destroy | Teardown::Stop => {},
		}

		// Create the failed sandbox's data.
		let status = match teardown {
			Teardown::Destroy => tg::sandbox::Status::Destroyed,
			Teardown::Stop => tg::sandbox::Status::Stopped,
		};
		let entry = EndedBootDataArg {
			allocation: arg.allocation,
			boot: boot.number,
			create: arg.create.clone(),
			creator: arg.creator.clone(),
			error: Self::sandbox_error_data(session, error),
			id: id.clone(),
			location: arg.location.clone(),
			owner: arg.owner.clone(),
			status,
		};
		let data = Self::ended_boot_data(session, entry);
		let processes = boot.ids();

		Ending {
			data,
			processes,
			teardown,
		}
	}

	fn create_sandbox_identity(
		&self,
		scheduled: bool,
		id: Option<tg::sandbox::Id>,
		token: Option<String>,
	) -> tg::Result<(
		tg::sandbox::Id,
		Option<String>,
		Option<tg::sandbox::id::Proof>,
	)> {
		let runner = self
			.state
			.id()
			.ok_or_else(|| tg::error!("missing the runner id"))?;
		let identity = match (scheduled, id, token) {
			(true, Some(id), Some(token)) => (id, Some(token), None),
			(false, None, None) => {
				let (id, proof) = tg::sandbox::Id::with_runner(&runner);
				(id, None, Some(proof))
			},
			(true, _, _) => {
				return Err(tg::error!(
					"a scheduled sandbox requires both an id and a token"
				));
			},
			(false, _, _) => {
				return Err(tg::error!(
					"a shortcut sandbox must derive its own id and token"
				));
			},
		};
		Ok(identity)
	}

	async fn sandbox_task_with_id(
		&self,
		session: &Session,
		arg: SandboxTaskArg,
	) -> Result<Option<SandboxTaskOutput>, Failed> {
		let SandboxTaskArg {
			#[cfg(target_os = "linux")]
			detached,
			allocation,
			arg,
			boot,
			created_at,
			creator,
			event_sender,
			handoff,
			id,
			kept,
			location,
			owner,
			placed,
			process,
			public,
			stopper,
			token,
		} = arg;
		let number = boot.number;
		let proof = boot.proof.clone();
		#[cfg(target_os = "linux")]
		let mut allocation = allocation;

		// Apply the allocation only to the runtime configuration, keeping the request for later boots.
		let allocated = allocation.capacity();
		let mut runtime = arg.clone();
		tangram_server_sandbox_common::limit_sandbox_resources(&mut runtime, allocated);

		let runner = session
			.server
			.components
			.runner
			.state()
			.id()
			.ok_or_else(|| tg::error!("missing the runner id"))?;
		let shortcut = proof.is_some();
		let (token_sender, token_receiver) = tokio::sync::watch::channel(token.clone());
		let context = if let Some(token) = &token {
			Context {
				principal: tg::Principal::Sandbox(id.clone()),
				token: Some(token.clone()),
				..session.context.clone()
			}
		} else {
			Context {
				principal: tg::Principal::Runner(runner),
				token: session.server.config.runner.token.clone(),
				..session.context.clone()
			}
		};
		let connection_session = session.server.session(&context);

		// Create the sandbox concurrently with its control stream, starting a restarted sandbox on its directory after the previous boot's state is gone.
		#[cfg(target_os = "linux")]
		let physical = detached.as_ref().map(|state| state.physical.clone());
		#[cfg(target_os = "linux")]
		let reattach = physical.is_some();
		#[cfg(not(target_os = "linux"))]
		let reattach = false;
		let create_future = if number > 0 || reattach {
			let component = self.clone();
			let session = session.clone();
			let arg = runtime;
			let id = id.clone();
			let kept = kept.clone();
			let boot = boot.clone();
			async move {
				// Wait for the earlier boots of the sandbox to end locally.
				session
					.server
					.components
					.runner
					.state()
					.boots
					.wait_ended_before(&id, number)
					.await;

				// Create nothing for a boot that the runner abandoned while it waited.
				if boot.abandoned().is_some() {
					return Err(tg::error!(%id, "the runner abandoned the boot"));
				}

				// Fail a restarted boot of a sandbox that was on this runner and has no directory, because its files were lost, which destroys the sandbox, and create a sandbox that was never on a runner.
				let Some(directory) = component.try_get_sandbox_directory(&id) else {
					if placed {
						return Err(tg::error!(%id, "the sandbox's directory was lost"));
					}
					return component
						.create_sandbox_with_pool(&session, arg, handoff, &id)
						.await;
				};

				// Report the storage usage of the previous boot's stopped directory until the start, which ends the stopped period, using the previous boot's state while the runner retains it, and its local record otherwise.
				let stopped_at = if reattach {
					None
				} else {
					match component
						.state
						.sandboxes
						.get_by_id(&id)
						.filter(|sandbox| sandbox.boot.number == number - 1)
						.map(|sandbox| sandbox.stopped_at)
					{
						Some(stopped_at) => stopped_at,
						None => session
							.server
							.index
							.try_get_sandboxes(std::slice::from_ref(&id))
							.await
							.ok()
							.and_then(|mut indexed| indexed.pop().flatten())
							.and_then(|sandbox| sandbox.data)
							.and_then(|data| data.data.stopped_at),
					}
				};
				if let Some(stopped_at) = stopped_at {
					component.spawn_report_restarted_sandbox_usage(
						&session,
						&id,
						number - 1,
						stopped_at,
					);
				}

				let directory = Directory::Existing {
					#[cfg(target_os = "linux")]
					detached: physical,
					#[cfg(target_os = "linux")]
					filesystem_project_id: component
						.state
						.stopped_project_ids
						.get(&id)
						.map(|entry| entry.value().value()),
					id: directory,
				};

				// Create the sandbox on its directory, which a failure keeps.
				let result = component
					.create_sandbox_inner(&session, arg, handoff, directory)
					.await;
				if result.is_err() {
					kept.store(true, Ordering::Release);
				}
				result
			}
			.boxed()
		} else {
			self.create_sandbox_with_pool(session, runtime, handoff, &id)
				.boxed()
		};
		let capacity = session.server.config.runner.sandbox_channel_capacity;
		let (input, input_receiver) = tokio::sync::mpsc::channel(capacity);
		let input_stream = tokio_stream::wrappers::ReceiverStream::new(input_receiver)
			.map(|message: Box<tg::sandbox::control::ClientMessage>| Ok(*message))
			.boxed();

		// Connect the control stream in a task, so that the connection proceeds while nothing polls it. The connection's write is the runner's first write of the boot.
		let sequence = boot
			.next()
			.ok_or_else(|| tg::error!(%id, "the runner abandoned the boot"))?;
		let connect_task = Task::spawn({
			let boot = boot.clone();
			let component = self.clone();
			let create = arg.clone();
			let creator = creator.clone();
			let id = id.clone();
			let location = location.clone();
			let owner = owner.clone();
			move |_| async move {
				let connect_arg = GetSandboxControlStreamArg {
					allocation: allocated,
					boot: number,
					create,
					created_at,
					creator,
					held: &boot,
					id: &id,
					input_stream,
					location: &location,
					owner,
					proof,
					sequence,
				};
				let connection = component
					.get_sandbox_control_stream(&connection_session, connect_arg)
					.await?;

				// Send the token from the header, so that the sandbox's requests stop claiming the sandbox with the runner's token.
				token_sender.send_replace(Some(connection.token.clone()));

				Ok::<_, tg::Error>(connection)
			}
		});
		let mut connect_future: BoxFuture<'static, tg::Result<ConnectedSandboxControl>> =
			async move {
				connect_task.wait().await.map_err(|error| {
					tg::error!(!error, "the sandbox control connect task panicked")
				})?
			}
			.boxed();
		let mut create_future = pin!(create_future);
		let mut connection = None;
		let create_output = loop {
			tokio::select! {
				result = &mut create_future => break result,
				result = &mut connect_future, if connection.is_none() => {
					connection = Some(result?);
				},
			}
		};

		// Fail the boot if the sandbox cannot be created, with the boot's control stream once it is connected, so that the end of the boot records the failure and the sandbox does not remain started.
		let create_output = match create_output {
			Ok(output) => output,
			Err(error) => {
				tracing::error!(error = %error.trace(), sandbox = %id, "failed to create the sandbox");
				let connection = match connection {
					Some(connection) => Some(connection),
					None if boot.abandoned().is_none() => connect_future.await.ok(),
					None => None,
				};
				let control = connection.map(|connection| {
					let (_, local) = tokio::sync::mpsc::channel(1);
					let control = tangram_server_core::control::Stream::new_reconnecting(
						connection.requests,
						input,
						tangram_server_core::control::stream_options(
							&session.server.config.control,
						),
					);
					control::Control::new(control, local)
				});
				return Err(Failed { control, error });
			},
		};
		tracing::Span::current().record("sandbox", tracing::field::display(&id));
		tracing::info!(runner = self.state.id().as_ref().map(ToString::to_string), sandbox = %id, "created the sandbox");
		let process = process
			.map(|process| Self::prepare_process(process, &id))
			.transpose()?;
		let context = Context {
			principal: tg::Principal::Sandbox(id.clone()),
			token: token.clone(),
			..session.context.clone()
		};
		let session = session.server.session(&context);
		let sandbox_create = shortcut.then(|| tg::process::control::SandboxCreate {
			allocation: Some(allocated),
			arg: arg.clone(),
			created_at,
			creator: creator.clone(),
			owner: owner.clone(),
			runner: self.state.id(),
		});

		// Take the sandbox's CPU minimum from its lender, and record its CPU share so that its borrowers can take theirs from it.
		#[cfg(target_os = "linux")]
		{
			let result = create_output
				.sandbox
				.set_cpu_lender(allocation.cpu_lender())
				.await;
			if let Err(error) = result {
				tracing::warn!(error = %error.trace(), "failed to set the sandbox CPU lender");
			}
			allocation.set_cpu_share(create_output.sandbox.cpu_share().await);
		}

		// Store the identified sandbox state before starting any processes.
		let allocation = Arc::new(tokio::sync::Mutex::new(Some(allocation)));
		let index = create_output.sandbox.index();
		let processes = Arc::new(tangram_server_process_core::Processes::default());
		let control_channel_capacity = session.server.config.sandbox.control_channel_capacity;
		let (control_sender, control_receiver) =
			tangram_server_sandbox_core::control::local::Local::new(control_channel_capacity);
		let state = tangram_server_runner_core::sandbox::State {
			allocation: Some(allocation),
			boot: boot.clone(),
			capacity: allocated,
			changed: tokio::sync::watch::channel(()).0,
			control_sender,
			create: arg,
			creator,
			error: None,
			expires_at: None,
			id: id.clone(),
			location: location.clone(),
			owner,
			process_ids: {
				#[cfg(target_os = "linux")]
				let ids = detached.as_ref().map_or_else(Default::default, |state| {
					state
						.process_ids
						.iter()
						.cloned()
						.map(|id| (id, ()))
						.collect()
				});
				#[cfg(not(target_os = "linux"))]
				let ids = indexmap::IndexMap::default();
				ids
			},
			processes: processes.clone(),
			sandbox: Some(create_output.sandbox.clone()),
			status: tg::sandbox::Status::Started,
			stopped_at: None,
			token: token_receiver,
			usage: None,
			vfs: create_output.vfs.as_ref().map(|vfs| vfs.provider()),
		};
		self.state.sandboxes.insert(index, state);
		let server = session.server.clone();
		let id_for_cleanup = id.clone();
		let guard = std::mem::DropGuard::new((), move |()| {
			drop(server.components.runner.state().sandboxes.remove(index));

			// Let tests observe that the runner discarded the sandbox state.
			if server.checkpoints.is_some() {
				let server = server.clone();
				let id = id_for_cleanup.clone();
				tokio::spawn(async move {
					tangram_server_core::checkpoint!(server, "runner.sandbox.state.removed", sandbox = %id).await;
				});
			}
		});
		tangram_server_core::checkpoint!(session.server, "runner.sandbox.state.inserted", index, sandbox = %id)
			.await;

		// Start no process in a boot that the runner abandoned while it was starting.
		let process = process.filter(|_| boot.abandoned().is_none());

		// Bind the pooled VFS to this sandbox before starting any processes.
		if let Some(vfs) = &create_output.vfs {
			vfs.provider()
				.set_principal(tg::Principal::Sandbox(id.clone()));
		}

		// Begin accounting before starting any workload processes.
		create_output.sandbox.activate().await?;

		// Spawn the process before waiting for the control stream.
		let mut process_tasks = JoinSet::new();
		let process_stopper = Stopper::new();
		let (sandbox_ready_sender, sandbox_ready_receiver) = tokio::sync::oneshot::channel();
		let process_task_output = process.map(|process| {
			let arg = SpawnProcessTaskArg {
				from_control: false,
				resume: None,
				boot: boot.clone(),
				guest_url: &create_output.guest_url,
				linger_stopper: stopper.clone(),
				location: location.clone(),
				process,
				process_stopper: &process_stopper,
				process_tasks: &mut process_tasks,
				processes: processes.clone(),
				public,
				sandbox: &create_output.sandbox,
				sandbox_create,
				sandbox_ready_receiver: Some(sandbox_ready_receiver),
			};
			self.spawn_process_task(&session, arg)
		});

		let process_task_output = process_task_output.into_iter().collect::<Vec<_>>();
		#[cfg(target_os = "linux")]
		let process_task_output = if let Some(detached) = detached {
			let mut outputs = Vec::new();
			for resume in detached.processes {
				let arg = SpawnProcessTaskArg {
					from_control: false,
					boot: boot.clone(),
					guest_url: &create_output.guest_url,
					linger_stopper: stopper.clone(),
					location: location.clone(),
					process: resume.request.clone(),
					process_stopper: &process_stopper,
					process_tasks: &mut process_tasks,
					processes: processes.clone(),
					public: false,
					resume: Some(resume),
					sandbox: &create_output.sandbox,
					sandbox_create: None,
					sandbox_ready_receiver: None,
				};
				outputs.push(self.spawn_process_task(&session, arg));
			}
			outputs
		} else {
			process_task_output
		};

		// Drive the control stream alongside local requests.
		let (connected_sender, connected_receiver) = tokio::sync::oneshot::channel();

		// Let a process on the shortcut path start without waiting for the control stream, because its start creates the sandbox and the sandbox's control service verifies the runner.
		let mut sandbox_ready_sender = Some(sandbox_ready_sender);
		if shortcut && let Some(sender) = sandbox_ready_sender.take() {
			sender.send(()).ok();
		}
		let requests = futures::stream::once(async move {
			let connection = if let Some(connection) = connection {
				connection
			} else {
				connect_future.await?
			};
			if let Some(sender) = sandbox_ready_sender {
				sender.send(()).ok();
			}
			connected_sender.send(()).ok();
			Ok::<_, tg::Error>(connection.requests)
		})
		.try_flatten()
		.boxed();
		let control = tangram_server_core::control::Stream::new_reconnecting(
			requests,
			input,
			tangram_server_core::control::stream_options(&session.server.config.control),
		);
		let control = control::Control::new(control, control_receiver);
		let connected = async move {
			connected_receiver
				.await
				.map_err(|_| tg::error!("the sandbox failed before connecting"))
		}
		.boxed()
		.shared();
		let state = session
			.server
			.components
			.runner
			.state()
			.sandboxes
			.get(index)
			.expect("the sandbox state was not found")
			.data();
		let arg = SandboxTaskInnerArg {
			boot,
			connected: connected.clone(),
			control,
			create_output,
			event_sender,
			id: id.clone(),
			kept,
			location: location.clone(),
			process_stopper,
			process_task_output,
			process_tasks,
			processes,
			state,
			stopper,
		};
		let Some(RunSandboxTaskOutput {
			control,
			ending,
			process_tasks,
		}) = self.sandbox_task_inner(&session, arg).boxed().await?
		else {
			return Ok(None);
		};
		let output = SandboxTaskOutput {
			connected,
			control,
			ending,
			guard: Box::new(guard),
			process_tasks,
			session,
		};

		Ok(Some(output))
	}

	#[tracing::instrument(
		name = "sandbox.acquire",
		level = "debug",
		skip_all,
		err(level = "debug")
	)]
	async fn create_sandbox_with_pool(
		&self,
		session: &Session,
		arg: tg::sandbox::create::Arg,
		handoff: Option<tangram_server_runner_core::handoff::Handoff>,
		id: &tg::sandbox::Id,
	) -> tg::Result<CreateSandboxOutput> {
		// Validate the sandbox's network and mounts before claiming a warm sandbox.
		if session.server.config.runner.backend.harden() {
			validate_hardened_sandbox(&arg)?;
		}
		#[cfg(target_os = "linux")]
		validate_native_mounts(&self.resolve_sandbox_backend(&session.server)?, &arg)?;
		if let Some(task) = self.sandbox_pool.take(&arg, self, session) {
			if let Some(output) = self
				.claim_pooled_sandbox(session, &arg, handoff.as_ref(), id, task)
				.await
			{
				return Ok(output);
			}
		} else {
			tracing::debug!("creating a sandbox after a pool miss");
		}

		// Create the sandbox cold.
		let directory = Directory::New {
			sandbox: id.clone(),
		};
		self.create_sandbox_inner(session, arg, handoff, directory)
			.await
	}

	/// Claim a warm sandbox from the pool, waiting for it if it is not ready, or return `None` if it fails, so that the caller creates a sandbox cold.
	async fn claim_pooled_sandbox(
		&self,
		session: &Session,
		arg: &tg::sandbox::create::Arg,
		handoff: Option<&tangram_server_runner_core::handoff::Handoff>,
		id: &tg::sandbox::Id,
		task: Task<tg::Result<CreateSandboxOutput>>,
	) -> Option<CreateSandboxOutput> {
		// Wait for the warm sandbox and configure it.
		let result = match flatten_create_sandbox_result(task.wait().await) {
			Ok(output) => {
				self.configure_pooled_sandbox(session, arg, handoff, output)
					.await
			},
			Err(error) => Err(error),
		};
		let output = match result {
			Ok(output) => output,
			Err(error) => {
				tracing::warn!(
					error = %error.trace(),
					"failed to claim a sandbox from the pool; falling back to cold creation",
				);
				return None;
			},
		};

		// Assign the sandbox's directory.
		let output = self.assign_sandbox_directory(output, id).await?;
		tangram_server_core::checkpoint!(
			session.server,
			"runner.sandbox.pool.take",
			index = output.sandbox.index(),
			path = %output.temp.path().display(),
			pid = output.sandbox.pid(),
		)
		.await;
		tracing::debug!(
			index = output.sandbox.index(),
			"claimed a sandbox from the pool"
		);

		Some(output)
	}

	async fn configure_pooled_sandbox(
		&self,
		#[cfg_attr(not(target_os = "linux"), expect(unused_variables))] session: &Session,
		#[cfg_attr(not(target_os = "linux"), expect(unused_variables))]
		arg: &tg::sandbox::create::Arg,
		#[cfg_attr(not(target_os = "linux"), expect(unused_variables))] handoff: Option<
			&tangram_server_runner_core::handoff::Handoff,
		>,
		#[cfg_attr(not(target_os = "linux"), expect(unused_mut))] mut output: CreateSandboxOutput,
	) -> tg::Result<CreateSandboxOutput> {
		#[cfg(target_os = "linux")]
		{
			let mut configure = arg.clone();
			if session.server.config.runner.backend.storage_limits() {
				let resources = session
					.server
					.config
					.runner
					.backend
					.resources(&session.server.config.runner.resources);
				let storage = tg::sandbox::Resource {
					max: resources.max_filesystem_size,
					min: 0,
				};
				configure.storage.get_or_insert(storage);
			} else {
				configure.storage = None;
			}
			let mount_sources = handoff.map_or_default(|handoff| handoff.mounts.clone());
			tangram_server_core::checkpoint!(
				session.server,
				"runner.sandbox.pool.configure",
				path = %output.temp.path().display(),
			)
			.await;
			if let Err(error) = output.sandbox.configure(configure, mount_sources).await {
				tangram_server_core::checkpoint!(session.server, "runner.sandbox.pool.reject",)
					.await;
				if let Err(error) = self::pool::destroy(output).await {
					tracing::warn!(error = %error.trace(), "failed to destroy a rejected pooled sandbox");
				}
				return Err(tg::error!(!error, "failed to configure a pooled sandbox"));
			}
		}

		Ok(output)
	}

	/// Assign an unassigned sandbox's directory to the sandbox before the sandbox runs a process, and then keep the directory, so that a crash or termination leaves the sandbox's files where its next boot finds them, or destroy the sandbox and return `None` if the assignment fails.
	async fn assign_sandbox_directory(
		&self,
		mut output: CreateSandboxOutput,
		id: &tg::sandbox::Id,
	) -> Option<CreateSandboxOutput> {
		if let Err(error) = directory::write(output.temp.path(), id) {
			tracing::warn!(error = %error.trace(), sandbox = %id, "failed to assign a pooled sandbox's directory; falling back to cold creation");
			if let Err(error) = self::pool::destroy(output).await {
				tracing::warn!(error = %error.trace(), "failed to destroy an unassigned pooled sandbox");
			}
			return None;
		}
		self.state
			.sandbox_directories
			.insert(id.clone(), output.directory);
		output.temp.set_preserve(true);
		Some(output)
	}

	#[tracing::instrument(
		name = "sandbox.create",
		level = "debug",
		skip_all,
		err(level = "debug")
	)]
	async fn create_sandbox_inner(
		&self,
		session: &Session,
		mut arg: tg::sandbox::create::Arg,
		#[cfg_attr(not(target_os = "linux"), expect(unused_variables))] handoff: Option<
			tangram_server_runner_core::handoff::Handoff,
		>,
		directory: Directory,
	) -> tg::Result<CreateSandboxOutput> {
		let isolation = self.resolve_sandbox_backend(&session.server)?;
		let prepare = matches!(directory, Directory::Pooled)
			&& matches!(
				isolation,
				tangram_sandbox::Backend::Builtin | tangram_sandbox::Backend::Bubblewrap { .. }
			);

		let mut resources = session
			.server
			.config
			.runner
			.backend
			.resources(&session.server.config.runner.resources);
		if matches!(
			&isolation,
			tangram_sandbox::Backend::Builtin
				| tangram_sandbox::Backend::Bubblewrap { .. }
				| tangram_sandbox::Backend::Gvisor { .. }
		) && session.server.config.runner.backend.harden()
		{
			validate_hardened_sandbox(&arg)?;
		}
		#[cfg(target_os = "linux")]
		validate_native_mounts(&isolation, &arg)?;

		#[cfg(target_os = "linux")]
		self.sandbox_assets
			.ensure_cloud_hypervisor(&session.server, &isolation)
			.await?;

		let rootfs_path = self.sandbox_assets.root.clone();

		// Enforce the sandbox storage maximum only when storage limits are enabled, because enforcement requires a filesystem with project quotas.
		if session.server.config.runner.backend.storage_limits() {
			let storage = tg::sandbox::Resource {
				max: resources.max_filesystem_size,
				min: 0,
			};
			arg.storage.get_or_insert(storage);
		} else {
			arg.storage = None;
		}

		// Apply the sandbox storage maximum.
		if let Some(storage) = arg.storage {
			storage.validate()?;
			if !isolation.uses_linux_namespaces() {
				return Err(tg::error!("storage bounds require container isolation"));
			}
			if let Some(max) = storage.max {
				resources.max_filesystem_size = Some(max);
			}
		}

		// Allocate the filesystem project ID, reusing the one that a restarted sandbox's directory already has, which stays reserved for the directory so that a failed start does not lose it.
		#[cfg(target_os = "linux")]
		let filesystem_project_id = match &isolation {
			backend
				if backend.uses_linux_namespaces()
					&& (resources.max_filesystem_inodes.is_some()
						|| resources.max_filesystem_size.is_some()
						|| arg.storage.is_some()) =>
			{
				let reused = match &directory {
					Directory::Existing {
						filesystem_project_id,
						..
					} => *filesystem_project_id,
					Directory::New { .. } | Directory::Pooled => None,
				};
				if let Some(value) = reused {
					resources.filesystem_project_id = Some(value);
					None
				} else {
					let project_id = self.state.create_filesystem_project_id()?;
					resources.filesystem_project_id = Some(project_id.value());
					Some(project_id)
				}
			},
			_ => None,
		};

		// Create the temp at the sandbox's directory, keeping an existing directory even if the start fails, and generating the ID of a new directory.
		#[cfg(target_os = "linux")]
		let detached = match &directory {
			Directory::Existing { detached, .. } => detached.clone(),
			_ => None,
		};
		let (id, assigned, mut temp) = match directory {
			Directory::Existing { id, .. } => {
				let path = Self::sandbox_directory_path(session, id);
				let mut temp = Temp::with_path(&session.server, path);
				temp.set_preserve(true);
				(id, None, temp)
			},
			Directory::New { sandbox } => {
				let id = directory::Id::new();
				let path = Self::sandbox_directory_path(session, id);
				let temp = Temp::with_path(&session.server, path);
				(id, Some(sandbox), temp)
			},
			Directory::Pooled => {
				let id = directory::Id::new();
				let path = Self::sandbox_directory_path(session, id);
				let temp = Temp::with_path(&session.server, path);
				(id, None, temp)
			},
		};
		#[cfg(target_os = "linux")]
		if let Some(project_id) = filesystem_project_id {
			temp.set_filesystem_project_id(project_id);
		}
		tokio::fs::create_dir_all(temp.path())
			.await
			.map_err(|error| tg::error!(!error, "failed to create the sandbox directory"))?;

		// Give the runner the directories that it prepares, which the workload of an earlier boot on the directory may have given to other identities of the sandbox.
		#[cfg(target_os = "linux")]
		if detached.is_none() {
			tangram_sandbox::unshare::reclaim_directories(
				&resources.ids,
				&session.server.tangram_path,
				temp.path(),
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to reclaim the sandbox directories"))?;
		}

		// Assign a new directory to its sandbox before the sandbox writes any file in it.
		if let Some(sandbox) = &assigned {
			directory::write(temp.path(), sandbox)?;
		}

		// Reuse the index that identifies the sandbox's network rules and VFS origin.
		#[cfg(target_os = "linux")]
		let index = detached
			.as_ref()
			.map_or_else(|| self.state.create_sandbox_index(), |state| state.index);
		#[cfg(not(target_os = "linux"))]
		let index = self.state.create_sandbox_index();

		#[cfg(target_os = "linux")]
		let reattaching = detached.is_some();
		#[cfg(not(target_os = "linux"))]
		let reattaching = false;
		#[cfg(target_os = "linux")]
		if reattaching && !matches!(isolation, tangram_sandbox::Backend::Builtin) {
			return Err(tg::error!("the sandbox backend changed during the restart"));
		}

		// Start an unbound per-sandbox VFS that denies access until its principal is set.
		#[cfg(target_os = "linux")]
		let (mut vfs, vfs_task, vfs_mount, fuse_sendfd) = match &isolation {
			tangram_sandbox::Backend::CloudHypervisor(vm) => {
				let socket = temp.path().join("vfs.sock");
				let vfs = session
					.server
					.components
					.vfs
					.start_virtiofs(
						&session.server,
						&socket,
						vm.dax,
						Origin::Sandbox(index),
						None,
					)
					.await
					.map_err(|error| tg::error!(!error, %index, "failed to start the store VFS"))?;
				(Some(vfs), None, None, None)
			},
			tangram_sandbox::Backend::Builtin
			| tangram_sandbox::Backend::Bubblewrap { .. }
			| tangram_sandbox::Backend::Gvisor { .. }
				if !reattaching
					&& session.server.checkouts_enabled()
					&& session.server.config.vfs.is_some() =>
			{
				let mount_path = temp.path().join("store");
				tokio::fs::create_dir_all(&mount_path)
					.await
					.map_err(|error| {
						tg::error!(!error, "failed to create the store mount directory")
					})?;

				if matches!(isolation, tangram_sandbox::Backend::Builtin) {
					// Create the socket pair over which the sandbox sends the mounted FUSE descriptor.
					let (sendfd, recvfd) = rustix::net::socketpair(
						rustix::net::AddressFamily::UNIX,
						rustix::net::SocketType::STREAM,
						rustix::net::SocketFlags::CLOEXEC,
						None,
					)
					.map_err(|error| tg::error!(!error, "failed to create the FUSE socket pair"))?;

					// Start the VFS concurrently, because it blocks until the sandbox mounts the filesystem and sends the descriptor.
					let mut options = session.server.config.vfs.clone().unwrap_or_default();
					options.sqpoll = false;
					let vfs_task = Task::spawn({
						let server = session.server.clone();
						let mount_path = mount_path.clone();
						move |_| {
							async move {
								let arg = tangram_server_core::vfs::MountArg {
									kind: tangram_server_core::vfs::Kind::Fuse,
									options,
									origin: Origin::Sandbox(index),
									path: &mount_path,
									principal: None,
									recvfd: Some(recvfd),
								};
								server.components.vfs.mount(&server, arg).await
							}
							.in_current_span()
						}
					});

					(None, Some(vfs_task), Some(mount_path), Some(sendfd))
				} else {
					let mut options = session.server.config.vfs.clone().unwrap_or_default();
					options.sqpoll = false;
					let arg = tangram_server_core::vfs::MountArg {
						kind: tangram_server_core::vfs::Kind::Fuse,
						options,
						origin: Origin::Sandbox(index),
						path: &mount_path,
						principal: None,
						recvfd: None,
					};
					let vfs = session
						.server
						.components
						.vfs
						.mount(&session.server, arg)
						.await
						.map_err(|error| tg::error!(!error, "failed to start the store VFS"))?;
					(Some(vfs), None, Some(mount_path), None)
				}
			},
			_ => (None, None, None, None),
		};
		#[cfg(target_os = "macos")]
		let (vfs, vfs_mount) = if session.server.components.vfs.mounted()
			&& session.server.config.vfs.as_ref().is_some_and(|config| {
				matches!(config.kind, tangram_server_core::config::VfsKind::Fskit)
			}) {
			let mount_path = temp.path().join("store");
			let arg = tangram_server_core::vfs::MountArg {
				kind: tangram_server_core::vfs::Kind::Fskit,
				options: session.server.config.vfs.clone().unwrap_or_default(),
				origin: Origin::Sandbox(index),
				path: &mount_path,
				principal: None,
				recvfd: None,
			};
			let vfs = session
				.server
				.components
				.vfs
				.mount(&session.server, arg)
				.await?;
			(Some(vfs), Some(mount_path))
		} else {
			(None, None)
		};

		// Create the listener.
		let listener_port = match &session.server.config.runner.backend {
			tangram_server_core::config::RunnerBackend::CloudHypervisor(config) => {
				Some(config.listener_port)
			},
			_ => None,
		};
		let (listener, guest_url, tangram_socket_path) = if reattaching {
			// The existing bind mount still references the guest's original listener.
			let path = tangram_sandbox::Sandbox::guest_tangram_socket_path_from_root(temp.path());
			(None, listener::unix_url(&path)?, None)
		} else {
			let (listener, url, path) =
				Self::run_create_listener(temp.path(), &isolation, &resources, listener_port)
					.await
					.map_err(
						|error| tg::error!(!error, %index, "failed to create the sandbox listener"),
					)?;
			(Some(listener), url, path)
		};

		// Create the sandbox with a readonly store mount.
		let store_path = session.server.store_path();
		let store_source = vfs_mount.clone().unwrap_or_else(|| store_path.clone());
		#[cfg(target_os = "macos")]
		let store_path = store_source.clone();
		let mut mounts = arg.mounts;
		mounts.push(tg::sandbox::Mount {
			readonly: true,
			source: store_source.clone(),
			target: store_path.clone(),
		});
		let network = match arg.network {
			None => None,
			Some(tg::sandbox::Network::Default) => Some(tangram_sandbox::Network::Default),
			Some(tg::sandbox::Network::Bridge(bridge)) => {
				Some(tangram_sandbox::Network::Bridge(tangram_sandbox::Bridge {
					ports: bridge.ports,
				}))
			},
			Some(tg::sandbox::Network::Host) => Some(tangram_sandbox::Network::Host),
		};
		let config = &session.server.config.sandbox;
		#[cfg(target_os = "linux")]
		let tangram_socket =
			if let Some(tangram_server_core::http::Listener::Unix { listener, .. }) = &listener {
				use std::os::fd::AsFd as _;
				Some(Arc::new(listener.as_fd().try_clone_to_owned().map_err(
					|error| tg::error!(!error, "failed to duplicate the guest API listener"),
				)?))
			} else {
				None
			};
		let arg = tangram_sandbox::Arg {
			backend: isolation,

			#[cfg(target_os = "linux")]
			cgroup_cleanup_interval: config.cgroup.cleanup_interval,

			#[cfg(target_os = "linux")]
			cgroup_cleanup_timeout: config.cgroup.cleanup_timeout,

			connect_timeout: config.connect_timeout,

			cpu: arg.cpu,

			#[cfg(target_os = "linux")]
			cpu_affinity: session.server.config.runner.cpu_affinity,

			#[cfg(target_os = "linux")]
			cpu_shares: Some(self.state.cpu_shares.clone()),

			#[cfg(target_os = "linux")]
			cpu_threads: Some(self.state.cpu_threads.clone()),

			dns: config.network.dns.clone(),

			#[cfg(target_os = "linux")]
			firewall: match config.network.firewall {
				tangram_server_core::config::SandboxNetworkFirewall::Iptables => {
					tangram_sandbox::network::Firewall::Iptables
				},
				tangram_server_core::config::SandboxNetworkFirewall::Nft => {
					tangram_sandbox::network::Firewall::Nft
				},
			},

			#[cfg(target_os = "linux")]
			fuse_fd: fuse_sendfd.map(Arc::new),

			hostname: arg.hostname,

			http2: config.http2,

			identity: session.server.path.clone(),

			index,

			#[cfg(target_os = "linux")]
			ip_pool: self.ip_pool.clone(),

			memory: arg.memory,

			memory_sampling_interval: session.server.config.runner.memory_sampling_interval,

			#[cfg(target_os = "linux")]
			mount_sources: handoff.map_or_default(|handoff| handoff.mounts),

			mounts,

			network,

			#[cfg(target_os = "linux")]
			network_startup_timeout: config.network.startup_timeout,

			nice: config.nice,

			path: temp.path().to_owned(),

			prepare,

			request_timeout: config.request_timeout,

			resources,

			rootfs_path,

			shutdown_timeout: config.shutdown_timeout,

			storage: arg.storage,

			#[cfg(target_os = "linux")]
			storage_pool: Some(self.state.storage_pool.clone()),

			store_path: store_source,

			tangram_image_path: session.server.tangram_image_path.clone(),

			tangram_path: session.server.tangram_path.clone(),

			#[cfg(target_os = "linux")]
			tangram_socket,

			tangram_socket_path,
		};
		tracing::debug!(sandbox_index = index, "creating the physical sandbox");
		#[cfg(target_os = "linux")]
		let (sandbox, listener) = match detached {
			Some(detached) => {
				let mut detached = detached;
				let saved = detached.vfs.take();
				let (sandbox, listener, files) =
					tangram_sandbox::Sandbox::reattach(arg, detached).await?;
				if let Some(state) = saved {
					let path = temp.path().join("store");
					let mut options = session
						.server
						.config
						.vfs
						.clone()
						.ok_or_else(|| tg::error!("missing the VFS configuration"))?;
					options.sqpoll = false;
					let mount = tangram_server_core::vfs::MountArg {
						kind: tangram_server_core::vfs::Kind::Fuse,
						options,
						origin: Origin::Sandbox(index),
						path: &path,
						principal: None,
						recvfd: None,
					};
					let saved = tangram_server_vfs_core::Detached { files, state };
					vfs = Some(
						session
							.server
							.components
							.vfs
							.reattach(&session.server, mount, saved)
							.await?,
					);
				}
				let listener = tangram_server_core::http::Listener::Unix {
					listener,
					guard: None,
				};
				(Ok(sandbox), listener)
			},
			None => (
				tangram_sandbox::Sandbox::start(arg).await,
				listener.unwrap(),
			),
		};
		#[cfg(not(target_os = "linux"))]
		let (sandbox, listener) = (
			tangram_sandbox::Sandbox::start(arg).await,
			listener.unwrap(),
		);
		let sandbox =
			sandbox.map_err(|error| tg::error!(!error, %index, "failed to create the sandbox"))?;

		// Wait for the per-sandbox VFS, which finishes starting once the sandbox mounts the filesystem and sends the FUSE descriptor.
		#[cfg(target_os = "linux")]
		let vfs = match vfs_task {
			None => vfs,
			Some(vfs_task) => {
				let vfs = vfs_task
					.wait()
					.await
					.map_err(|error| tg::error!(!error, "the VFS startup task panicked"))?
					.map_err(|error| tg::error!(!error, %index, "failed to start the store VFS"))?;
				Some(vfs)
			},
		};

		// Spawn the serve task.
		let (serve_ready, ready) = if reattaching {
			let (sender, receiver) = tokio::sync::oneshot::channel();
			(Some(sender), Some(receiver))
		} else {
			(None, None)
		};
		let serve_interrupt = Stopper::new();
		let serve_task = Task::spawn({
			let interrupt = serve_interrupt.clone();
			let server = session.server.clone();
			let listener_config = tangram_server_core::config::HttpListener {
				tls: None,
				url: guest_url.clone(),
			};
			move |stopper| {
				async move {
					// Wait until the runner has registered the process tokens before accepting guest retries.
					if let Some(ready) = ready
						&& ready.await.is_err()
					{
						return;
					}

					// Serve until the task is stopped or interrupted, and then end the remaining connections and wait for them, so that no guest request is served after the task ends.
					let mut connections = JoinSet::new();
					let origin = Origin::Sandbox(index);
					tokio::select! {
						() = server.serve_with_connections(listener, listener_config, origin, stopper, &mut connections) => (),
						() = interrupt.wait() => (),
					}
					connections.shutdown().await;
				}
				.in_current_span()
			}
		});

		// Record a new directory's sandbox and keep the directory once the sandbox is created, so that a crash or termination leaves its files where its next boot finds them.
		if let Some(sandbox) = assigned {
			self.state.sandbox_directories.insert(sandbox, id);
			temp.set_preserve(true);
		}

		let output = CreateSandboxOutput {
			directory: id,
			guest_url,
			sandbox,
			serve_interrupt,
			serve_ready,
			serve_task,
			temp,
			vfs,
		};

		Ok(output)
	}

	async fn sandbox_task_inner(
		&self,
		session: &Session,
		arg: SandboxTaskInnerArg,
	) -> tg::Result<Option<RunSandboxTaskOutput>> {
		let SandboxTaskInnerArg {
			boot,
			connected,
			control,
			create_output,
			event_sender,
			id,
			kept,
			location,
			process_stopper,
			process_task_output,
			process_tasks,
			processes,
			state,
			stopper,
		} = arg;
		let CreateSandboxOutput {
			directory,
			guest_url,
			sandbox,
			serve_interrupt,
			serve_ready,
			serve_task,
			temp,
			mut vfs,
		} = create_output;

		let arg = RunSandboxTaskArg {
			boot,
			connected,
			control,
			directory,
			event_sender,
			guest_url,
			id: id.clone(),
			location,
			process_stopper,
			process_task_output,
			process_tasks,
			processes,
			sandbox,
			serve_interrupt,
			serve_ready,
			serve_task,
			state,
			stopper,
		};
		let mut temp = Some(temp);
		let result = self
			.run_sandbox_task(session, arg, &mut temp, &mut vfs)
			.boxed()
			.await;

		// Stop the VFS after an early sandbox task failure.
		if let Some(vfs) = vfs {
			vfs.stop();
			vfs.wait().await;
		}

		// Keep the directory of a restarted sandbox or of a sandbox whose stop failed, so that it can start again, and remove the directory after any other early failure, which ends the boot without a stop or destroy.
		let keep = self.state.sandboxes.get_by_id(&id).is_some_and(|sandbox| {
			sandbox.boot.number > 0 || sandbox.status == tg::sandbox::Status::Stopping
		});
		if let Some(temp) = temp {
			if keep {
				let project_id = temp.persist();
				#[cfg(target_os = "linux")]
				if let Some(project_id) = project_id {
					self.state
						.stopped_project_ids
						.insert(id.clone(), project_id);
				}
				#[cfg(not(target_os = "linux"))]
				let _ = project_id;
				kept.store(true, Ordering::Release);
			} else {
				self.remove_sandbox_directory(&session.server, id.clone(), directory, temp)
					.await;
			}
		}

		result
	}

	#[tracing::instrument(name = "sandbox.run", level = "debug", skip_all, fields(sandbox = %arg.id), err(level = "debug"))]
	async fn run_sandbox_task(
		&self,
		session: &Session,
		arg: RunSandboxTaskArg,
		temp: &mut Option<Temp>,
		vfs: &mut Option<Box<dyn tangram_server_vfs_core::Server>>,
	) -> tg::Result<Option<RunSandboxTaskOutput>> {
		let RunSandboxTaskArg {
			boot,
			connected,
			mut control,
			directory,
			event_sender,
			guest_url,
			id,
			location,
			process_stopper,
			process_task_output,
			mut process_tasks,
			processes,
			sandbox,
			#[cfg_attr(not(target_os = "linux"), expect(unused_variables))]
			serve_interrupt,
			mut serve_ready,
			serve_task,
			state,
			stopper,
		} = arg;
		let scheduled = boot.scheduled;
		let process_stopper = std::mem::DropGuard::new(process_stopper, |stopper| stopper.stop());

		// Report a sandbox that this runner started on the shortcut path to the runner's scheduler in a task, so that the scheduler knows the sandbox and sends the spawns into it, and nothing on the shortcut's path waits for the report.
		let reported = Arc::new(AtomicBool::new(scheduled));
		let _report_task = boot.proof.clone().filter(|_| !scheduled).map(|proof| {
			let number = state.data.boot;
			let component = self.clone();
			let id = id.clone();
			let reported = reported.clone();
			Task::spawn(move |_| async move {
				match component
					.report_shortcut_sandbox_with_runner_control(&id, number, proof)
					.await
				{
					Ok(()) => reported.store(true, Ordering::Release),
					Err(error) => {
						tracing::error!(error = %error.trace(), sandbox = %id, "failed to report the sandbox to the scheduler");
					},
				}
			})
		});

		// Create the process events.
		let mut process_events = StreamMap::new();

		// Create the idle timer, which stops or destroys the sandbox once it has no processes for its time to stop or ttl.
		let mut timer_future: Option<BoxFuture<'static, Teardown>> = None;
		let initial_process = !process_task_output.is_empty();
		let time_to_live = state.data.time_to_live;
		let time_to_stop = state.data.time_to_stop;

		// Observe process initialization without blocking either control transport.
		let mut pending = FuturesUnordered::new();
		for output in process_task_output {
			pending.push(wait_for_process_control_connection(output, None));
		}
		let mut ready = false;
		let mut ready_reported = false;
		let mut ready_connection = connected.clone();

		// Wait for the sandbox process to exit.
		let mut sandbox_wait = {
			let sandbox = sandbox.clone();
			async move { sandbox.wait().await }.boxed()
		};
		let mut failure = None;
		let mut teardown = Teardown::Destroy;
		#[cfg(target_os = "linux")]
		let mut detached = false;
		let mut stopping = false;

		// Track whether the runner shut down the sandbox server to end every process in the sandbox, after which the sandbox process's exit is deliberate.
		let mut terminated = false;

		// Track the sandbox's last use, which is its start and then each time it is left without processes, so that a stop records when its ttl expires.
		let mut last_used_at = session.server.clock.unix_timestamp();

		// Serve the started sandbox until it should be stopped or destroyed, destroying it with the error if the loop fails.
		let result = async {
			loop {
				if ready && pending.is_empty() && let Some(sender) = serve_ready.take() {
					sender.send(()).ok();
				}

				// Hit a checkpoint the first time that the sandbox is ready.
				if ready && !ready_reported {
					ready_reported = true;
					tangram_server_core::checkpoint!(session.server, "runner.sandbox.ready", sandbox = %id).await;
				}

				let mut started = future::pending::<()>().boxed();
				if stopping {
					#[cfg(target_os = "linux")]
					if ready && pending.is_empty() && sandbox.can_detach() && vfs.as_ref().is_none_or(|mount| mount.can_detach()) && boot.abandoned().is_none() {
						let starting = process_events.keys().find_map(|id| {
							let process = processes.get(id)?;
							process.process.is_none().then(|| process.changed.subscribe())
						});
						if let Some(mut receiver) = starting {
							started = async move {
								receiver.changed().await.ok();
							}.boxed();
						} else {
							match self.detach_sandbox(session, &boot, &sandbox, vfs, &mut process_tasks).await {
								Ok(true) => {
									detached = true;
									break;
								},
								Ok(false) => {},
								Err(error) => {
									process_tasks.shutdown().await;
									return Err(tg::error!(!error, %id, "failed to detach the sandbox"));
								},
							}
						}
					}
					if pending.is_empty() && process_events.is_empty() {
						break;
					}
				}

				let current_timer_future = timer_future.as_mut().map_or_else(
					|| future::pending().left_future(),
					|timer_future| timer_future.as_mut().right_future(),
				);

				tokio::select! {
					result = &mut ready_connection, if !initial_process && !ready => {
						result?;
						if pending.is_empty() && process_events.is_empty() {
							timer_future = idle_timer(&session.server, time_to_live, time_to_stop);
						}
						let event = ReadyEvent { connected_event: None, sandbox: id.clone() };
						event_sender.send(Ok(Event::Ready(event))).ok();
						tracing::info!(sandbox = %id, "the sandbox is ready");
						ready = true;
					},
					output = pending.next(), if !pending.is_empty() => {
						let (result, events, process, responder) = output.unwrap();
						let connected_event = match result {
							Ok(event) => event,
							Err(error) => {
								self.respond_to_spawn(session, responder, process, &boot, Err(error.clone()), &mut control.requests);
								tracing::error!(error = %error.trace(), sandbox = %id, "failed to start a sandbox process");
								if !ready {
									event_sender.send(Err(error)).ok();
								}
								break;
							},
						};
						process_events.insert(connected_event.process.clone(), UnboundedReceiverStream::new(events));
						if let Some(responder) = responder {
							self.respond_to_spawn(session, Some(responder), process, &boot, Ok(connected_event), &mut control.requests);
						} else {
							let event = ReadyEvent { connected_event: Some(connected_event), sandbox: id.clone() };
							event_sender.send(Ok(Event::Ready(event))).ok();
							tracing::info!(sandbox = %id, "the sandbox is ready");
							ready = true;
						}
					},
					message = control.recv() => {
						// Get the message.
						let message = message
							.map_err(|error| tg::error!(!error, %id, "failed to receive a sandbox control message"))?;
						let Some(message) = message else {
							break;
						};

						// Serve the message, and start a process that the boot accepted, or end the boot.
						let phase = Phase::Started { reported: reported.load(Ordering::Acquire) };
						match self.serve_control(session, &boot, phase, message, &mut control.requests)? {
							Handled::Done => {},
							Handled::End(end) => {
								teardown = end;
								break;
							},
							Handled::Spawn(Spawn { process, public, responder }) => {
								timer_future.take();
								let arg = SpawnProcessTaskArg {
									from_control: true,
									boot: boot.clone(),
									guest_url: &guest_url,
									linger_stopper: stopper.clone(),
									location: location.clone(),
									process,
									process_stopper: &process_stopper,
									process_tasks: &mut process_tasks,
									processes: processes.clone(),
									public,
									resume: None,
									sandbox: &sandbox,
									sandbox_create: None,
									sandbox_ready_receiver: None,
								};
								let task = self.spawn_process_task(session, arg);
								pending.push(wait_for_process_control_connection(task, Some(responder)));
							},
						}
					},

					// If the runner abandons the boot because its scheduler ended it, then stop the sandbox, or destroy it if the scheduler's end destroyed it, writing nothing more for the boot.
					kind = boot.wait_abandoned() => {
						let status = match kind {
							Teardown::Destroy => tg::sandbox::Status::Destroying,
							Teardown::Stop => tg::sandbox::Status::Stopping,
						};
						Self::cancel_sandbox_processes(session, &id, None)?;
						Self::set_sandbox_status(session, &id, status);
						teardown = kind;
						break;
					},

					// Cancel the boot's processes unless the runner is handing them to its replacement.
					() = stopper.wait(), if !stopping => {
						teardown = Teardown::with_time_to_live(time_to_live);
						let restart = *session.server.shutdown.borrow() == Some(Shutdown::Restart);
						#[cfg(target_os = "linux")]
						let detachable = sandbox.can_detach() && vfs.as_ref().is_none_or(|mount| mount.can_detach());
						#[cfg(not(target_os = "linux"))]
						let detachable = false;
						if !restart || !detachable {
							Self::cancel_sandbox_processes(session, &id, None)?;
							break;
						}
						stopping = true;
					},
					() = &mut started => {},

					// Handle an underlying process event.
					event = process_events.next(), if !process_events.is_empty() => {
						let Some((process, event)) = event else {
							break;
						};
						match event? {
							ProcessEvent::Buffered | ProcessEvent::Released => {
								process_events.remove(&process);
								if process_events.is_empty() && pending.is_empty() {
									last_used_at = session.server.clock.unix_timestamp();
									if stopping {
										break;
									}
									if ready {
										timer_future = idle_timer(&session.server, time_to_live, time_to_stop);
									}
								}
							},
							ProcessEvent::Connected(_) => {
								return Err(tg::error!(%process, "received a duplicate process connected event"));
							},
							ProcessEvent::Exited(event) => {
								// End every process in the sandbox when the last process of a sandbox with a ttl of zero exits, which is when the idle timer would destroy it, so that nothing else can write the process's output. Close the boot first, so that it accepts no process from then on.
								let last = time_to_live == Some(std::time::Duration::ZERO)
									&& ready
									&& !stopping
									&& process_events.len() == 1
									&& pending.is_empty();
								let ended = if last && !terminated && sandbox.can_terminate() {
									boot.close();
									terminated = true;
									match sandbox.terminate().await {
										Ok(ended) => ended,
										Err(error) => {
											tracing::error!(error = %error.trace(), sandbox = %id, "failed to terminate the sandbox");
											false
										},
									}
								} else {
									false
								};
								event.sender.send(ended).ok();
							},
						}
					},

					// Reap a process task after its retained state expires.
					output = process_tasks.join_next(), if !process_tasks.is_empty() => {
						let result = output
							.unwrap()
							.map_err(|error| tg::error!(!error, "a process task panicked"))?
							.map_err(|error| tg::error!(!error, "a process task failed"));
						if let Err(error) = result {
							tracing::error!(error = %error.trace(), sandbox = %id, "a sandbox process failed");
							if !ready {
								event_sender.send(Err(error)).ok();
							}
							break;
						}
					},

					// If the sandbox process exits, then break and destroy the sandbox with the error that describes its exit, unless the runner terminated the sandbox.
					result = &mut sandbox_wait, if !terminated => {
						if let Err(error) = result {
							tracing::error!(error = %error.trace(), sandbox = %id, "the sandbox process exited");
							failure = Some(error);
						}
						break;
					},

					// If the idle timer fires, then break and stop or destroy the sandbox.
					timer_teardown = current_timer_future => {
						teardown = timer_teardown;
						break;
					},
				}
			}

			Ok::<_, tg::Error>(())
		}
		.boxed()
		.await;
		if let Err(error) = result {
			tracing::error!(error = %error.trace(), sandbox = %id, "the sandbox failed");
			failure.get_or_insert(error);
		}
		if let Some(error) = &failure {
			boot.fail(Self::sandbox_error_data(session, error));
			teardown = Teardown::Destroy;
		}

		#[cfg(target_os = "linux")]
		if detached {
			// Interrupt the guest requests while the sandbox's state still exists, so that the guest sends them again to the next runner.
			drop(serve_ready);
			serve_interrupt.stop();
			serve_task.wait().await.ok();
			if let Some(temp) = temp.take() {
				let _ = temp.persist();
			}
			return Ok(None);
		}

		// Release the guest listener if shutdown interrupted reattachment before the tokens were registered.
		drop(serve_ready);

		// Record a destroy that arrives during a stop, with its error. Get how the boot ends locally now, which is how the runner abandoned the boot, because the scheduler's end decides whether the sandbox stays stopped, and otherwise a destroy if one arrived during the stop.
		let destroy_request = std::sync::Mutex::new(None::<DestroyRequest>);
		let current = |teardown: Teardown| match boot.abandoned() {
			Some(kind) => kind,
			None if destroy_request.lock().unwrap().is_some() => Teardown::Destroy,
			None => teardown,
		};

		let destroy = async {
			let mut teardown = teardown;
			match teardown {
				Teardown::Destroy => tracing::info!(sandbox = %id, "destroying the sandbox"),
				Teardown::Stop => {
					tracing::info!(sandbox = %id, "stopping the sandbox");
					let mut state = session
						.server
						.components
						.runner
						.state()
						.sandboxes
						.get_mut_by_id(&id)
						.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;

					// Record when the stopped sandbox expires, counting a stop with running processes as a use.
					if !process_events.is_empty() || !pending.is_empty() {
						last_used_at = session.server.clock.unix_timestamp();
					}
					state.stopped_at = Some(session.server.clock.unix_timestamp());
					state.expires_at = time_to_live.map(|time_to_live| {
						last_used_at
							.saturating_add(time_to_live.as_secs().try_into().unwrap_or(i64::MAX))
					});
					state.status = tg::sandbox::Status::Stopping;
					state.changed.send_replace(());
				},
			}

			// Stop the underlying processes and await their initialization.
			process_stopper.stop();
			let mut responses = tangram_server_core::control::handlers::Handlers::default();
			while let Some((result, events, process, responder)) = pending.next().await {
				let result =
					result.map_err(|source| tg::error!(!source, %id, "the sandbox was destroyed"));
				if let Ok(event) = &result {
					process_events
						.insert(event.process.clone(), UnboundedReceiverStream::new(events));
				}
				self.respond_to_spawn(session, responder, process, &boot, result, &mut responses);
			}
			responses.drain().await?;

			let allocation = {
				let mut state = session
					.server
					.components
					.runner
					.state()
					.sandboxes
					.get_mut_by_id(&id)
					.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
				state
					.allocation
					.take()
					.ok_or_else(|| tg::error!(%id, "failed to find the sandbox allocation"))?
			};

			// Stop the VFS while the sandbox still owns its mount namespace.
			if let Some(vfs) = vfs.take() {
				vfs.stop();
				vfs.wait().await;
			}

			// Shut down the sandbox server so descendants in other process groups cannot hold its output streams open.
			sandbox.shutdown().await.map_err(
				|error| tg::error!(!error, %id, "failed to shut down the sandbox process"),
			)?;
			tangram_server_core::checkpoint!(session.server, "runner.sandbox.shutdown", sandbox = %id)
				.await;

			// Await the process output while retaining the sandbox's resources for termination error reporting.
			while let Some((process, event)) = process_events.next().await {
				match event? {
					ProcessEvent::Buffered | ProcessEvent::Released => {
						process_events.remove(&process);
					},
					ProcessEvent::Connected(_) => {
						return Err(
							tg::error!(%process, "received a duplicate process connected event"),
						);
					},
					ProcessEvent::Exited(event) => {
						event.sender.send(false).ok();
					},
				}
			}

			// Destroy the sandbox instead of stopping it if a destroy arrived during the stop or the scheduler's end destroyed it, and stop a sandbox that did not fail instead of destroying it if the runner abandoned the boot and the scheduler's end left it stopped.
			match (teardown, current(teardown)) {
				(Teardown::Stop, Teardown::Destroy) => {
					tracing::info!(sandbox = %id, "destroying the stopping sandbox");
					teardown = Teardown::Destroy;
					let mut state = session
						.server
						.components
						.runner
						.state()
						.sandboxes
						.get_mut_by_id(&id)
						.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
					state.expires_at = None;
					state.status = tg::sandbox::Status::Destroying;
					state.stopped_at = None;
					state.changed.send_replace(());
				},
				(Teardown::Destroy, Teardown::Stop) if failure.is_none() => {
					tracing::info!(sandbox = %id, "stopping the sandbox that the scheduler's end left stopped");
					teardown = Teardown::Stop;
				},
				(Teardown::Destroy | Teardown::Stop, _) => {},
			}

			// Stop or destroy the sandbox while retaining its process and control state.
			let output = match teardown {
				Teardown::Destroy => sandbox.destroy().await.map_err(
					|error| tg::error!(!error, %id, "failed to destroy the sandbox process"),
				)?,
				Teardown::Stop => sandbox.stop().await.map_err(
					|error| tg::error!(!error, %id, "failed to stop the sandbox process"),
				)?,
			};

			let usage = output.usage;

			// Release the sandbox's capacity after its cgroup is stopped and accounted, keeping a stopped sandbox's storage reserved for its directory.
			tangram_server_core::checkpoint!(
				session.server,
				"runner.sandbox.capacity.release",
				sandbox = %id,
			)
			.await;
			let released = allocation.lock().await.take();
			let stopped_storage = match (teardown, released) {
				(Teardown::Stop, Some(released)) => {
					let storage = released.into_storage(&self.state.capacity);
					if storage.is_none() {
						tracing::warn!(sandbox = %id, "failed to reserve the stopped sandbox's storage");
					}
					storage
				},
				(Teardown::Destroy | Teardown::Stop, _) => None,
			};
			let mut state = session
				.server
				.components
				.runner
				.state()
				.sandboxes
				.get_mut_by_id(&id)
				.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
			state.usage = usage;
			drop(state);

			// Stop and await the serve task.
			serve_task.stop();
			serve_task
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "the serve task panicked"))?;

			// Remove the directory of a destroyed sandbox in the background, releasing the filesystem project ID that its directory kept across boots, or keep the directory of a stopped sandbox, so that it can start again on its data.
			if let Some(temp) = temp.take() {
				match teardown {
					Teardown::Destroy => {
						#[cfg(target_os = "linux")]
						let temp = {
							let mut temp = temp;
							if let Some((_, project_id)) =
								self.state.stopped_project_ids.remove(&id)
							{
								temp.set_filesystem_project_id(project_id);
							}
							temp
						};
						tokio::spawn({
							let component = self.clone();
							let id = id.clone();
							let server = session.server.clone();
							async move {
								component
									.remove_sandbox_directory(&server, id, directory, temp)
									.await;
							}
						});
					},
					Teardown::Stop => {
						let project_id = temp.persist();
						#[cfg(target_os = "linux")]
						if let Some(project_id) = project_id {
							self.state
								.stopped_project_ids
								.insert(id.clone(), project_id);
						}
						#[cfg(not(target_os = "linux"))]
						let _ = project_id;

						// Keep the storage reserved for the kept directory, unless a newer boot of the sandbox already acquired it.
						let newer = self
							.state
							.boots
							.latest(&id)
							.is_some_and(|latest| latest.number > boot.number);
						if let Some(storage) = stopped_storage
							&& !newer
						{
							self.state.stopped_storage.insert(id.clone(), storage);
						}
					},
				}
			}

			// Destroy the stopped sandbox if a destroy arrived after the sandbox was stopped, before the stop is recorded.
			if matches!(teardown, Teardown::Stop) && current(teardown) == Teardown::Destroy {
				tracing::info!(sandbox = %id, "destroying the stopped sandbox");
				teardown = Teardown::Destroy;
				self.remove_stopped_sandbox_directory(session, &id).await?;
			}

			let (data, processes) = {
				let mut state = session
					.server
					.components
					.runner
					.state()
					.sandboxes
					.get_mut_by_id(&id)
					.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
				state.status = match teardown {
					Teardown::Destroy => tg::sandbox::Status::Destroyed,
					Teardown::Stop => tg::sandbox::Status::Stopped,
				};
				let destroy_error = destroy_request
					.lock()
					.unwrap()
					.as_ref()
					.and_then(|request| request.error.clone())
					.map(tg::Either::Left);
				state.error = failure
					.as_ref()
					.map(|error| Self::sandbox_error_data(session, error))
					.or(destroy_error);
				state.changed.send_replace(());
				state.sandbox.take();
				(
					state.data(),
					state.process_ids.keys().cloned().collect::<Vec<_>>(),
				)
			};
			drop(sandbox);

			Ok::<_, tg::Error>(Ending {
				data,
				processes,
				teardown,
			})
		};
		let destroy = destroy
			.instrument(tracing::debug_span!("sandbox.destroy", sandbox = %id))
			.boxed();

		// Tear the boot down while serving its control stream.
		let phase = match teardown {
			Teardown::Destroy => Phase::Ended,
			Teardown::Stop => Phase::Stopping {
				destroy: &destroy_request,
			},
		};
		let ending = self
			.serve_control_while(session, &boot, phase, &mut control, destroy)
			.await?;
		let output = RunSandboxTaskOutput {
			control,
			ending,
			process_tasks,
		};

		Ok(Some(output))
	}

	#[tracing::instrument(name = "sandbox.linger", level = "debug", skip_all, fields(sandbox = %arg.boot.sandbox), err(level = "debug"))]
	async fn linger_sandbox_task(
		&self,
		session: &Session,
		arg: LingerSandboxTaskArg,
	) -> tg::Result<()> {
		let LingerSandboxTaskArg {
			boot,
			control,
			mut process_tasks,
			stopper,
		} = arg;

		// Await the process tasks while they linger their state and control streams.
		let tasks = async {
			while let Some(result) = process_tasks.join_next().await {
				result
					.map_err(|error| tg::error!(!error, "a process task panicked"))?
					.map_err(|error| tg::error!(!error, "a process task failed"))?;
			}
			Ok::<_, tg::Error>(())
		};
		let Some(mut control) = control else {
			return tasks.await;
		};

		// Linger the sandbox state and control stream after the process tasks, while serving the control stream.
		let linger = async {
			tasks.await?;
			let linger_time_to_live = session.server.config.runner.sandbox_state_time_to_live;
			tokio::select! {
				() = session.server.clock.sleep(linger_time_to_live) => {},
				() = stopper.wait() => {},
			}
			Ok::<_, tg::Error>(())
		};
		self.serve_control_while(session, &boot, Phase::Ended, &mut control, linger)
			.await?;

		control.requests.drain().await?;

		// Only destroyed sandboxes retain their control stream through linger.
		session.schedule_permission_eviction(tg::Principal::Sandbox(boot.sandbox.clone()));
		let message = tg::sandbox::control::ClientMessage::Notification(
			tg::sandbox::control::ClientNotification::End,
		);
		control.sender().send(message).await.ok();

		Ok(())
	}

	/// Run a future while serving the requests of a boot's control stream in a phase of the boot that is not its run, until the future completes. A failure to serve a request is logged, and the future still completes.
	async fn serve_control_while<T>(
		&self,
		session: &Session,
		boot: &Arc<Boot>,
		phase: Phase<'_>,
		control: &mut control::Control,
		future: impl Future<Output = T>,
	) -> T {
		let mut future = pin!(future);
		let mut serving = true;
		loop {
			tokio::select! {
				output = &mut future => return output,
				message = control.recv(), if serving => {
					let message = match message {
						Ok(Some(message)) => message,
						Ok(None) => continue,
						Err(error) => {
							tracing::error!(error = %error.trace(), sandbox = %boot.sandbox, "failed to receive a sandbox control message");
							serving = false;
							continue;
						},
					};
					if let Err(error) = self.serve_control(session, boot, phase, message, &mut control.requests) {
						tracing::error!(error = %error.trace(), sandbox = %boot.sandbox, "failed to serve a sandbox control request");
					}
				},
			}
		}
	}

	/// Serve a request of a boot's control stream, which is the only handler of the stream in every phase of the boot. Abandon the boot first if the request says that the index records the boot as ended, and respond to every request for a boot that the runner abandoned, local or remote, that the runner does not hold the boot, so that the boot neither answers nor acts for the sandbox's next boot.
	fn serve_control(
		&self,
		session: &Session,
		boot: &Arc<Boot>,
		phase: Phase<'_>,
		message: Message,
		requests: &mut tangram_server_core::control::handlers::Handlers,
	) -> tg::Result<Handled> {
		let id = &boot.sandbox;

		// Abandon a boot that the index records as ended, and respond that the runner does not hold a boot that it abandoned.
		if let Some(kind) = ended_teardown(&message.arg) {
			self.abandon_boot(session, boot, kind);
		}
		if boot.abandoned().is_some() {
			requests.spawn(Self::send_sandbox_not_holder_response(message.sender));
			return Ok(Handled::Done);
		}

		// Answer the request.
		let mut handled = Handled::Done;
		let result = match message.arg {
			tg::sandbox::control::ServerRequestArg::Destroy(request) => {
				let status = Self::sandbox_status(session, id);
				match phase {
					// End the boot of a started sandbox with a destroy.
					Phase::Started { .. } => {
						Self::cancel_sandbox_processes(session, id, request.error)?;
						Self::set_sandbox_status(session, id, tg::sandbox::Status::Destroying);
						handled = Handled::End(Teardown::Destroy);
						Ok(tg::sandbox::control::ClientResponseOutput::Destroy(
							tg::sandbox::control::DestroyClientResponseOutput { destroyed: true },
						))
					},

					// Accept a destroy that arrives while the sandbox is stopping, which the teardown carries out before it records the stop.
					Phase::Stopping { destroy }
						if status.is_some_and(|status| !status.is_stopped_or_destroyed()) =>
					{
						Self::cancel_sandbox_processes(session, id, request.error.clone())?;
						let entry = DestroyRequest {
							error: request.error,
						};
						destroy.lock().unwrap().replace(entry);
						Self::set_sandbox_status(session, id, tg::sandbox::Status::Destroying);
						Ok(tg::sandbox::control::ClientResponseOutput::Destroy(
							tg::sandbox::control::DestroyClientResponseOutput { destroyed: true },
						))
					},

					// Respond that the runner does not hold a boot that it stopped, so that the destroy reaches the index, which holds the stopped sandbox.
					Phase::Ended | Phase::Stopping { .. } => {
						if status.is_some_and(|status| status.is_stopped()) {
							requests.spawn(Self::send_sandbox_not_holder_response(message.sender));
							return Ok(Handled::Done);
						}
						Ok(tg::sandbox::control::ClientResponseOutput::Destroy(
							tg::sandbox::control::DestroyClientResponseOutput { destroyed: false },
						))
					},
				}
			},
			tg::sandbox::control::ServerRequestArg::Get(_) => session
				.server
				.components
				.runner
				.state()
				.try_get_sandbox(id)
				.map(|data| {
					tg::sandbox::control::ClientResponseOutput::Get(
						tg::sandbox::control::GetClientResponseOutput { data: data.into() },
					)
				})
				.ok_or_else(|| tg::error!(%id, "failed to find the sandbox")),
			tg::sandbox::control::ServerRequestArg::GetProcesses(arg) => session
				.server
				.components
				.runner
				.state()
				.sandboxes
				.get_by_id(id)
				.map(|sandbox| {
					tg::sandbox::control::ClientResponseOutput::GetProcesses(
						sandbox.processes(arg.position, arg.length).into(),
					)
				})
				.ok_or_else(|| tg::error!(%id, "failed to find the sandbox")),
			tg::sandbox::control::ServerRequestArg::SpawnProcess(request) => {
				return Ok(Self::serve_spawn(
					session,
					boot,
					phase,
					message.sender,
					std::sync::Arc::unwrap_or_clone(request),
					requests,
				));
			},
			tg::sandbox::control::ServerRequestArg::Start(_) => session
				.server
				.components
				.runner
				.state()
				.try_get_sandbox(id)
				.map(|data| {
					tg::sandbox::control::ClientResponseOutput::Start(
						tg::sandbox::control::StartClientResponseOutput { data },
					)
				})
				.ok_or_else(|| tg::error!(%id, "failed to find the sandbox")),
			tg::sandbox::control::ServerRequestArg::Stop(_) => match phase {
				// End the boot of a started sandbox with a stop.
				Phase::Started { .. } => {
					Self::cancel_sandbox_processes(session, id, None)?;
					Self::set_sandbox_status(session, id, tg::sandbox::Status::Stopping);
					handled = Handled::End(Teardown::Stop);
					Ok(tg::sandbox::control::ClientResponseOutput::Stop(
						tg::sandbox::control::StopClientResponseOutput { stopped: true },
					))
				},

				// Respond that a boot whose sandbox is no longer started did not stop now.
				Phase::Ended | Phase::Stopping { .. } => {
					if Self::sandbox_status(session, id)
						.is_some_and(|status| !status.is_destroyed())
					{
						Ok(tg::sandbox::control::ClientResponseOutput::Stop(
							tg::sandbox::control::StopClientResponseOutput { stopped: false },
						))
					} else {
						Err(tg::error!(%id, "the sandbox was destroyed"))
					}
				},
			},
		};
		// Commit the boot transition in receive order. Only the response
		// can yield, and must not stop the next control request.
		requests.spawn(async move {
			message
				.sender
				.send(result)
				.await
				.map_err(|error| tg::error!(!error, "failed to send the sandbox control response"))
		});
		Ok(handled)
	}

	/// Abandon a boot because its scheduler ended it, which is the only way that the runner abandons a boot, so that the runner writes nothing more for it. Then record the end at once in this server's local copies of a sandbox whose home is remote, in a sandbox task, because no write brings the scheduler's end of the boot to them, and let tests order events after the abandonment. Return whether the boot was abandoned now.
	pub(crate) fn abandon_boot(&self, session: &Session, boot: &Arc<Boot>, kind: Teardown) -> bool {
		if !boot.abandon(kind) {
			return false;
		}
		tracing::warn!(sandbox = %boot.sandbox, boot = boot.number, "abandoning a boot that its scheduler ended");
		let component = self.clone();
		let session = session.clone();
		let boot = boot.clone();
		let task_id = tangram_server_core::control::id();
		let mut task = self.sandbox_tasks.spawn(task_id, move |_| {
			async move {
				let result = component
					.record_abandoned_boot_local(&session, &boot, kind)
					.await;
				if let Err(error) = result {
					tracing::error!(error = %error.trace(), sandbox = %boot.sandbox, "failed to record the end of the abandoned boot locally");
				}
				tangram_server_core::checkpoint!(session.server, "runner.boot.abandoned", sandbox = %boot.sandbox)
					.await;
			}
			.in_current_span()
		});
		task.detach();

		true
	}

	/// Record the end of a boot that the runner abandoned in this server's local copies of a sandbox whose home is remote: finish as failed each process of the boot whose finish no server answered, and record the sandbox as stopped or destroyed at the boot in its local copy.
	async fn record_abandoned_boot_local(
		&self,
		session: &Session,
		boot: &Boot,
		kind: Teardown,
	) -> tg::Result<()> {
		if !boot.location.is_remote() {
			return Ok(());
		}
		let id = &boot.sandbox;
		let error = tg::error::Data {
			code: Some(tg::error::Code::Cancellation),
			message: Some("the sandbox's scheduler ended the boot".to_owned()),
			..Default::default()
		};

		// Finish the processes whose finish no server answered.
		for process in boot.unanswered() {
			let Some(process_id) = &process.id else {
				continue;
			};
			let data = process.to_data(process_id).without_location();
			let result = session
				.server
				.components
				.process
				.finish_queued_process(
					&session.server,
					process_id,
					data,
					tg::Either::Left(error.clone()),
					0,
				)
				.await;
			if let Err(error) = result {
				tracing::warn!(error = %error.trace(), process = %process_id, "failed to finish the process locally");
			}
		}

		// Record the boot's end in the sandbox's local copy.
		let indexed = session
			.server
			.index
			.try_get_sandboxes(std::slice::from_ref(id))
			.await?
			.pop()
			.flatten();
		let Some(indexed) = indexed else {
			return Ok(());
		};
		let Some(mut data) = indexed.data.filter(|data| data.data.boot == boot.number) else {
			return Ok(());
		};
		let now = session.server.clock.unix_timestamp();
		data.data.error = Some(tg::Either::Left(error));
		match kind {
			Teardown::Destroy => {
				data.data.status = tg::sandbox::Status::Destroyed;
			},
			Teardown::Stop => {
				data.data.status = tg::sandbox::Status::Stopped;
				data.data.stopped_at = Some(now);
			},
		}
		let processes = boot.ids();
		self.index_remote_sandbox(
			session,
			id,
			&boot.location,
			indexed.created_at,
			Some(&data),
			Some(&processes),
		)
		.await?;

		Ok(())
	}

	/// Serve a spawn into a boot, which is the one handler of a spawn on the runner. Respond to a server's spawn without a boot that the runner does not hold the sandbox's boot, because the sandbox's scheduler sends the spawn to the runner with the boot, or that the runner is not ready until the scheduler has acknowledged the report of a boot on the shortcut path. Say yes to a spawn into the boot while the sandbox is started at the boot and the boot accepts the process, which starts it, respond that the runner does not hold the boot to a spawn for a later boot, so that the sender finds the later boot, and say no, that the boot is over, to a spawn for an earlier boot of the sandbox and to a spawn into a boot that is not started, ending, or abandoned, so that the spawn's holder ends the process. Refuse a spawn whose process is not in the sandbox.
	fn serve_spawn(
		session: &Session,
		boot: &Arc<Boot>,
		phase: Phase<'_>,
		responder: Responder,
		request: tg::sandbox::control::SpawnProcessServerRequestArg,
		requests: &mut tangram_server_core::control::handlers::Handlers,
	) -> Handled {
		let id = &boot.sandbox;

		// Respond to a server's spawn without a boot, and to a spawn for a later boot.
		let remote = matches!(responder, Responder::Remote { .. });

		// Respond to an offer that the boot already accepted, rather than start its process again. This loop accepts spawns serially. A pending offer already has a handler that will respond on the same control stream, unless the offer has another request ID, which nothing else responds to.
		let offer = match &responder {
			Responder::Remote { id, .. } if request.boot == Some(boot.number) => Some(id.as_str()),
			_ => None,
		};
		if let Some(previous) =
			offer.and_then(|offer| boot.spawn_response(offer, request.process.id.as_ref()))
		{
			match previous {
				SpawnResponse::Answered(output) => {
					let server = session.server.clone();
					let id = id.clone();
					requests.spawn(async move {
						tangram_server_core::checkpoint!(server, "runner.process.answered", sandbox = %id).await;
						responder
							.send(
								output
									.map(tg::sandbox::control::ClientResponseOutput::SpawnProcess),
							)
							.await
					});
				},
				SpawnResponse::NotReady => {
					requests.spawn(responder.send_retry(tg::control::Retry::NotReady));
				},
				SpawnResponse::Pending => (),
			}
			return Handled::Done;
		}
		let mut answer = spawn_answer(phase, remote, request.boot, boot.number);
		if answer == SpawnAnswer::Accept
			&& let Some(shutdown) = *session.server.shutdown.borrow()
		{
			answer = match shutdown {
				Shutdown::Graceful => SpawnAnswer::Over,
				Shutdown::Restart => SpawnAnswer::Retry(tg::control::Retry::NotReady),
			};
		}
		if let SpawnAnswer::Retry(retry) = answer {
			requests.spawn(async move {
				responder.send_retry(retry).await.map_err(|error| {
					tg::error!(!error, "failed to send the sandbox control response")
				})
			});
			return Handled::Done;
		}

		// Say yes to a spawn into the boot of a started sandbox that accepts the process, which starts the process.
		if answer == SpawnAnswer::Accept {
			let process = match Self::prepare_process(request.process, id) {
				Ok(process) => process,
				Err(error) => {
					requests.spawn(async move {
						responder.send(Err(error)).await.map_err(|error| {
							tg::error!(!error, "failed to send the sandbox control response")
						})
					});
					return Handled::Done;
				},
			};
			if boot.accept_spawn(process.clone(), request.boot.is_none(), offer) {
				let spawn = Spawn {
					process,
					public: request.public,
					responder,
				};
				return Handled::Spawn(spawn);
			}
		}

		// Say no to every other spawn, because the boot that it is for is over.
		let error = if answer == SpawnAnswer::Earlier {
			tg::error!(
				code = tg::error::Code::Cancellation,
				%id,
				boot = %boot.number,
				"the spawn is for an earlier boot of the sandbox"
			)
		} else if Self::sandbox_status(session, id).is_none_or(|status| status.is_destroyed()) {
			tg::error!(
				code = tg::error::Code::Cancellation,
				%id,
				"the sandbox was destroyed"
			)
		} else {
			tg::error!(
				code = tg::error::Code::Cancellation,
				%id,
				"the sandbox is not started"
			)
		};
		let server = session.server.clone();
		let id = id.clone();
		requests.spawn(async move {
			tangram_server_core::checkpoint!(server, "runner.process.refused", sandbox = %id).await;
			responder
				.send(Err(error))
				.await
				.map_err(|error| tg::error!(!error, "failed to send the sandbox control response"))
		});
		Handled::Done
	}

	/// Answer a spawn that the runner accepted into a boot with yes, and finish its process as failed if it cannot run, because from the yes only the runner finishes the process. Every response to a spawn that the runner accepted goes through this function, and so does the failure of a boot's initial process, which has no spawn to answer. Refuse a spawn whose process has no ID and that cannot run, because no record of it exists.
	fn respond_to_spawn(
		&self,
		session: &Session,
		responder: Option<Responder>,
		process: tg::runner::control::Process,
		boot: &Arc<Boot>,
		result: tg::Result<ConnectedEvent>,
		requests: &mut tangram_server_core::control::handlers::Handlers,
	) {
		let output = match result {
			Ok(event) => Ok(tg::sandbox::control::SpawnProcessClientResponseOutput {
				lease: event.lease,
				process: event.process,
			}),
			Err(error) => match process.id.clone() {
				Some(id) => {
					let output = tg::sandbox::control::SpawnProcessClientResponseOutput {
						lease: process.lease,
						process: id,
					};
					self.finish_accepted_processes(
						session,
						boot,
						vec![process],
						error.to_data_or_id(),
					);
					Ok(output)
				},
				None => Err(error),
			},
		};
		if let Some(responder) = responder {
			if let Responder::Remote { id, .. } = &responder {
				boot.answer_spawn(id, output.clone());
			}
			let output = output.map(tg::sandbox::control::ClientResponseOutput::SpawnProcess);
			requests.spawn(async move {
				responder.send(output).await.map_err(|error| {
					tg::error!(!error, "failed to send the sandbox control response")
				})
			});
		}
	}

	/// Finish as failed with the error processes that the runner accepted and that cannot run, in a sandbox task, which the runner's drain waits for. If the boot's sandbox failed, then finish them with the sandbox's error instead. Begin each process's finish at once, so that the end of the boot waits for it, and record each finish as answered once a server accepts or refuses it. Finish a process that this server spawned on this server, and report the processes that the sandbox's scheduler offered to the scheduler in one report.
	pub(crate) fn finish_accepted_processes(
		&self,
		session: &Session,
		boot: &Arc<Boot>,
		processes: Vec<tg::runner::control::Process>,
		error: tg::Either<tg::error::Data, tg::error::Id>,
	) {
		let error = boot.failure().cloned().unwrap_or(error);
		let (local, offered): (Vec<_>, Vec<_>) = processes
			.into_iter()
			.filter_map(|process| {
				let finish = boot.begin_finish(process.id.as_ref()?);
				Some((process, finish))
			})
			.partition(|(process, _)| boot.local(process));
		let component = self.clone();
		let session = session.clone();
		let boot = boot.clone();
		let task_id = tangram_server_core::control::id();
		let mut task = self.sandbox_tasks.spawn(task_id, move |_| {
			async move {
				for (process, finish) in local {
					if Self::finish_local_process(&session, &boot, process, error.clone()).await {
						finish.answered();
					}
				}
				if offered.is_empty() {
					return;
				}
				let Some(sequence) = boot.next() else {
					return;
				};
				let (processes, finishes): (Vec<_>, Vec<_>) = offered.into_iter().unzip();
				let result = component
					.report_finished_processes_with_runner_control(
						&boot.sandbox,
						boot.number,
						&processes,
						error,
						sequence,
					)
					.await;
				if let Err(error) = result {
					tracing::error!(error = %error.trace(), sandbox = %boot.sandbox, "failed to report the finished processes");
				}
				for finish in finishes {
					finish.answered();
				}
			}
			.in_current_span()
		});
		task.detach();
	}

	/// Finish as failed with the error a process that this server spawned into a boot and recorded, on this server, numbering the finish with the boot's counter. The write reaches this server's index, whose error is a refusal that is final, so the write is not sent again. Return whether this server answered the finish, which it does not for a boot that the runner abandoned.
	async fn finish_local_process(
		session: &Session,
		boot: &Boot,
		process: tg::runner::control::Process,
		error: tg::Either<tg::error::Data, tg::error::Id>,
	) -> bool {
		let Some(id) = &process.id else {
			return true;
		};
		let data = process.to_data(id).without_location();
		let Some(sequence) = boot.next() else {
			return false;
		};
		let result = session
			.server
			.components
			.process
			.finish_queued_process(&session.server, id, data, error, sequence)
			.await;
		if let Err(error) = result {
			tracing::error!(error = %error.trace(), process = %id, "the server refused the finish of the process");
		}

		true
	}

	async fn request_sandbox_destroy(
		sender: &SandboxControlSender,
		id: &tg::sandbox::Id,
		data: tg::sandbox::get::Output,
		processes: Vec<tg::process::Id>,
		sequence: u64,
	) -> tg::Result<()> {
		let request_id = tangram_server_core::control::id();
		let request =
			tg::sandbox::control::ClientMessage::Request(tg::sandbox::control::ClientRequest {
				arg: tg::sandbox::control::ClientRequestArg::Destroy(
					tg::sandbox::control::DestroyClientRequestArg {
						data,
						processes,
						sequence,
					},
				),
				id: request_id,
			});
		let response = sender
			.request(request, tangram_server_core::control::Priority::High)
			.await
			.map_err(
				|error| tg::error!(!error, %id, "failed to send the destroy sandbox request"),
			)?;
		let response = response
			.await
			.map_err(|_| tg::error!("the sandbox control response stream ended"))?;
		let tg::sandbox::control::ServerMessage::Response(response) = response else {
			return Err(tg::error!("expected a sandbox control response"));
		};
		if let Some(error) = response.error {
			let error = tg::Error::try_from(error)
				.map_err(|source| tg::error!(!source, "failed to deserialize the error"))?;
			return Err(tg::error!(!error, "the destroy sandbox request failed"));
		}
		response
			.output
			.ok_or_else(|| tg::error!("missing the destroy sandbox response output"))?
			.try_unwrap_destroy()
			.map_err(|_| tg::error!("expected a destroy sandbox response"))?;

		Ok(())
	}

	async fn request_sandbox_stop(
		sender: &SandboxControlSender,
		id: &tg::sandbox::Id,
		data: tg::sandbox::get::Output,
		processes: Vec<tg::process::Id>,
		sequence: u64,
	) -> tg::Result<()> {
		let request_id = tangram_server_core::control::id();
		let request =
			tg::sandbox::control::ClientMessage::Request(tg::sandbox::control::ClientRequest {
				arg: tg::sandbox::control::ClientRequestArg::Stop(
					tg::sandbox::control::StopClientRequestArg {
						data,
						processes,
						sequence,
					},
				),
				id: request_id,
			});
		let response = sender
			.request(request, tangram_server_core::control::Priority::High)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to send the stop sandbox request"))?;
		let response = response
			.await
			.map_err(|_| tg::error!("the sandbox control response stream ended"))?;
		let tg::sandbox::control::ServerMessage::Response(response) = response else {
			return Err(tg::error!("expected a sandbox control response"));
		};
		if let Some(error) = response.error {
			let error = tg::Error::try_from(error)
				.map_err(|source| tg::error!(!source, "failed to deserialize the error"))?;
			return Err(tg::error!(!error, "the stop sandbox request failed"));
		}
		response
			.output
			.ok_or_else(|| tg::error!("missing the stop sandbox response output"))?
			.try_unwrap_stop()
			.map_err(|_| tg::error!("expected a stop sandbox response"))?;

		Ok(())
	}

	fn cancel_sandbox_processes(
		session: &Session,
		id: &tg::sandbox::Id,
		error: Option<tg::error::Data>,
	) -> tg::Result<()> {
		let error = error.unwrap_or_else(|| tg::error::Data {
			code: Some(tg::error::Code::Cancellation),
			message: Some("the process was canceled".into()),
			..Default::default()
		});
		let sandbox = session
			.server
			.components
			.runner
			.state()
			.sandboxes
			.get_by_id(id)
			.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
		for mut process in sandbox.processes.iter_mut() {
			if !process.value().data.status.is_finished() {
				process.value_mut().finish.get_or_insert(
					tg::process::control::FinishServerRequestArg {
						error: Some(error.clone()),
						exit: 1,
					},
				);
				process.stopper.stop();
			}
		}
		Ok(())
	}

	/// Destroy a stopped sandbox on this runner by removing its directory, releasing its filesystem project ID, and reporting its destruction, or destroy a started sandbox through the control of its boot.
	pub(crate) async fn destroy_stopped_sandbox(
		&self,
		session: &Session,
		arg: tg::runner::control::DestroySandboxServerRequestArg,
	) -> tg::Result<tg::runner::control::DestroySandboxClientResponseOutput> {
		let tg::runner::control::DestroySandboxServerRequestArg { error, sandbox: id } = arg;

		// Wait for a boot that is starting to be stored, and for a boot that the runner abandoned to end locally, so that the destroy does not remove the directory that either uses, and does not ask a boot that the runner abandoned to destroy the sandbox.
		let control_sender = loop {
			let updated = self.state.sandboxes.updated();
			let sandbox = self.state.sandboxes.get_by_id(&id);
			let latest = self.state.boots.latest(&id);
			let starting = latest.as_ref().is_some_and(|latest| {
				sandbox
					.as_ref()
					.is_none_or(|sandbox| sandbox.boot.number != latest.number)
			});
			let abandoned = latest
				.as_ref()
				.is_some_and(|latest| latest.abandoned().is_some());
			let control_sender = sandbox
				.filter(|sandbox| !sandbox.status.is_stopped_or_destroyed())
				.map(|sandbox| sandbox.control_sender.clone());
			if !starting && !abandoned {
				break control_sender;
			}
			updated.await;
		};

		// Destroy a started sandbox through the control of its boot, which reports its destruction.
		if let Some(control_sender) = control_sender {
			let request = tg::sandbox::control::ServerRequestArg::Destroy(
				tg::sandbox::control::DestroyServerRequestArg {
					abandon: false,
					error,
				},
			);
			let response = control_sender.send_request(request).await?;
			let std::ops::ControlFlow::Break(response) = response.await?? else {
				return Err(tg::error!(%id, "the runner does not hold the boot"));
			};
			let destroyed = response
				.try_unwrap_destroy()
				.map_err(|_| tg::error!("expected a destroy sandbox response"))?
				.destroyed;
			let output = tg::runner::control::DestroySandboxClientResponseOutput { destroyed };
			return Ok(output);
		}

		// Report the storage usage of the stopped directory until now, so that its destruction bills it.
		let data = session
			.server
			.index
			.try_get_sandboxes(std::slice::from_ref(&id))
			.await?
			.pop()
			.flatten()
			.and_then(|sandbox| sandbox.data);
		if let Some(data) = data
			&& let Some(stopped_at) = data.data.stopped_at
			&& let Err(error) = self
				.report_stopped_sandbox_usage(session, &id, data.data.boot, stopped_at, None)
				.await
		{
			tracing::error!(error = %error.trace(), sandbox = %id, "failed to report the stopped sandbox's usage");
		}

		// Remove the directory and report the destruction, and record it in the state of a stopped boot that the runner retains.
		self.remove_stopped_sandbox(session, &id, error, None)
			.await?;
		Self::set_sandbox_status(session, &id, tg::sandbox::Status::Destroyed);
		let output = tg::runner::control::DestroySandboxClientResponseOutput { destroyed: true };

		Ok(output)
	}

	/// Remove a stopped sandbox's directory, release its filesystem project ID, and report its destruction, which marks the sandbox destroyed.
	async fn remove_stopped_sandbox(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		error: Option<tg::error::Data>,
		sender: Option<&crate::RunnerSender>,
	) -> tg::Result<()> {
		self.remove_stopped_sandbox_directory(session, id).await?;
		session.schedule_permission_eviction(tg::Principal::Sandbox(id.clone()));
		let arg = tg::runner::control::DestroySandboxClientRequestArg {
			error: error.map(tg::Either::Left),
			sandbox: id.clone(),
		};
		// Startup reconciliation has its own sender before control is
		// registered. An independent destroy follows the current stream.
		if let Some(sender) = sender {
			if let std::ops::ControlFlow::Continue(error) =
				Self::request_runner_sandbox_destroy(sender, arg).await?
			{
				return Err(tg::error!(!error, %id, "failed to report the sandbox's destruction"));
			}
		} else {
			let output = self
				.report_with_runner_control(tg::runner::control::ClientRequestArg::DestroySandbox(
					arg,
				))
				.await?;
			if !matches!(
				output,
				tg::runner::control::ServerResponseOutput::DestroySandbox(_)
			) {
				return Err(tg::error!("unexpected runner control response"));
			}
		}
		Ok(())
	}

	/// Remove a sandbox's directory, and then forget the directory, unless the sandbox has another directory by then.
	async fn remove_sandbox_directory(
		&self,
		server: &Server,
		id: tg::sandbox::Id,
		directory: directory::Id,
		mut temp: Temp,
	) {
		if let Err(error) = Self::remove_sandbox_temp(server, &mut temp).await {
			tracing::error!(error = %error.trace(), sandbox = %id, "failed to remove the sandbox directory");
			return;
		}
		self.state
			.sandbox_directories
			.remove_if(&id, |_, value| *value == directory);
	}

	/// Remove the temp of a sandbox's directory, whose files the sandbox's workload may have given to any of the sandbox's identities.
	async fn remove_sandbox_temp(server: &Server, temp: &mut Temp) -> tg::Result<()> {
		Self::remove_sandbox_path(server, temp.path()).await?;
		temp.remove()
			.await
			.map_err(|error| tg::error!(!error, "failed to remove the sandbox directory"))?;
		Ok(())
	}

	/// Remove a sandbox's directory, whose files the sandbox's workload may have given to any of the sandbox's identities, and succeed if it does not exist.
	async fn remove_sandbox_path(server: &Server, path: &std::path::Path) -> tg::Result<()> {
		#[cfg(target_os = "linux")]
		{
			let ids = server.config.runner.backend.ids();
			tangram_sandbox::unshare::remove(&ids, &server.tangram_path, path).await?;
		}
		#[cfg(not(target_os = "linux"))]
		{
			let _ = server;
			match tangram_util::fs::remove(path).await {
				Ok(()) => {},
				Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
				Err(error) => {
					return Err(
						tg::error!(!error, path = %path.display(), "failed to remove the sandbox directory"),
					);
				},
			}
		}
		Ok(())
	}

	fn sandbox_status(session: &Session, id: &tg::sandbox::Id) -> Option<tg::sandbox::Status> {
		session
			.server
			.components
			.runner
			.state()
			.sandboxes
			.get_by_id(id)
			.map(|sandbox| sandbox.status)
	}

	/// Load the directories of the sandboxes on this runner from the sandboxes directory, which a server reads only at its start, reserving the filesystem project ID of each, and remove each directory that is not assigned to a sandbox, which belonged to a pooled sandbox that no sandbox claimed or to a creation that did not finish.
	pub(crate) async fn load_sandbox_directories(&self, server: &Server) {
		let path = server.path.join("sandboxes");
		let mut entries = match tokio::fs::read_dir(&path).await {
			Ok(entries) => entries,
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
			Err(error) => {
				tracing::error!(%error, "failed to read the sandbox directories");
				return;
			},
		};
		let mut paths = Vec::new();
		loop {
			match entries.next_entry().await {
				Ok(Some(entry)) => paths.push(entry.path()),
				Ok(None) => break,
				Err(error) => {
					tracing::error!(%error, "failed to read a sandbox directory");
					break;
				},
			}
		}

		// Visit the directories in the order of their creation, so that the first directory assigned to a sandbox is the sandbox's directory.
		paths.sort();
		for path in paths {
			// Read the sandbox to which the directory is assigned, leaving a directory whose assignment cannot be read.
			let id = path
				.file_name()
				.and_then(|name| name.to_str())
				.and_then(|name| name.parse::<directory::Id>().ok());
			let sandbox = match id.map(|_| directory::read(&path)).transpose() {
				Ok(sandbox) => sandbox.flatten(),
				Err(error) => {
					tracing::error!(error = %error.trace(), "failed to read the sandbox directory's assignment");
					continue;
				},
			};

			// Remove a directory that is not assigned to a sandbox.
			let (Some(id), Some(sandbox)) = (id, sandbox) else {
				if let Err(error) = Self::remove_sandbox_path(server, &path).await {
					tracing::error!(error = %error.trace(), path = %path.display(), "failed to remove an unassigned sandbox directory");
				}
				continue;
			};

			// Remove a directory that is not the first directory assigned to its sandbox.
			if self.state.sandbox_directories.contains_key(&sandbox) {
				tracing::error!(sandbox = %sandbox, path = %path.display(), "removing another directory assigned to the sandbox");
				if let Err(error) = Self::remove_sandbox_path(server, &path).await {
					tracing::error!(error = %error.trace(), path = %path.display(), "failed to remove the sandbox directory");
				}
				continue;
			}

			// Reserve the directory's filesystem project ID.
			#[cfg(target_os = "linux")]
			match tangram_sandbox::filesystem_project_id(&path) {
				Ok(Some(value)) => {
					if let Some(project_id) = self.state.filesystem_project_ids.acquire_value(value)
					{
						self.state
							.stopped_project_ids
							.insert(sandbox.clone(), project_id);
					}
				},
				Ok(None) => {},
				Err(error) => {
					tracing::error!(error = %error.trace(), sandbox = %sandbox, "failed to read the sandbox filesystem project");
				},
			}

			self.state.sandbox_directories.insert(sandbox, id);
		}
	}

	/// Keep the directory of a previous sandbox that stays stopped, reserving its storage and counting the directory in the storage budget.
	pub(crate) fn keep_stopped_sandbox_directory(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		storage: Option<tg::sandbox::Resource<u64>>,
	) {
		self.reserve_stopped_sandbox_storage(id, storage.unwrap_or_default());
		#[cfg(target_os = "linux")]
		if let Some(storage) = storage {
			self.adopt_stopped_sandbox_storage(session, id, storage);
		}
		#[cfg(not(target_os = "linux"))]
		let _ = session;
	}

	/// Report the sandboxes with directories that this runner does not hold with the storage usage of the stopped ones, remove the directories that the index decides, and destroy the stopped sandboxes whose ttl has expired, at each interval and each time the runner connects, until the stopper stops.
	pub(crate) async fn stopped_sandbox_task(&self, session: &Session, stopper: Stopper) {
		let interval = session.server.config.runner.stopped_sandbox_interval;
		let mut first_seen = BTreeMap::new();
		let mut control = self.control.subscribe();
		loop {
			// Wait for the interval, or for the runner to connect.
			let mut sleep = pin!(session.server.clock.sleep(interval));
			loop {
				tokio::select! {
					() = &mut sleep => break,
					result = control.changed() => {
						if result.is_err() {
							return;
						}
						if control.borrow_and_update().is_some() {
							break;
						}
					},
					() = stopper.wait() => return,
				}
			}
			if let Err(error) = self
				.update_stopped_sandboxes(session, &mut first_seen)
				.await
			{
				tracing::error!(error = %error.trace(), "failed to update the stopped sandboxes");
			}

			// Hit a checkpoint once this update of the stopped sandboxes is finished.
			tangram_server_core::checkpoint!(session.server, "runner.sandbox.stopped.updated")
				.await;
		}
	}

	async fn update_stopped_sandboxes(
		&self,
		session: &Session,
		first_seen: &mut BTreeMap<(tg::sandbox::Id, u64), i64>,
	) -> tg::Result<()> {
		// Get the runner control sender, waiting for the next interval while the runner is not connected.
		let Some(sender) = self.control.borrow().clone() else {
			return Ok(());
		};

		// Get the sandboxes with directories that this runner does not hold and their local records.
		let ids = self
			.sandbox_directory_ids()
			.into_iter()
			.filter(|id| !self.boot_is_held(id))
			.collect::<Vec<_>>();
		let indexed = session.server.index.try_get_sandboxes(&ids).await?;
		let now = session.server.clock.unix_timestamp();
		first_seen.retain(|(id, _), _| ids.contains(id));

		// Measure each stopped sandbox, and find those whose ttl has expired. Report a sandbox that the local record does not show as stopped without its usage, so that the index decides whether its directory stays.
		let mut reports = Vec::new();
		let mut expired = Vec::new();
		for (id, indexed) in std::iter::zip(ids, indexed) {
			let data = indexed.and_then(|indexed| indexed.data);
			let boot = data.as_ref().map_or(0, |data| data.data.boot);
			let Some(data) = data.filter(|data| data.data.status == tg::sandbox::Status::Stopped)
			else {
				let report = tg::runner::control::ReportSandboxUsageClientRequestSandbox {
					boot,
					sandbox: id,
					usage: None,
				};
				reports.push(report);
				continue;
			};

			// Get when the sandbox stopped and when it expires, counting from when this runner first saw the sandbox stopped at the boot if its stop recorded neither, such as after a crash.
			let first_seen_at = *first_seen
				.entry((id.clone(), data.data.boot))
				.or_insert(now);
			let stopped_at = data.data.stopped_at.unwrap_or(first_seen_at);
			let expires_at = data.data.expires_at.or_else(|| {
				data.data.time_to_live.map(|time_to_live| {
					first_seen_at
						.saturating_add(time_to_live.as_secs().try_into().unwrap_or(i64::MAX))
				})
			});

			// Measure the storage usage of the stopped directory.
			let usage = self
				.stopped_sandbox_usage(session, &id, stopped_at)
				.inspect_err(|error| {
					tracing::error!(error = %error.trace(), sandbox = %id, "failed to measure the stopped sandbox's usage");
				})
				.ok()
				.flatten();
			if expires_at.is_some_and(|expires_at| now >= expires_at) {
				expired.push((id.clone(), data.data.boot));
			}
			let report = tg::runner::control::ReportSandboxUsageClientRequestSandbox {
				boot: data.data.boot,
				sandbox: id,
				usage,
			};
			reports.push(report);
		}

		// Report the sandboxes in batches, and remove the directory of each sandbox that the index decides, unless this runner now holds a boot of it.
		let batch_size = session
			.server
			.config
			.runner
			.stopped_sandbox_report_batch_size
			.max(1);
		let mut removed = BTreeSet::new();
		for batch in reports.chunks(batch_size) {
			let arg = tg::runner::control::ReportSandboxUsageClientRequestArg {
				sandboxes: batch.to_vec(),
			};
			let output = match crate::Component::request_runner_sandbox_usage(&sender, arg).await {
				Ok(std::ops::ControlFlow::Break(output)) => output,
				Ok(std::ops::ControlFlow::Continue(error)) | Err(error) => {
					tracing::error!(error = %error.trace(), "failed to report the stopped sandboxes' usage");
					continue;
				},
			};
			for response in output.sandboxes {
				let tg::runner::control::StoppedSandboxAction::Remove(removal) = response.action
				else {
					continue;
				};
				if self.boot_is_held(&response.sandbox) {
					continue;
				}

				// Remove the directory, and report the destruction of a sandbox that the index records as destroying or destroyed.
				let result = match removal {
					tg::runner::control::StoppedSandboxRemoval::Destroyed
					| tg::runner::control::StoppedSandboxRemoval::Destroying => {
						self.remove_stopped_sandbox(session, &response.sandbox, None, Some(&sender))
							.await
					},
					tg::runner::control::StoppedSandboxRemoval::Unrecorded => {
						self.remove_stopped_sandbox_directory(session, &response.sandbox)
							.await
					},
				};
				if let Err(error) = result {
					tracing::error!(error = %error.trace(), sandbox = %response.sandbox, "failed to remove the stopped sandbox's directory");
					continue;
				}
				removed.insert(response.sandbox);
			}
		}

		// Ask that each expired sandbox be destroyed, checking again that no boot started while the usage was reported. The index decides the destroy of a stopped sandbox, which applies only while the sandbox is still stopped at its boot, and the sandbox's scheduler then has this runner remove the directory.
		for (id, boot) in expired {
			if removed.contains(&id) || self.boot_is_held(&id) {
				continue;
			}
			if let Err(error) = Self::destroy_expired_sandbox(&id, boot, &sender).await {
				tracing::error!(error = %error.trace(), sandbox = %id, "failed to destroy the expired sandbox");
			}
		}

		Ok(())
	}

	/// Ask that a stopped sandbox whose ttl expired be destroyed, which the index decides with a write that applies only while the sandbox is still stopped at its boot. If it applies, the sandbox's scheduler has this runner remove the directory, and otherwise a start won, and this runner keeps the directory.
	async fn destroy_expired_sandbox(
		id: &tg::sandbox::Id,
		boot: u64,
		sender: &crate::RunnerSender,
	) -> tg::Result<()> {
		let arg = tg::runner::control::DestroyStoppedSandboxClientRequestArg {
			boot,
			sandbox: id.clone(),
		};
		let destroying = match Self::request_runner_stopped_sandbox_destroy(sender, arg).await? {
			std::ops::ControlFlow::Break(destroying) => destroying,
			std::ops::ControlFlow::Continue(error) => {
				return Err(tg::error!(!error, %id, "failed to request the sandbox's destruction"));
			},
		};
		if !destroying {
			tracing::debug!(sandbox = %id, boot, "the expired sandbox is no longer stopped at its boot");
		}

		Ok(())
	}

	/// Get whether this runner holds a boot of the sandbox, which is starting, started, or ending, or retains the state of a live boot, so that the directory is never removed while a boot uses it or before the boot's end was accepted.
	fn boot_is_held(&self, id: &tg::sandbox::Id) -> bool {
		let boot = self.state.boots.latest(id).is_some();
		let live = self
			.state
			.sandboxes
			.get_by_id(id)
			.is_some_and(|sandbox| !sandbox.status.is_stopped_or_destroyed());
		boot || live
	}

	/// Report the storage usage of a restarted sandbox's previous boot in a task, because the start must not wait for it.
	fn spawn_report_restarted_sandbox_usage(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		boot: u64,
		stopped_at: i64,
	) {
		let component = self.clone();
		let session = session.clone();
		let id = id.clone();
		tokio::spawn(async move {
			let Some(sender) = component.control.borrow().clone() else {
				return;
			};
			if let Err(error) = component
				.report_stopped_sandbox_usage(&session, &id, boot, stopped_at, Some(&sender))
				.await
			{
				tracing::error!(error = %error.trace(), sandbox = %id, "failed to report the restarted sandbox's stopped usage");
			}
		});
	}

	/// Report the storage usage of a stopped boot's directory from its stop until now.
	pub(crate) async fn report_stopped_sandbox_usage(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		boot: u64,
		stopped_at: i64,
		sender: Option<&crate::RunnerSender>,
	) -> tg::Result<()> {
		// Measure the directory.
		let Some(usage) = self.stopped_sandbox_usage(session, id, stopped_at)? else {
			return Ok(());
		};

		// Report the usage.
		let report = tg::runner::control::ReportSandboxUsageClientRequestSandbox {
			boot,
			sandbox: id.clone(),
			usage: Some(usage),
		};
		let arg = tg::runner::control::ReportSandboxUsageClientRequestArg {
			sandboxes: vec![report],
		};
		// Startup reconciliation has its own sender before control is
		// registered. An independent destroy follows the current stream.
		if let Some(sender) = sender {
			if let std::ops::ControlFlow::Continue(error) =
				crate::Component::request_runner_sandbox_usage(sender, arg).await?
			{
				return Err(error);
			}
		} else {
			let output = self
				.report_with_runner_control(
					tg::runner::control::ClientRequestArg::ReportSandboxUsage(arg),
				)
				.await?;
			if !matches!(
				output,
				tg::runner::control::ServerResponseOutput::ReportSandboxUsage(_)
			) {
				return Err(tg::error!("unexpected runner control response"));
			}
		}
		Ok(())
	}

	/// Measure the storage usage of a stopped boot's directory from its stop until now, or return `None` if the directory has no filesystem project.
	fn stopped_sandbox_usage(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		stopped_at: i64,
	) -> tg::Result<Option<tg::sandbox::Usage>> {
		let Some(size) = self.stopped_sandbox_size(session, id)? else {
			return Ok(None);
		};
		let now = session.server.clock.unix_timestamp();
		let usage = stopped_storage_usage(size, now.saturating_sub(stopped_at));

		Ok(Some(usage))
	}

	/// Measure a stopped sandbox's directory with its filesystem project, or return `None` without one, because storage counts only with a filesystem project, as a started sandbox's storage does.
	#[cfg(target_os = "linux")]
	fn stopped_sandbox_size(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
	) -> tg::Result<Option<u64>> {
		let Some(project) = self
			.state
			.stopped_project_ids
			.get(id)
			.map(|entry| entry.value().value())
		else {
			return Ok(None);
		};
		let path = session.server.path.join("sandboxes");
		let size = tangram_sandbox::filesystem_project_usage(&path, project)?;
		Ok(Some(size))
	}

	/// Measure a stopped sandbox's directory, which has no filesystem project without Linux.
	#[cfg(not(target_os = "linux"))]
	#[expect(clippy::unnecessary_wraps, clippy::unused_self)]
	fn stopped_sandbox_size(
		&self,
		_session: &Session,
		_id: &tg::sandbox::Id,
	) -> tg::Result<Option<u64>> {
		Ok(None)
	}

	/// Record the end of a boot in this server's local copies of a sandbox whose home is remote, by finishing the boot's unfinished processes and writing the sandbox's ended data, so that no local record stays unfinished while the home records the end.
	#[expect(
		clippy::too_many_arguments,
		reason = "the local copies of an ended boot have this many inputs"
	)]
	async fn record_ended_boot_local(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		location: &tg::Location,
		created_at: i64,
		data: &tg::sandbox::get::Output,
		processes: &[tg::process::Id],
		unfinished: &[tg::runner::control::Process],
	) -> tg::Result<()> {
		if !location.is_remote() {
			return Ok(());
		}

		// Finish the unfinished processes.
		let error = Self::ended_process_error(data);
		for process in unfinished {
			let Some(process_id) = &process.id else {
				continue;
			};
			let data = process.to_data(process_id).without_location();
			let result = session
				.server
				.components
				.process
				.finish_queued_process(&session.server, process_id, data, error.clone(), 0)
				.await;
			if let Err(error) = result {
				tracing::warn!(error = %error.trace(), process = %process_id, "failed to finish the process locally");
			}
		}

		// Record the boot's end.
		self.index_remote_sandbox(
			session,
			id,
			location,
			created_at,
			Some(data),
			Some(processes),
		)
		.await?;

		Ok(())
	}

	/// Get the error with which the unfinished processes of an ended boot finish, which is the boot's error, or a cancellation if the boot ended without one.
	fn ended_process_error(
		data: &tg::sandbox::get::Output,
	) -> tg::Either<tg::error::Data, tg::error::Id> {
		data.data.error.clone().unwrap_or_else(|| {
			tg::Either::Left(tg::error::Data {
				code: Some(tg::error::Code::Cancellation),
				message: Some("the boot ended".to_owned()),
				..Default::default()
			})
		})
	}

	/// Create the data of a sandbox whose boot failed, which records a stop as of now, so that the stopped sandbox is charged and expires from now.
	fn ended_boot_data(session: &Session, arg: EndedBootDataArg) -> tg::sandbox::get::Output {
		let EndedBootDataArg {
			allocation,
			boot,
			create,
			creator,
			error,
			id,
			location,
			owner,
			status,
		} = arg;
		let now = session.server.clock.unix_timestamp();
		let (expires_at, stopped_at) = if status.is_stopped() {
			let expires_at = create.time_to_live.map(|time_to_live| {
				now.saturating_add(time_to_live.as_secs().try_into().unwrap_or(i64::MAX))
			});
			(expires_at, Some(now))
		} else {
			(None, None)
		};
		let data = tg::sandbox::Data {
			allocation: Some(allocation),
			boot,
			cpu: create.cpu,
			creator,
			error: Some(error),
			expires_at,
			hostname: create.hostname,
			id,
			memory: create.memory,
			mounts: create.mounts,
			network: create.network,
			owner,
			status,
			stopped_at,
			storage: create.storage,
			time_to_live: create.time_to_live,
			time_to_stop: create.time_to_stop,
			usage: None,
		};

		tg::sandbox::get::Output {
			data,
			location: Some(location),
		}
	}

	/// Record a previous run's sandbox as stopped in this runner's local index when its location is remote, because the remote records the stop, and the local record is the one this runner reads.
	pub(crate) async fn record_previous_sandbox_stop(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
	) -> tg::Result<()> {
		let Some(indexed) = session
			.server
			.index
			.try_get_sandboxes(std::slice::from_ref(id))
			.await?
			.pop()
			.flatten()
		else {
			return Ok(());
		};
		let (Some(location), Some(mut data)) = (indexed.location, indexed.data) else {
			return Ok(());
		};
		if !location.is_remote() || data.data.status.is_stopped_or_destroyed() {
			return Ok(());
		}
		let stopped_at = session.server.clock.unix_timestamp();
		data.data.expires_at = data.data.time_to_live.map(|time_to_live| {
			stopped_at.saturating_add(time_to_live.as_secs().try_into().unwrap_or(i64::MAX))
		});
		data.data.status = tg::sandbox::Status::Stopped;
		data.data.stopped_at = Some(stopped_at);
		self.index_remote_sandbox(
			session,
			id,
			&location,
			indexed.created_at,
			Some(&data),
			None,
		)
		.await?;

		Ok(())
	}

	/// Get the IDs of the sandboxes with directories on this runner.
	pub(crate) fn sandbox_directory_ids(&self) -> Vec<tg::sandbox::Id> {
		self.state
			.sandbox_directories
			.iter()
			.map(|entry| entry.key().clone())
			.collect::<BTreeSet<_>>()
			.into_iter()
			.collect()
	}

	/// Count a stopped sandbox's directory in the runner's storage budget, logging a failure, because the budget would otherwise grant the directory's space to other sandboxes.
	#[cfg(target_os = "linux")]
	fn adopt_stopped_sandbox_storage(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		storage: tg::sandbox::Resource<u64>,
	) {
		let Some(project) = self
			.state
			.stopped_project_ids
			.get(id)
			.map(|entry| entry.value().value())
		else {
			return;
		};
		let Some(directory) = self.try_get_sandbox_directory(id) else {
			return;
		};
		let path = Self::sandbox_directory_path(session, directory);
		if let Err(error) = tangram_sandbox::adopt_stopped_storage(
			&self.state.storage_pool,
			&path,
			storage,
			project,
		) {
			tracing::warn!(error = %error.trace(), sandbox = %id, "failed to count the stopped sandbox's storage");
		}
	}

	/// Reserve storage for a stopped sandbox's directory, logging a reservation that no longer fits, such as after the runner's storage capacity shrank.
	fn reserve_stopped_sandbox_storage(
		&self,
		id: &tg::sandbox::Id,
		storage: tg::sandbox::Resource<u64>,
	) {
		let capacity = tg::runner::Capacity {
			storage,
			..Default::default()
		};
		let Some(allocation) = self.state.capacity.try_acquire(capacity) else {
			tracing::warn!(sandbox = %id, "failed to reserve the stopped sandbox's storage");
			return;
		};
		self.state.stopped_storage.insert(id.clone(), allocation);
	}

	/// Remove a stopped sandbox's directory, and release its filesystem project ID and its storage reservation.
	pub(crate) async fn remove_stopped_sandbox_directory(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
	) -> tg::Result<()> {
		if let Some(directory) = self.try_get_sandbox_directory(id) {
			let path = Self::sandbox_directory_path(session, directory);
			let mut temp = Temp::with_path(&session.server, path);
			Self::remove_sandbox_temp(&session.server, &mut temp)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to remove the sandbox directory"),
				)?;
			self.state
				.sandbox_directories
				.remove_if(id, |_, value| *value == directory);
		}
		#[cfg(target_os = "linux")]
		if let Some((_, project_id)) = self.state.stopped_project_ids.remove(id) {
			tangram_sandbox::forget_stopped_storage(&self.state.storage_pool, project_id.value());
			project_id.release();
		}
		self.state.stopped_storage.remove(id);

		Ok(())
	}

	/// Get the directory of a sandbox with a directory on this runner.
	fn try_get_sandbox_directory(&self, id: &tg::sandbox::Id) -> Option<directory::Id> {
		self.state
			.sandbox_directories
			.get(id)
			.map(|entry| *entry.value())
	}

	/// Get the path of a sandbox's directory, which holds the sandbox's files across its boots.
	fn sandbox_directory_path(session: &Session, directory: directory::Id) -> std::path::PathBuf {
		session
			.server
			.path
			.join("sandboxes")
			.join(directory.to_string())
	}

	fn sandbox_error_data(
		session: &Session,
		error: &tg::Error,
	) -> tg::Either<tg::error::Data, tg::error::Id> {
		let mut error = error.to_data_or_id();
		if !session.server.config.error.internal_locations
			&& let tg::Either::Left(error) = &mut error
		{
			error.remove_internal_locations();
		}
		error
	}

	async fn get_sandbox_control_stream(
		&self,
		session: &Session,
		arg: GetSandboxControlStreamArg<'_>,
	) -> tg::Result<ConnectedSandboxControl> {
		let GetSandboxControlStreamArg {
			allocation,
			boot,
			create,
			created_at,
			creator,
			held,
			id,
			input_stream,
			location,
			owner,
			proof,
			sequence,
		} = arg;
		let runner = session
			.server
			.components
			.runner
			.state()
			.id()
			.ok_or_else(|| tg::error!("missing the runner id"))?;
		let data = tg::sandbox::get::Output {
			data: tg::sandbox::Data {
				allocation: Some(allocation),
				boot,
				cpu: create.cpu,
				creator: creator.clone(),
				error: None,
				expires_at: None,
				hostname: create.hostname.clone(),
				id: id.clone(),
				memory: create.memory,
				mounts: create.mounts.clone(),
				network: create.network.clone(),
				owner: owner.clone(),
				status: tg::sandbox::Status::Started,
				stopped_at: None,
				storage: create.storage,
				time_to_live: create.time_to_live,
				time_to_stop: create.time_to_stop,
				usage: None,
			},
			location: Some(location.clone()),
		};
		let arg = tg::sandbox::control::Arg {
			allocation: Some(allocation),
			boot,
			create: Some(create),
			created_at: Some(created_at),
			creator,
			id: Some(id.clone()),
			location: Some(location.clone().into()),
			owner,
			proof,
			runner: Some(runner),
			sequence,
		};
		let (header, control) = self
			.connect_sandbox_control(session, held, arg, input_stream)
			.await?;
		if header.id != *id {
			return Err(
				tg::error!(actual = %header.id, expected = %id, "the server returned an invalid sandbox"),
			);
		}
		let token = header
			.token
			.or_else(|| session.context.token.clone())
			.ok_or_else(|| tg::error!(id = %header.id, "missing the sandbox token string"))?;
		self.index_remote_sandbox(session, &header.id, location, created_at, Some(&data), None)
			.await?;
		let connection = ConnectedSandboxControl {
			requests: control,
			token,
		};

		Ok(connection)
	}

	#[tracing::instrument(name = "sandbox.connect", level = "debug", skip_all, fields(sandbox = arg.id.as_ref().map(ToString::to_string)), err(level = "debug"))]
	async fn connect_sandbox_control(
		&self,
		session: &Session,
		boot: &Arc<Boot>,
		arg: tg::sandbox::control::Arg,
		input: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> tg::Result<(
		tg::sandbox::control::Header,
		BoxStream<'static, tg::Result<tg::control::Event<tg::sandbox::control::ServerMessage>>>,
	)> {
		let id = arg.id.clone();
		let shortcut = arg.proof.is_some();
		tangram_server_core::checkpoint!(session.server, "runner.sandbox.control.connect", sandbox = ?id, shortcut = %shortcut).await;

		// Buffer the input in a channel that each attempt reads from.
		let (input_sender, input_receiver) = async_channel::bounded(1);
		let mut input_task = Task::spawn(move |_| async move {
			let mut input = pin!(input);
			while let Some(message) = input.next().await {
				if input_sender.send(message).await.is_err() {
					break;
				}
			}
		});
		input_task.detach();

		// Open the stream.
		let (header, stream) = crate::reconnect::open(boot, || {
			Self::try_open_sandbox_control(session.clone(), arg.clone(), input_receiver.clone())
		})
		.boxed()
		.await
		.map_err(|error| {
			tg::error!(
				!error,
				?id,
				"failed to connect to the sandbox control stream"
			)
		})?;

		// Keep the stream open as the sandbox.
		let context = Context {
			principal: tg::Principal::Sandbox(header.id.clone()),
			token: header.token.clone().or(session.context.token.clone()),
			..session.context.clone()
		};
		let session = session.server.session(&context);
		let arg = tg::sandbox::control::Arg {
			id: Some(header.id.clone()),
			..arg
		};
		let control = crate::reconnect::stream(boot.clone(), stream, move || {
			let future = Self::try_open_sandbox_control(
				session.clone(),
				arg.clone(),
				input_receiver.clone(),
			);
			async move {
				let output = future.await?;
				Ok(output.map_break(|(_, stream)| stream))
			}
			.boxed()
		});

		Ok((header, control))
	}

	/// Attempt to open a sandbox's control stream once.
	async fn try_open_sandbox_control(
		session: Session,
		arg: tg::sandbox::control::Arg,
		input: async_channel::Receiver<tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sandbox::control::Header,
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>>,
				>,
			),
			tg::Error,
		>,
	> {
		let output = session
			.get_sandbox_control_stream(arg, input.boxed())
			.await?
			.map_break(|(header, stream)| (header, stream.boxed()));

		Ok(output)
	}

	async fn index_remote_sandbox(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		location: &tg::Location,
		created_at: i64,
		data: Option<&tg::sandbox::get::Output>,
		processes: Option<&[tg::process::Id]>,
	) -> tg::Result<()> {
		if !location.is_remote() {
			return Ok(());
		}
		let data = data.cloned();
		let touched_at = session.server.clock.unix_timestamp();

		// Order the local copy's writes of a boot by the boot's status, which only advances on the runner.
		let sequence = data.as_ref().map_or(0, |data| match data.data.status {
			tg::sandbox::Status::Starting => 0,
			tg::sandbox::Status::Started => 1,
			tg::sandbox::Status::Destroyed
			| tg::sandbox::Status::Destroying
			| tg::sandbox::Status::Stopped
			| tg::sandbox::Status::Stopping => 2,
		});
		let sandbox = tangram_index::sandbox::put::Arg {
			account: None,
			created_at,
			data,
			id: id.clone(),
			location: Some(location.clone()),
			permissions: Vec::new(),
			principal: tg::Principal::Sandbox(id.clone()),
			process: None,
			processes: processes.map(<[_]>::to_vec),
			queue: None,
			runner: None,
			scheduler: None,
			sequence,
			stopped_boot: None,
			stopped_usage: None,
			touched_at,
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutSandbox(Box::new(sandbox))],
		};
		session
			.server
			.components
			.indexer
			.enqueue(
				&session.server,
				tangram_server_core::indexer::EnqueueArg::with_index(arg),
			)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to index the remote sandbox"))?;

		Ok(())
	}

	fn prepare_process(
		mut arg: tg::runner::control::Process,
		sandbox: &tg::sandbox::Id,
	) -> tg::Result<tg::runner::control::Process> {
		if arg.id.is_none() {
			arg.sandbox = Some(sandbox.clone());
		} else if arg.sandbox.as_ref() != Some(sandbox) {
			let process = arg.id.as_ref();
			return Err(tg::error!(
				?process,
				sandbox = %sandbox,
				"the process is not in the sandbox"
			));
		}
		Ok(arg)
	}
}

impl From<tg::Error> for Failed {
	fn from(error: tg::Error) -> Self {
		Self {
			control: None,
			error,
		}
	}
}

/// Compute the storage usage of a stopped directory of a size in bytes over a number of seconds, in mebibyte-milliseconds, as consumption without a reservation, because a stopped sandbox holds none.
fn validate_hardened_sandbox(arg: &tg::sandbox::create::Arg) -> tg::Result<()> {
	if matches!(arg.network.as_ref(), Some(tg::sandbox::Network::Host)) {
		return Err(tg::error!(
			"host networking is not allowed for hardened container isolation"
		));
	}
	if arg.mounts.iter().any(|mount| !mount.readonly) {
		return Err(tg::error!(
			"writable mounts are not allowed for hardened container isolation"
		));
	}
	Ok(())
}

#[cfg(target_os = "linux")]
fn validate_native_mounts(
	backend: &tangram_sandbox::Backend,
	arg: &tg::sandbox::create::Arg,
) -> tg::Result<()> {
	if matches!(
		backend,
		tangram_sandbox::Backend::Builtin | tangram_sandbox::Backend::Bubblewrap { .. }
	) {
		tangram_sandbox::guest::validate_mounts(&arg.mounts)?;
	}
	Ok(())
}

fn flatten_create_sandbox_result(
	result: Result<tg::Result<CreateSandboxOutput>, tokio::task::JoinError>,
) -> tg::Result<CreateSandboxOutput> {
	result.map_err(|error| tg::error!(!error, "the sandbox creation task failed"))?
}

fn stopped_storage_usage(size: u64, seconds: i64) -> tg::sandbox::Usage {
	let milliseconds = u128::try_from(seconds).unwrap_or_default() * 1000;
	let consumption = (u128::from(size) * milliseconds).div_ceil(1_048_576);
	let storage = tg::sandbox::ResourceUsage {
		consumption: u64::try_from(consumption).unwrap_or(u64::MAX),
		reservation: 0,
	};
	tg::sandbox::Usage {
		cpu: tg::sandbox::ResourceUsage::default(),
		memory: tg::sandbox::ResourceUsage::default(),
		storage,
	}
}

/// Get how a boot whose task failed ends: as the runner abandoned the boot, because the scheduler's end decides whether the sandbox stays stopped, and otherwise with a stop if the failed task kept the sandbox's directory or a directory of a boot after the first remains, such as for a start that fails before it runs, so that the sandbox can start again, and with a destroy otherwise.
fn failed_teardown(abandoned: Option<Teardown>, kept: bool, boot: u64, exists: bool) -> Teardown {
	match abandoned {
		Some(kind) => kind,
		None if kept || (boot > 0 && exists) => Teardown::Stop,
		None => Teardown::Destroy,
	}
}

/// Get how the runner abandons a boot whose end a request of the boot's control stream says that the index records, which the runner does in every phase of the boot.
fn ended_teardown(arg: &tg::sandbox::control::ServerRequestArg) -> Option<Teardown> {
	match arg {
		tg::sandbox::control::ServerRequestArg::Destroy(request) if request.abandon => {
			Some(Teardown::Destroy)
		},
		tg::sandbox::control::ServerRequestArg::Stop(request) if request.abandon => {
			Some(Teardown::Stop)
		},
		_ => None,
	}
}

/// Get the answer of a boot to a spawn. A server's spawn without a boot is sent again, because the sandbox's scheduler sends the spawn with the boot, and a spawn for a later boot is sent again, so that it reaches the later boot.
fn spawn_answer(phase: Phase<'_>, remote: bool, requested: Option<u64>, boot: u64) -> SpawnAnswer {
	match requested {
		None if remote => {
			if matches!(phase, Phase::Started { reported: false }) {
				SpawnAnswer::Retry(tg::control::Retry::NotReady)
			} else {
				SpawnAnswer::Retry(tg::control::Retry::NotHolder)
			}
		},
		Some(requested) if requested > boot => SpawnAnswer::Retry(tg::control::Retry::NotHolder),
		Some(requested) if requested < boot => SpawnAnswer::Earlier,
		_ if matches!(phase, Phase::Started { .. }) => SpawnAnswer::Accept,
		_ => SpawnAnswer::Over,
	}
}

/// Create the idle timer for a sandbox without processes, which fires with a destroy after its ttl, or with a stop after its time to stop if that is shorter.
fn idle_timer(
	server: &Server,
	time_to_live: Option<std::time::Duration>,
	time_to_stop: Option<std::time::Duration>,
) -> Option<BoxFuture<'static, Teardown>> {
	let (duration, teardown) = match (time_to_live, time_to_stop) {
		(None, None) => return None,
		(Some(time_to_live), Some(time_to_stop)) if time_to_stop < time_to_live => {
			(time_to_stop, Teardown::Stop)
		},
		(Some(time_to_live), _) => (time_to_live, Teardown::Destroy),
		(None, Some(time_to_stop)) => (time_to_stop, Teardown::Stop),
	};
	let timer = server.clock.sleep(duration).map(move |()| teardown).boxed();
	Some(timer)
}

fn wait_for_process_control_connection(
	output: SpawnProcessTaskOutput,
	responder: Option<Responder>,
) -> PendingProcess {
	let SpawnProcessTaskOutput {
		mut events,
		process,
	} = output;
	async move {
		let result = async {
			loop {
				let event = events
					.recv()
					.await
					.ok_or_else(|| tg::error!("the process event sender was dropped"))??;
				match event {
					ProcessEvent::Connected(event) => return Ok(event),

					// Respond to a process that exits before the sandbox knows of it that the sandbox did not end every process in it.
					ProcessEvent::Exited(event) => {
						event.sender.send(false).ok();
					},

					ProcessEvent::Buffered | ProcessEvent::Released => {
						return Err(tg::error!("expected the process connected event"));
					},
				}
			}
		}
		.await;
		(result, events, process, responder)
	}
	.boxed()
}
