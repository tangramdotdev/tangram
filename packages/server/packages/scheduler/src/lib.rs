use {
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		future::BoxFuture,
		stream::{BoxStream, FuturesUnordered},
	},
	std::{
		sync::{
			Arc, Mutex,
			atomic::{AtomicBool, Ordering},
		},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_futures::task::{Stopper, Task},
	tangram_index::prelude::*,
	tangram_messenger::Messenger,
	tangram_server_core::{
		Server, Session,
		scheduler::{EnqueueOutput, EnqueueWait},
	},
	tangram_server_scheduler_core::{
		AddRunnerRequestArg, AddRunnerResponseOutput, AddSandboxParentRequestArg,
		AddSandboxParentResponseOutput, BorrowableCapacityNotification, DequeueSandboxRequestArg,
		DequeueSandboxResponseOutput, DestroyRunnerSandboxRequestArg,
		DestroyRunnerSandboxResponseOutput, EnqueueSandboxRequestArg, EnqueueSandboxResponseOutput,
		FinishRunnerProcessesResponseOutput, HeartbeatAcknowledgement, HeartbeatNotification,
		Notification, RemoveRunnerRequestArg, RemoveRunnerResponseOutput, RequestArg,
		ResponseOutput, RunnerBootEndedRequestArg, RunnerBootEndedResponseOutput,
		runner_heartbeat_subject, scheduler_notification_subject,
	},
};

mod end;
mod holder;
mod offer;
mod placement;
mod queue;
mod record;
mod recovery;
mod report;
mod request;
mod runner;
mod sandbox;
mod spawn;
#[cfg(test)]
mod tests;

/// The ID of the only scheduler of a single server, which multi-server mode replaces with a configured ID.
const SINGLE_SERVER_ID: &str = "sch_0000000000000000000000000000";

type Operations = FuturesUnordered<BoxFuture<'static, Operation>>;

type NotificationStream =
	BoxStream<'static, Result<tangram_messenger::Message<Notification>, tangram_messenger::Error>>;

/// The maximum number of sandbox owners whose ancestors a server remembers.
const OWNER_ANCESTORS_CAPACITY: u64 = 65_536;

/// The maximum number of runner sync nonces to keep in memory.
const RUNNER_SYNCS_CAPACITY: u64 = 65_536;

/// The component.
#[derive(Clone)]
pub struct Component(Arc<State>);

pub struct State {
	/// The messages of the boots that the previous run of a scheduler that is not durable left and that its start ended, which the scheduling task handles when it first starts, so that it remembers the boots as ended.
	pub(crate) ended: Mutex<Vec<HolderMessage>>,

	/// The ancestors of the owners of the sandboxes that this server enqueued, which is absent if the configuration does not remember them.
	pub(crate) owner_ancestors: Option<moka::future::Cache<tg::Id, Vec<tg::Id>>>,

	/// A runner keeps the same sync nonce across connections.
	runner_syncs: moka::future::Cache<tg::runner::Id, tg::Nonce>,

	pub(crate) scheduler_cache_task: Mutex<Option<Task<()>>>,

	pub(crate) schedulers: tangram_server_service::discovery::Cache<request::Kind>,

	pub(crate) task: Mutex<Option<Task<()>>>,
}

struct Owned {
	available: Arc<AtomicBool>,
	request: Task<tg::Result<()>>,
	task: Task<tg::Result<()>>,
}

#[derive(Clone)]
struct Scheduler {
	component: Component,
	config: Config,
	holder_sender: tokio::sync::mpsc::UnboundedSender<HolderMessage>,
	id: tg::scheduler::Id,
	sender: request::Sender,
	server: Server,
}

/// The outcome of asking the schedulers to enqueue a sandbox once.
enum EnqueueAttemptOutput {
	/// Every scheduler that answered declined the sandbox.
	Declined,

	/// A scheduler enqueued the sandbox.
	Enqueued(tg::scheduler::Id),

	/// The queue of every scheduler that accepts the sandbox is full.
	Full,
}

/// A message about the sandboxes whose holder this scheduler serves.
enum HolderMessage {
	/// A boot that this scheduler ends for a runner that it declared dead, which it remembers.
	Ended {
		boot: u64,
		runner: tg::runner::Id,
		sandbox: tg::sandbox::Id,
	},

	/// A request for the sandboxes whose current boot this scheduler holds, which the end of a runner's boots sends after it reads the index.
	Held {
		sender: tokio::sync::oneshot::Sender<Vec<tg::sandbox::Id>>,
	},

	/// A request to the holder of the sandbox's queued process.
	ProcessRequest {
		request: tg::process::control::ServerRequest,
		sandbox: tg::sandbox::Id,
	},

	/// A request to the sandbox's holder.
	Request {
		request: tg::sandbox::control::ServerRequest,
		sandbox: tg::sandbox::Id,
	},
}

struct SchedulerState {
	operations: Operations,
	parents: placement::Parents,
	queue: queue::Queue,
	recovery: Option<recovery::Recovery>,
	runners: runner::Runners,
	sandboxes: sandbox::Sandboxes,
}

enum Operation {
	AddRunner {
		connection: runner::Connection,
		id: String,
		result: tg::Result<runner::AddRunnerOutput>,
	},
	Checkpoint,
	DeleteRunner {
		id: String,
		result: tg::Result<()>,
	},
	DestroyingSandboxes {
		runner: tg::runner::Id,
		sandboxes: Vec<(tg::sandbox::Id, Option<tg::error::Data>)>,
	},
	DestroySandbox {
		destroy: sandbox::DestroySandbox,
		result: tg::Result<bool>,
	},
	Finished {
		context: &'static str,
		result: tg::Result<()>,
	},
	FinishRunnerProcesses {
		id: String,
		result: tg::Result<FinishRunnerProcessesResponseOutput>,
	},
	IndexTerminalSandboxes {
		sandboxes: Vec<(tg::sandbox::Id, u64)>,
	},
	OfferBoot {
		outcome: offer::Outcome,
		placement: placement::Placement,
		sandbox: tg::sandbox::Id,
	},
	PersistSandbox {
		result: tg::Result<()>,
		sandbox: tg::sandbox::Id,
	},
	RecordRunnerSandboxDestruction {
		id: String,
		result:
			tg::Result<tangram_server_scheduler_core::RecordRunnerSandboxDestructionResponseOutput>,
	},
	Recovered {
		statuses: recovery::Statuses,
	},
	RecoveryExpired,
	RemoveDestroyingSandbox {
		error: Option<tg::error::Data>,
		result: tg::Result<bool>,
		runner: tg::runner::Id,
		sandbox: tg::sandbox::Id,
	},
	RemoveRunner {
		id: Option<String>,
		result: tg::Result<RemoveRunnerResponseOutput>,
	},
	ReserveSandbox {
		ids: Vec<String>,
		request: EnqueueSandboxRequestArg,
		result: tg::Result<bool>,
	},
	RetryBootOffer {
		offer: String,
		sandbox: tg::sandbox::Id,
	},
	RetrySandbox {
		sandbox: tg::sandbox::Id,
	},
	RunnerBootEnded {
		id: String,
		result: tg::Result<RunnerBootEndedResponseOutput>,
	},
	ServeSandboxHolder {
		result: tg::Result<sandbox::HolderTasks>,
		sandbox: tg::sandbox::Id,
	},
	WriteTerminalSandbox {
		boot: u64,
		sandbox: tg::sandbox::Id,
		written: bool,
	},
}

enum Event {
	CleanerTick,
	HolderMessage(HolderMessage),
	Notification(Notification),
	Operation(Operation),
	Request(request::Request),
	Schedule,
}

#[derive(Clone)]
struct Config {
	default_capacity: tg::runner::Capacity,
	hosts: std::collections::BTreeSet<String>,
	max_offer_failures: usize,
	max_offers: usize,
	max_offers_per_runner: usize,
	offer_retry: tangram_futures::retry::Options,
	offer_timeout: Duration,
	queue_capacity: usize,
	runner_time_to_live: Duration,
	unplaceable_timeout: Option<Duration>,
}

impl Component {
	#[must_use]
	pub fn new(arg: &tangram_server_core::component::Arg<'_>) -> Self {
		// Create the cache of the ancestors of sandbox owners.
		let time_to_live = arg.config.scheduler.owner_ancestors_time_to_live;
		let owner_ancestors = (!time_to_live.is_zero()).then(|| {
			moka::future::Cache::builder()
				.max_capacity(OWNER_ANCESTORS_CAPACITY)
				.time_to_live(time_to_live)
				.build()
		});

		// Create the task handles and the scheduler cache.
		let runner_syncs = moka::future::Cache::new(RUNNER_SYNCS_CAPACITY);
		let scheduler_cache_task = Mutex::new(None);
		let schedulers = tangram_server_service::discovery::Cache::default();
		let task = Mutex::new(None);

		// Create the state.
		let state = State {
			ended: Mutex::new(Vec::new()),
			owner_ancestors,
			runner_syncs,
			scheduler_cache_task,
			schedulers,
			task,
		};

		Self(Arc::new(state))
	}

	async fn spawn_scheduler_task(&self, server: &Server) -> tg::Result<Task<()>> {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let component = self.clone();
		let server = server.clone();
		let task = Task::spawn(|stopper| async move {
			let restart_delay = server.config.scheduler.restart_delay;
			let start = || Scheduler::start(&component, &server, stopper.clone());
			Self::scheduler_task(start, &stopper, restart_delay, sender).await;
		});
		receiver
			.await
			.map_err(|error| tg::error!(!error, "the scheduler stopped during startup"))??;

		Ok(task)
	}

	fn spawn_scheduler_cache_task(&self, server: &Server) -> Task<()> {
		let poll_interval = server.config.scheduler.cache.poll_interval;
		let component = self.clone();
		let server = server.clone();
		Task::spawn(move |stopper| async move {
			component
				.schedulers
				.task(&server, poll_interval, stopper)
				.await;
		})
	}

	fn scheduler_id(
		config: &tangram_server_core::config::Scheduler,
	) -> tg::Result<tg::scheduler::Id> {
		let id = match &config.id {
			Some(id) => id.clone(),
			None => SINGLE_SERVER_ID
				.parse()
				.map_err(|error| tg::error!(!error, "failed to parse the scheduler ID"))?,
		};

		Ok(id)
	}

	async fn register_scheduler(server: &Server) -> tg::Result<()> {
		if !server
			.config
			.roles
			.contains(&tangram_server_core::config::Role::Scheduler)
		{
			return Ok(());
		}
		let id = Self::scheduler_id(&server.config.scheduler)?;
		let scheduler = tangram_index::scheduler::Scheduler::new(id);
		let arg = tangram_index::scheduler::put::Arg { scheduler };
		server
			.index
			.put_scheduler(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to register the scheduler"))?;

		Ok(())
	}

	/// Ask the scheduler that a deleted runner belongs to to declare the runner dead and end its boots. A runner that never connected belongs to no scheduler and has no boots.
	pub(crate) async fn delete_runner(
		&self,
		session: &Session,
		runner: &tg::runner::Id,
	) -> tg::Result<()> {
		let Some(scheduler) = session
			.server
			.index
			.try_get_runner_scheduler(runner)
			.await?
			.and_then(|runner| runner.scheduler)
		else {
			return Ok(());
		};
		let request = tangram_server_scheduler_core::DeleteRunnerRequestArg {
			runner: runner.clone(),
		};
		self.send_scheduler_request_to(session, &scheduler, RequestArg::DeleteRunner(request))
			.boxed()
			.await??
			.try_unwrap_delete_runner()
			.map_err(|_| tg::error!("expected a delete runner response"))?;

		Ok(())
	}

	pub(crate) async fn destroy_stopped_runner_sandbox(
		&self,
		session: &Session,
		runner: &tg::runner::Id,
		sandbox: &tg::sandbox::Id,
		error: Option<tg::error::Data>,
	) -> tg::Result<()> {
		// Send the request to the scheduler that the runner belongs to.
		let scheduler = session
			.server
			.index
			.try_get_runner_scheduler(runner)
			.await?
			.and_then(|runner| runner.scheduler)
			.ok_or_else(|| tg::error!(%runner, "the runner has no scheduler"))?;
		let request = DestroyRunnerSandboxRequestArg {
			error,
			runner: runner.clone(),
			sandbox: sandbox.clone(),
		};
		let response = self
			.send_scheduler_request_to(
				session,
				&scheduler,
				RequestArg::DestroyRunnerSandbox(request),
			)
			.boxed()
			.await?;
		response?
			.try_unwrap_destroy_runner_sandbox()
			.map_err(|_| tg::error!("expected a destroy runner sandbox response"))?;

		Ok(())
	}

	/// Add a parent to a sandbox whose boot a scheduler holds, and return the sandbox's capacity, or none if the scheduler does not hold the sandbox's boot.
	pub(crate) async fn add_sandbox_parent(
		&self,
		session: &Session,
		sandbox: &tg::sandbox::Id,
		parent: &tg::sandbox::Id,
		scheduler: &tg::scheduler::Id,
	) -> tg::Result<Option<tg::runner::Capacity>> {
		let request = RequestArg::AddSandboxParent(AddSandboxParentRequestArg {
			parent: parent.clone(),
			sandbox: sandbox.clone(),
		});
		let response = self
			.send_scheduler_request_to(session, scheduler, request)
			.await
			.map_err(
				|source| tg::error!(!source, %sandbox, %scheduler, "failed to send the add sandbox parent request"),
			)?
			.map_err(
				|source| tg::error!(!source, %sandbox, %scheduler, "the add sandbox parent request failed"),
			)?;
		let output = response
			.try_unwrap_add_sandbox_parent()
			.map_err(|_| tg::error!("expected an add sandbox parent response"))?;

		Ok(output.capacity)
	}

	pub(crate) async fn dequeue_sandbox(
		&self,
		session: &Session,
		sandbox: &tg::sandbox::Id,
		scheduler: &tg::scheduler::Id,
	) -> tg::Result<bool> {
		let request = RequestArg::DequeueSandbox(DequeueSandboxRequestArg {
			sandbox: sandbox.clone(),
		});
		let response = self
			.send_scheduler_request_to(session, scheduler, request)
			.await
			.map_err(
				|source| tg::error!(!source, %sandbox, %scheduler, "failed to send the dequeue sandbox request"),
			)?
			.map_err(
				|source| tg::error!(!source, %sandbox, %scheduler, "the dequeue sandbox request failed"),
			)?;
		let output = response
			.try_unwrap_dequeue_sandbox()
			.map_err(|_| tg::error!("expected a dequeue sandbox response"))?;

		Ok(output.dequeued)
	}

	/// Get a sandbox owner and its ancestors, which this server remembers for a configured time, so that enqueueing a sandbox does not read the index.
	pub(crate) async fn get_owner_ancestors(
		&self,
		session: &Session,
		owner: &tg::Principal,
	) -> tg::Result<Vec<tg::Id>> {
		let Some(owner) = owner.to_id() else {
			return Ok(Vec::new());
		};
		let Some(cache) = &self.owner_ancestors else {
			return Self::get_owner_ancestors_inner(session, &owner).await;
		};
		let ancestors = cache
			.try_get_with_by_ref(&owner, Self::get_owner_ancestors_inner(session, &owner))
			.await
			.map_err(|error| (*error).clone())?;

		Ok(ancestors)
	}

	async fn get_owner_ancestors_inner(
		session: &Session,
		owner: &tg::Id,
	) -> tg::Result<Vec<tg::Id>> {
		let mut ancestors = session
			.server
			.index
			.try_get_ancestors(owner)
			.await
			.map_err(|error| tg::error!(!error, %owner, "failed to get the owner's ancestors"))?;

		// Wait for the index to have an owner that was just created, and then get its ancestors again.
		if ancestors.is_none() {
			session.wait_for_database_index_writes().await?;
			ancestors = session
				.server
				.index
				.try_get_ancestors(owner)
				.await
				.map_err(
					|error| tg::error!(!error, %owner, "failed to get the owner's ancestors"),
				)?;
		}
		let ancestors = ancestors.ok_or_else(|| tg::error!(%owner, "failed to find the owner"))?;

		Ok(ancestors)
	}

	async fn get_runner_sync(
		&self,
		session: &Session,
		runner: &tg::runner::Id,
	) -> tg::Result<tg::sync::Key> {
		let nonce = self
			.runner_syncs
			.try_get_with_by_ref(runner, async {
				let record = session
					.server
					.index
					.try_get_runner_scheduler(runner)
					.await?
					.ok_or_else(|| tg::error!(%runner, "failed to find the runner"))?;
				Ok::<_, tg::Error>(record.sync)
			})
			.await
			.map_err(|error| (*error).clone())?;
		let key = tg::sync::Key {
			nonce,
			principal: tg::Principal::Runner(runner.clone()),
		};
		Ok(key)
	}

	/// Enqueue a sandbox with a scheduler that accepts its host. Sandboxes with a parent bypass the queue capacity limit. When every accepting scheduler's queue is full, other sandboxes wait for room or fail according to `wait`.
	#[tracing::instrument(name = "sandbox.enqueue", level = "debug", skip_all, fields(sandbox = %request.sandbox), err(level = "debug"))]
	pub(crate) async fn try_enqueue_sandbox(
		&self,
		session: &Session,
		request: EnqueueSandboxRequestArg,
		wait: EnqueueWait,
	) -> tg::Result<EnqueueOutput> {
		tracing::info!(sandbox = %request.sandbox, "enqueueing the sandbox");
		let sandbox = request.sandbox.clone();

		// Make one attempt when the caller does not wait for room in a full queue.
		let stopper = match wait {
			EnqueueWait::Fail => {
				return match self.try_enqueue_sandbox_once(session, request).await? {
					EnqueueAttemptOutput::Declined => Ok(EnqueueOutput::Declined),
					EnqueueAttemptOutput::Enqueued(scheduler) => {
						Ok(EnqueueOutput::Enqueued(scheduler))
					},
					EnqueueAttemptOutput::Full => {
						Err(tg::error!(%sandbox, "the scheduler queue is full"))
					},
				};
			},
			EnqueueWait::Wait(stopper) => stopper,
		};

		// Ask again after a backoff for as long as the queues are full.
		let retry = session.server.config.scheduler.request.retry.clone().into();
		let max_retries = u64::try_from(usize::MAX).unwrap_or(u64::MAX);
		let retry = tangram_futures::retry::Options {
			max_retries,
			..retry
		};
		let mut backoff = std::pin::pin!(tangram_futures::retry::stream(retry));
		loop {
			let wait_cancel = async {
				match &stopper {
					Some(stopper) => stopper.wait().await,
					None => futures::future::pending().await,
				}
			};
			let wait_session = async {
				match &session.context.stopper {
					Some(stopper) => stopper.wait().await,
					None => futures::future::pending().await,
				}
			};
			tokio::select! {
				biased;
				() = wait_cancel => return Ok(EnqueueOutput::Cancelled),
				() = wait_session => {
					return Err(tg::error!(
						code = tg::error::Code::Cancellation,
						%sandbox,
						"the enqueue was cancelled"
					));
				},
				_ = backoff.next() => {},
			}
			let output = self
				.try_enqueue_sandbox_once(session, request.clone())
				.await?;
			match output {
				EnqueueAttemptOutput::Declined => return Ok(EnqueueOutput::Declined),
				EnqueueAttemptOutput::Enqueued(scheduler) => {
					return Ok(EnqueueOutput::Enqueued(scheduler));
				},
				EnqueueAttemptOutput::Full => {
					tracing::debug!(%sandbox, "waiting for room in the scheduler queue");
				},
			}
		}
	}

	/// Ask the schedulers to enqueue a sandbox once.
	async fn try_enqueue_sandbox_once(
		&self,
		session: &Session,
		request: EnqueueSandboxRequestArg,
	) -> tg::Result<EnqueueAttemptOutput> {
		let sandbox = request.sandbox.clone();

		// Send a sandbox with a parent to its parent's scheduler, and a start of a stopped sandbox to its runner's scheduler.
		let pinned = if let Some(parent) = &request.parent {
			let scheduler = request.scheduler.clone().ok_or_else(
				|| tg::error!(%parent, "missing the scheduler for the parent sandbox"),
			)?;
			Some(scheduler)
		} else {
			request.scheduler.clone()
		};
		let arg = RequestArg::EnqueueSandbox(request);
		if let Some(scheduler) = pinned {
			let output = self
				.send_scheduler_request_to(session, &scheduler, arg)
				.boxed()
				.await??
				.try_unwrap_enqueue_sandbox()
				.map_err(|_| tg::error!("expected an enqueue sandbox response"))?;
			let output =
				Self::try_enqueue_sandbox_output(session, &sandbox, scheduler, output).await;
			return Ok(output);
		}

		// Get the schedulers, beginning with a random one.
		let mut schedulers = self.schedulers.available();
		if schedulers.is_empty() {
			self.schedulers.refresh(&session.server).await?;
			schedulers = self.schedulers.available();
		}
		if schedulers.is_empty() {
			return Err(tg::error!("no schedulers are available"));
		}
		let len = u64::try_from(schedulers.len()).unwrap();
		let start = usize::try_from(tangram_server_service::discovery::start() % len).unwrap();
		schedulers.rotate_left(start);

		// Only an explicit decline or a full queue authorizes another placement.
		let retry = session.server.config.scheduler.request.retry.clone().into();
		let mut retries = tangram_futures::retry::Retries::new(retry);
		let mut answered = false;
		let mut full = false;
		for scheduler in schedulers {
			let target =
				tangram_server_service::discovery::Target::Candidate(scheduler.clone(), || None);
			let output = self
				.send_scheduler_request_with_retries(session, target, arg.clone(), &mut retries)
				.boxed()
				.await?;
			let Some(output) = output else {
				tracing::info!(%sandbox, %scheduler, "the scheduler is unavailable");
				continue;
			};
			answered = true;
			let output = output?
				.try_unwrap_enqueue_sandbox()
				.map_err(|_| tg::error!("expected an enqueue sandbox response"))?;
			let output =
				Self::try_enqueue_sandbox_output(session, &sandbox, scheduler, output).await;
			match output {
				EnqueueAttemptOutput::Declined => {},
				EnqueueAttemptOutput::Enqueued(_) => return Ok(output),
				EnqueueAttemptOutput::Full => {
					full = true;
				},
			}
		}
		if !answered {
			return Err(tg::error!(%sandbox, "no scheduler is available"));
		}
		let output = if full {
			EnqueueAttemptOutput::Full
		} else {
			EnqueueAttemptOutput::Declined
		};

		Ok(output)
	}

	/// Get the outcome of a scheduler's answer to an enqueue.
	async fn try_enqueue_sandbox_output(
		session: &Session,
		sandbox: &tg::sandbox::Id,
		scheduler: tg::scheduler::Id,
		output: EnqueueSandboxResponseOutput,
	) -> EnqueueAttemptOutput {
		match output {
			EnqueueSandboxResponseOutput::Enqueued => {
				tracing::info!(%sandbox, %scheduler, "enqueued the sandbox");
				tangram_server_core::checkpoint!(session.server, "scheduler.sandbox.enqueued", sandbox = %sandbox)
					.await;
				EnqueueAttemptOutput::Enqueued(scheduler)
			},
			EnqueueSandboxResponseOutput::Full => {
				tracing::info!(%sandbox, %scheduler, "the scheduler queue is full");
				EnqueueAttemptOutput::Full
			},
			EnqueueSandboxResponseOutput::Superseded => {
				tracing::info!(%sandbox, %scheduler, "the sandbox is no longer stopped at the boot before the start");
				EnqueueAttemptOutput::Declined
			},
			EnqueueSandboxResponseOutput::Unplaceable => {
				tracing::info!(%sandbox, %scheduler, "the scheduler declined the sandbox");
				EnqueueAttemptOutput::Declined
			},
		}
	}

	async fn scheduler_task<F>(
		mut start: impl FnMut() -> F,
		stopper: &Stopper,
		restart_delay: Duration,
		ready: tokio::sync::oneshot::Sender<tg::Result<()>>,
	) where
		F: Future<Output = tg::Result<Owned>>,
	{
		// Report the first startup result to the server.
		let mut owned = match start().await {
			Ok(owned) => owned,
			Err(error) => {
				ready.send(Err(error)).ok();
				return;
			},
		};
		ready.send(Ok(())).ok();

		// Retry later failures until the server stops, including during recovery.
		while let Err(error) = Self::wait_for_scheduler(owned, stopper).await {
			tracing::error!(error = %error.trace(), "the scheduler task failed");
			owned = loop {
				let result = tokio::select! {
					biased;
					() = stopper.wait() => return,
					result = async {
						tokio::time::sleep(restart_delay).await;
						start().await
					} => result,
				};
				match result {
					Ok(owned) => break owned,
					Err(error) => {
						tracing::error!(error = %error.trace(), "failed to restart the scheduler");
					},
				}
			};
		}
	}

	async fn wait_for_scheduler(owned: Owned, stopper: &Stopper) -> tg::Result<()> {
		let Owned {
			available,
			request,
			task,
		} = owned;

		// Wait for the scheduler to fail or for the stop.
		let result = tokio::select! {
			result = task.wait() => match result {
				Ok(Ok(())) if stopper.stopped() => Ok(()),
				result => Err(Self::scheduler_error(result)),
			},
			result = request.wait() => Err(Self::scheduler_error(result)),
		};

		// Stop accepting requests, so that callers fail over or retry until the scheduler restarts.
		available.store(false, Ordering::SeqCst);

		result
	}

	fn scheduler_error(result: Result<tg::Result<()>, tokio::task::JoinError>) -> tg::Error {
		match result {
			Ok(Ok(())) => tg::error!("the scheduler stopped"),
			Ok(Err(error)) => error,
			Err(error) => tg::error!(!error, "the scheduler task panicked"),
		}
	}
}

impl Scheduler {
	async fn start(component: &Component, server: &Server, stopper: Stopper) -> tg::Result<Owned> {
		// Create the config.
		let config = &server.config.scheduler;
		let id = Component::scheduler_id(config)?;
		let request_config = config.request.clone();
		let config = Config {
			default_capacity: config.default_capacity(),
			hosts: config.hosts.clone(),
			max_offer_failures: config.offers.max_failures,
			max_offers: config.offers.max_pending,
			max_offers_per_runner: config.offers.max_pending_per_runner,
			offer_retry: config.offers.retry.clone().into(),
			offer_timeout: config.offers.timeout,
			queue_capacity: config.queue_capacity,
			runner_time_to_live: config.runner_time_to_live,
			unplaceable_timeout: config.unplaceable_timeout,
		};

		// Subscribe to the scheduler's requests and notifications before starting, so that no message sent after the start is lost.
		let endpoint = tangram_server_service::discovery::Endpoint::<request::Kind>::subscribe(
			&component.schedulers,
			server,
			&id,
			request_config.timeout,
			request_config.response_time_to_live,
			request_config.retry.clone().into(),
		)
		.await?;
		let notifications = server
			.messenger
			.subscribe::<Notification>(scheduler_notification_subject(&id))
			.await
			.map_err(|source| {
				tg::error!(
					!source,
					"failed to subscribe to the scheduler notifications"
				)
			})?
			.boxed();

		// Create the scheduler.
		let (holder_sender, holder_receiver) = tokio::sync::mpsc::unbounded_channel();
		let scheduler = Self {
			component: component.clone(),
			config,
			holder_sender,
			id,
			sender: endpoint.sender(),
			server: server.clone(),
		};

		if let Err(error) = component.schedulers.refresh(server).await {
			tracing::error!(error = %error.trace(), "failed to refresh the scheduler cache");
		}

		let mut state = SchedulerState::new();

		// Remember the boots that the end of the previous run ended, if the scheduler is not durable.
		let ended = std::mem::take(&mut *component.ended.lock().unwrap());
		for message in ended {
			state.handle_sandbox_holder_message(&scheduler, message);
		}

		// Recover the accepted requests before handling messages.
		scheduler.recover(&mut state).await?;

		// Spawn the request task, which sends the accepted requests to the scheduling task through a bounded channel.
		let available = Arc::new(AtomicBool::new(true));
		let (request_sender, request_receiver) =
			tokio::sync::mpsc::channel(request_config.channel_capacity);
		let request = Task::spawn({
			let handler = request::Handler {
				available: available.clone(),
				sender: request_sender,
			};
			let server = server.clone();
			move |stopper| async move {
				endpoint
					.run(&server, handler, request_config.concurrency, stopper)
					.boxed()
					.await
			}
		});

		// Spawn the scheduling task.
		let task = Task::spawn(move |_| async move {
			scheduler
				.message_handler_task(
					state,
					notifications,
					request_receiver,
					holder_receiver,
					stopper,
				)
				.await
		});

		let owned = Owned {
			available,
			request,
			task,
		};

		Ok(owned)
	}

	async fn message_handler_task(
		&self,
		mut state: SchedulerState,
		mut notifications: NotificationStream,
		mut requests: tokio::sync::mpsc::Receiver<request::Request>,
		mut holder_messages: tokio::sync::mpsc::UnboundedReceiver<HolderMessage>,
		stopper: Stopper,
	) -> tg::Result<()> {
		let mut cleaner_interval = self.server.clock.interval(self.config.runner_time_to_live);
		cleaner_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		loop {
			let event = tokio::select! {
				biased;
				() = stopper.wait() => {
					if *self.server.shutdown.borrow() == Some(tangram_server_core::Shutdown::Graceful) {
						self.cancel_queued_sandboxes(&mut state).await?;
					}
					return Ok(());
				},
				result = self.next_event(&mut state, &mut notifications, &mut requests, &mut holder_messages, &mut cleaner_interval) => result?,
			};
			match event {
				Event::CleanerTick => {
					self.handle_cleaner_tick(&mut state);
				},
				Event::HolderMessage(message) => {
					state.handle_sandbox_holder_message(self, message);
				},
				Event::Notification(notification) => {
					self.handle_notification(&mut state, notification);
				},
				Event::Operation(operation) => {
					self.handle_operation(&mut state, operation);
				},
				Event::Request(request) => {
					self.handle_request(&mut state, request);
				},
				Event::Schedule => {
					state.schedule_one(self);
				},
			}
		}
	}

	async fn cancel_queued_sandboxes(&self, state: &mut SchedulerState) -> tg::Result<()> {
		// Only cancel boots the scheduler still holds. A runner may have accepted an unanswered offer.
		let ids = state
			.sandboxes
			.entries
			.iter()
			.filter(|(id, entry)| {
				matches!(entry.state, sandbox::State::Queued) && !state.is_recovering(id)
			})
			.map(|(id, _)| id.clone())
			.collect::<Vec<_>>();
		let error = tg::error!(
			code = tg::error::Code::Cancellation,
			"the server is shutting down"
		);
		let mut writes = ids
			.iter()
			.map(|id| state.discard_sandbox(self, id, &error).write)
			.collect::<FuturesUnordered<_>>();
		while let Some(result) = writes.next().await {
			result?;
		}

		Ok(())
	}

	async fn next_event(
		&self,
		state: &mut SchedulerState,
		notifications: &mut NotificationStream,
		requests: &mut tokio::sync::mpsc::Receiver<request::Request>,
		holder_messages: &mut tokio::sync::mpsc::UnboundedReceiver<HolderMessage>,
		cleaner_interval: &mut tangram_server_core::clock::Interval,
	) -> tg::Result<Event> {
		let event = tokio::select! {
			_ = cleaner_interval.tick() => Event::CleanerTick,
			Some(message) = holder_messages.recv() => Event::HolderMessage(message),
			result = Self::receive_notification(notifications) => Event::Notification(result?),
			request = requests.recv() => Event::Request(request.ok_or_else(|| tg::error!("the scheduler request task stopped"))?),
			operation = state.operations.next(), if !state.operations.is_empty() => Event::Operation(operation.unwrap()),
			() = tokio::task::yield_now(), if state.can_schedule(self) => Event::Schedule,
		};

		Ok(event)
	}

	async fn receive_notification(
		notifications: &mut NotificationStream,
	) -> tg::Result<Notification> {
		let message = notifications
			.try_next()
			.await
			.map_err(|error| tg::error!(!error, "failed to receive a scheduler notification"))?
			.ok_or_else(|| tg::error!("the scheduler notification stream ended"))?;

		Ok(message.payload)
	}

	fn handle_notification(&self, state: &mut SchedulerState, notification: Notification) {
		match notification {
			Notification::BorrowableCapacity(notification) => {
				state.handle_borrowable_capacity(self, notification);
			},
			Notification::Heartbeat(notification) => {
				if state.handle_heartbeat(&notification, self.server.clock.instant()) {
					self.publish_runner_heartbeat_ack(state, &notification);
				}
			},
		}
	}

	fn handle_request(&self, state: &mut SchedulerState, request: request::Request) {
		let id = request.id;
		match request.arg {
			RequestArg::AddRunner(request) => {
				state.handle_add_runner_request(self, id, request);
			},
			RequestArg::AddSandboxParent(request) => {
				let output = state.add_sandbox_parent(self, &request);
				let response =
					request::Response::new(id, Ok(ResponseOutput::AddSandboxParent(output)));
				self.send_response(response);
			},
			RequestArg::DeleteRunner(request) => {
				state.handle_delete_runner_request(self, id, &request);
			},
			RequestArg::DequeueSandbox(request) => {
				if let Some(output) = state.dequeue_sandbox(self, id.clone(), request) {
					self.send_dequeue_sandbox_response(id, output);
				}
			},
			RequestArg::DestroyRunnerSandbox(request) => {
				state.handle_destroy_runner_sandbox_request(self, id, request);
			},
			RequestArg::EnqueueSandbox(request) => {
				state.handle_enqueue_sandbox_request(self, Some(id), request, false);
			},
			RequestArg::FinishRunnerProcesses(request) => {
				state.handle_finish_runner_processes_request(self, id, request);
			},
			RequestArg::RecordRunnerSandboxDestruction(request) => {
				state.handle_record_runner_sandbox_destruction_request(self, id, request);
			},
			RequestArg::RemoveRunner(request) => {
				state.handle_remove_runner_request(self, Some(id), request);
			},
			RequestArg::RunnerBootEnded(request) => {
				state.handle_runner_boot_ended_request(self, id, request);
			},
			RequestArg::RunnerSandboxCreated(request) => {
				state.handle_runner_sandbox_created_request(self, id, request);
			},
		}
	}

	fn handle_operation(&self, state: &mut SchedulerState, operation: Operation) {
		match operation {
			Operation::AddRunner {
				connection,
				id,
				result,
			} => {
				// Apply the connection only if it was added and is still the runner's current connection.
				let current = state
					.runners
					.entries
					.get(&connection.runner)
					.is_some_and(|runner| runner.connection == connection.number);
				let result = match result {
					Ok(output) => {
						let response = output.output.clone();
						if current {
							state.apply_runner_connection(self, connection, output);
						}
						Ok(response)
					},
					Err(error) => {
						state.fail_runner_connection(&connection.runner, connection.number);
						Err(error)
					},
				};
				let result = result.map(ResponseOutput::AddRunner);
				let response = request::Response::new(id, result);
				self.send_response(response);
			},
			Operation::Checkpoint => {},
			Operation::DeleteRunner { id, result } => {
				let result = result.map(|()| {
					ResponseOutput::DeleteRunner(
						tangram_server_scheduler_core::DeleteRunnerResponseOutput {},
					)
				});
				let response = request::Response::new(id, result);
				self.send_response(response);
			},
			Operation::DestroyingSandboxes { runner, sandboxes } => {
				for (sandbox, error) in sandboxes {
					state.remove_destroying_sandbox(self, sandbox, runner.clone(), error);
				}
			},
			Operation::DestroySandbox { destroy, result } => {
				state.handle_destroy_sandbox(self, destroy, result);
			},
			Operation::Finished { context, result } => {
				if let Err(error) = result {
					tracing::error!(error = %error.trace(), "{context}");
				}
			},
			Operation::FinishRunnerProcesses { id, result } => {
				let result = result.map(ResponseOutput::FinishRunnerProcesses);
				let response = request::Response::new(id, result);
				self.send_response(response);
			},
			Operation::IndexTerminalSandboxes { sandboxes } => {
				state.handle_index_terminal_sandboxes(self, sandboxes);
			},
			Operation::OfferBoot {
				outcome,
				placement,
				sandbox,
			} => {
				state.handle_offer_outcome(self, &sandbox, &placement, outcome);
			},
			Operation::PersistSandbox { result, sandbox } => {
				if let Err(error) = &result
					&& let Some(entry) = state.sandboxes.entries.get_mut(&sandbox)
					&& entry.boot == 0
				{
					entry.enqueue_error = Some(error.clone());
				}
				let ids = state.sandboxes.enqueues.remove(&sandbox).unwrap();
				self.send_enqueue_responses(ids, result);
			},
			Operation::RecordRunnerSandboxDestruction { id, result } => {
				let result = result.map(ResponseOutput::RecordRunnerSandboxDestruction);
				let response = request::Response::new(id, result);
				self.send_response(response);
			},
			Operation::Recovered { statuses } => {
				state.handle_recovered(self, statuses);
			},
			Operation::RecoveryExpired => {
				state.handle_recovery_expired(self);
			},
			Operation::RemoveDestroyingSandbox {
				error,
				result,
				runner,
				sandbox,
			} => {
				state.handle_remove_destroying_sandbox(self, sandbox, runner, error, result);
			},
			Operation::RemoveRunner { id, result } => {
				if let Some(id) = id {
					let result = result.map(ResponseOutput::RemoveRunner);
					let response = request::Response::new(id, result);
					self.send_response(response);
				} else if let Err(error) = result {
					tracing::error!(error = %error.trace(), "failed to remove the expired runner");
				}
			},
			Operation::ReserveSandbox {
				ids,
				request,
				result,
			} => {
				state.handle_reserve_sandbox(self, ids, request, result);
			},
			Operation::RetryBootOffer { offer, sandbox } => {
				state.handle_retry_boot_offer(self, &sandbox, &offer);
			},
			Operation::RetrySandbox { sandbox } => {
				state.handle_retry_sandbox(self, &sandbox);
			},
			Operation::RunnerBootEnded { id, result } => {
				let result = result.map(ResponseOutput::RunnerBootEnded);
				let response = request::Response::new(id, result);
				self.send_response(response);
			},
			Operation::ServeSandboxHolder { result, sandbox } => {
				state.handle_serve_sandbox_holder_completion(&sandbox, result);
			},
			Operation::WriteTerminalSandbox {
				boot,
				sandbox,
				written,
			} => {
				state.handle_write_terminal_sandbox(self, sandbox, boot, written);
			},
		}
	}

	fn handle_cleaner_tick(&self, state: &mut SchedulerState) {
		state.prune_sandbox_holders();
		let now = self.server.clock.instant();
		state
			.sandboxes
			.ended
			.rotate(now, self.config.runner_time_to_live);
		let expired = state.runners.expired(now, self.config.runner_time_to_live);
		for (runner, connection) in expired {
			tracing::warn!(%runner, connection, time_to_live_ms = self.config.runner_time_to_live.as_millis(), "the runner heartbeat expired");
			let request = RemoveRunnerRequestArg { connection, runner };
			state.handle_remove_runner_request(self, None, request);
		}
	}

	fn publish_sandbox_discarded(
		&self,
		state: &mut SchedulerState,
		discarded: sandbox::DiscardedSandbox,
	) {
		let subject = tangram_server_sandbox_common::control::discarded_subject(&discarded.sandbox);
		let notification = tangram_server_sandbox_common::control::Discarded {
			error: discarded.error,
		};
		let server = self.server.clone();
		state.operations.push(
			async move {
				// Wait for the write of the failure, and then wake the callers.
				let request = discarded.request;
				let result = discarded.write.await;
				if let Err(error) = result {
					tracing::error!(error = %error.trace(), sandbox = %request.sandbox, "failed to record the discarded sandbox");
				}
				let result = server
					.messenger
					.publish(subject, tangram_messenger::payload::Json(notification))
					.await
					.map_err(|source| {
						tg::error!(
							!source,
							"failed to publish the sandbox discard notification"
						)
					});
				Operation::Finished {
					context: "failed to publish the sandbox discard notification",
					result,
				}
			}
			.boxed(),
		);
	}

	fn send_dequeue_sandbox_response(&self, id: String, output: DequeueSandboxResponseOutput) {
		let response = request::Response::new(id, Ok(ResponseOutput::DequeueSandbox(output)));
		self.send_response(response);
	}

	fn publish_runner_heartbeat_ack(
		&self,
		state: &mut SchedulerState,
		notification: &HeartbeatNotification,
	) {
		let subject = runner_heartbeat_subject(&self.id, &notification.runner);
		// Only an answer processed by the scheduler releases the reservation.
		// The relay receiving the answer is insufficient if it disappears before delivery.
		let offers = state.runners.entries[&notification.runner]
			.reservations
			.keys()
			.filter_map(|id| {
				let sandbox::State::Offered { offer, .. } = &state.sandboxes.entries.get(id)?.state
				else {
					return None;
				};
				Some(offer.clone())
			})
			.collect();
		let acknowledgement = HeartbeatAcknowledgement {
			offers,
			connection: notification.connection,
			heartbeat_index: notification.heartbeat_index,
		};
		let server = self.server.clone();
		state.operations.push(
			async move {
				let result = server
					.messenger
					.publish(subject, acknowledgement)
					.await
					.map_err(|source| {
						tg::error!(!source, "failed to acknowledge the runner heartbeat")
					});
				Operation::Finished {
					context: "failed to acknowledge the runner heartbeat",
					result,
				}
			}
			.boxed(),
		);
	}

	fn send_response(&self, response: request::Response) {
		self.sender.send_now(response);
	}
}

impl std::ops::Deref for Component {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl tangram_server_core::Component for Component {
	fn start<'a>(&'a self, server: &'a Server) -> BoxFuture<'a, tg::Result<()>> {
		async move {
			// Spawn the scheduler cache task.
			let task = self.spawn_scheduler_cache_task(server);
			self.scheduler_cache_task.lock().unwrap().replace(task);

			// Register the scheduler as unavailable until it recovers.
			Self::register_scheduler(server).await?;

			if !server
				.config
				.roles
				.contains(&tangram_server_core::config::Role::Scheduler)
			{
				return Ok(());
			}

			// End what the previous run left if the scheduler does not recover its requests.
			if !server.config.scheduler.durable {
				let ended = self.end_boots(server).await?;
				*self.ended.lock().unwrap() = ended;
			}

			// Wait for the scheduler to load its saved state before starting the HTTP listeners and runner.
			let task = self.spawn_scheduler_task(server).await?;
			self.task.lock().unwrap().replace(task);

			Ok(())
		}
		.boxed()
	}

	fn stop<'a>(&'a self, _server: &'a Server) -> BoxFuture<'a, ()> {
		async move {
			// Stop the scheduler task.
			let task = self.task.lock().unwrap().take();
			if let Some(task) = task {
				task.stop();
				let result = task.wait().await;
				if let Err(error) = result
					&& !error.is_cancelled()
				{
					tracing::error!(?error, "the scheduler task panicked");
				}
				tracing::trace!("scheduler task");
			}

			// Stop the scheduler cache task.
			let task = self.scheduler_cache_task.lock().unwrap().take();
			if let Some(task) = task {
				task.stop();
				let result = task.wait().await;
				if let Err(error) = result
					&& !error.is_cancelled()
				{
					tracing::error!(?error, "the scheduler cache task panicked");
				}
			}
		}
		.boxed()
	}

	fn abort(&self) {
		let task = self.task.lock().unwrap().take();
		if let Some(task) = task {
			task.abort();
		}
		let task = self.scheduler_cache_task.lock().unwrap().take();
		if let Some(task) = task {
			task.abort();
		}
	}
}

impl tangram_server_core::scheduler::Component for Component {
	fn add_sandbox_parent<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		sandbox: &'a tg::sandbox::Id,
		parent: &'a tg::sandbox::Id,
		scheduler: &'a tg::scheduler::Id,
	) -> BoxFuture<'a, tg::Result<Option<tg::runner::Capacity>>> {
		self.add_sandbox_parent(session, sandbox, parent, scheduler)
			.boxed()
	}

	fn destroy_stopped_runner_sandbox<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		runner: &'a tg::runner::Id,
		sandbox: &'a tg::sandbox::Id,
		error: Option<tg::error::Data>,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.destroy_stopped_runner_sandbox(session, runner, sandbox, error)
			.boxed()
	}

	fn delete_runner<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		runner: &'a tg::runner::Id,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.delete_runner(session, runner).boxed()
	}

	fn dequeue_sandbox<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		sandbox: &'a tg::sandbox::Id,
		scheduler: &'a tg::scheduler::Id,
	) -> BoxFuture<'a, tg::Result<bool>> {
		self.dequeue_sandbox(session, sandbox, scheduler).boxed()
	}

	fn get_owner_ancestors<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		owner: &'a tg::Principal,
	) -> BoxFuture<'a, tg::Result<Vec<tg::Id>>> {
		self.get_owner_ancestors(session, owner).boxed()
	}

	fn get_runner_sync<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
	) -> BoxFuture<'a, tg::Result<tg::sync::Key>> {
		self.get_runner_sync(session, runner).boxed()
	}

	fn select_scheduler<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
	) -> BoxFuture<'a, tg::Result<tg::scheduler::Id>> {
		self.select_scheduler(session).boxed()
	}

	fn send_scheduler_request<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: RequestArg,
	) -> BoxFuture<'a, tg::Result<(tg::scheduler::Id, tg::Result<ResponseOutput>)>> {
		self.send_scheduler_request(session, arg).boxed()
	}

	fn send_scheduler_request_to<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		scheduler: &'a tg::scheduler::Id,
		arg: RequestArg,
	) -> BoxFuture<'a, tg::Result<tg::Result<ResponseOutput>>> {
		self.send_scheduler_request_to(session, scheduler, arg)
			.boxed()
	}

	fn try_enqueue_sandbox<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		request: EnqueueSandboxRequestArg,
		wait: EnqueueWait,
	) -> BoxFuture<'a, tg::Result<EnqueueOutput>> {
		self.try_enqueue_sandbox(session, request, wait).boxed()
	}
}
