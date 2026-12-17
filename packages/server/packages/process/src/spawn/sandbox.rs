use {
	super::local::Output,
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream::BoxStream},
	std::pin::pin,
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		scheduler::{EnqueueOutput, EnqueueWait},
	},
	tracing::Instrument as _,
};

/// The result of spawning a process in a new sandbox.
enum NewSandboxOutput {
	/// Waiting for room in a full scheduler queue was stopped before a scheduler accepted the sandbox.
	Cancelled,

	/// No scheduler accepts the sandbox's host.
	Declined,

	/// A scheduler enqueued the sandbox.
	Enqueued,

	/// This server's runner created the sandbox.
	Ready(tangram_server_runner_core::sandbox::ReadyEvent),
}

struct RunnerArg {
	authorizations: Vec<(tg::object::Id, tangram_server_core::verify::Output)>,
	process: tg::runner::control::Process,
}

impl Component {
	/// Spawn the process in a new or existing sandbox, returning `None` if no scheduler accepts the new sandbox's host or if waiting for a full queue is stopped.
	pub(super) async fn spawn_process_local_in_new_or_existing_sandbox(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		mut output: Option<Output>,
		mut scheduler_sender: Option<tokio::sync::oneshot::Sender<tg::scheduler::Id>>,
		events: Option<&tokio::sync::mpsc::UnboundedSender<super::Event>>,
		enqueue_stopper: Option<Stopper>,
	) -> tg::Result<Option<Output>> {
		let Some(process) = output.as_mut() else {
			return Ok(output);
		};
		if process.cached || process.data.status.is_finished() {
			return Ok(output);
		}

		match &arg.sandbox {
			Some(tg::Either::Left(_)) if process.allocation.is_some() => {
				let lease = tg::process::Lease::new();
				let NewSandboxOutput::Ready(ready_event) = self
					.spawn_process_local_in_new_sandbox(session, process, lease, arg.public, None)
					.await?
				else {
					return Err(tg::error!("expected the sandbox to be ready"));
				};
				let connected_event = ready_event
					.connected_event
					.ok_or_else(|| tg::error!("expected the process to be connected"))?;
				process.data.sandbox = Some(ready_event.sandbox);
				Self::spawn_process_apply_connected(session, process, connected_event).await?;
			},
			Some(tg::Either::Left(_)) => {
				let id = process
					.id
					.clone()
					.ok_or_else(|| tg::error!("the scheduled process has no id"))?;
				let lease = tg::process::Lease::new();
				let sandbox = process
					.data
					.sandbox
					.clone()
					.ok_or_else(|| tg::error!("the scheduled process has no sandbox"))?;
				let mut sandbox_connection_future = session
					.server
					.components
					.sandbox
					.subscribe_sandbox_connection(session, &sandbox)
					.await?;
				let output = self
					.spawn_process_local_in_new_sandbox(
						session,
						process,
						lease,
						arg.public,
						enqueue_stopper,
					)
					.await?;
				if matches!(
					output,
					NewSandboxOutput::Cancelled | NewSandboxOutput::Declined
				) {
					return Ok(None);
				}
				let now = session.server.clock.unix_timestamp();
				Self::cache_process_parent_permission(session, &id, now).await;
				if let Some(sender) = scheduler_sender.take() {
					let scheduler = process
						.scheduler
						.clone()
						.ok_or_else(|| tg::error!("missing the scheduler"))?;
					sender.send(scheduler).ok();
				}
				if let Some(events) = events {
					let event = super::CandidateEvent {
						lease,
						process: id.clone(),
					};
					events.send(super::Event::Candidate(event)).ok();
				}
				if arg.wait {
					self.wait_process_start(session, &id, &sandbox, &mut sandbox_connection_future)
						.await?;
				}
				process.lease = Some(lease);
			},
			Some(tg::Either::Right(_)) => {
				let connected_event = self
					.spawn_process_local_in_existing_sandbox(
						session,
						process,
						arg.location.as_ref(),
						arg.public,
					)
					.await?;
				Self::spawn_process_apply_connected(session, process, connected_event).await?;
			},
			None => return Err(tg::error!("expected the sandbox to be set")),
		}

		Ok(output)
	}

	async fn wait_process_start(
		&self,
		session: &Session,
		id: &tg::process::Id,
		sandbox: &tg::sandbox::Id,
		sandbox_connection_future: &mut tangram_server_core::sandbox::ConnectionFuture,
	) -> tg::Result<()> {
		// Watch the process's status, whose wakeups poll, so that a lost notification only delays the spawn.
		let wakeups = self
			.create_process_status_wakeup_stream(session, id, session.context.stopper.clone(), None)
			.await?;
		let started_future = self.wait_for_process_start_from_index(session, id, wakeups);
		let mut started_future = pin!(started_future);

		// The scheduler only governs startup until the sandbox connects.
		tokio::select! {
			result = started_future.as_mut() => return result,
			result = sandbox_connection_future.as_mut() => result?,
		}
		tangram_server_core::checkpoint!(session.server, "process.spawn.connection.wait", %sandbox)
			.await;
		let wakeups = session
			.server
			.components
			.sandbox
			.create_sandbox_status_wakeup_stream(session, sandbox, None, None)
			.await?;
		let mut status_stream = session
			.server
			.components
			.sandbox
			.create_sandbox_status_stream_local_with_wakeups(session, sandbox, None, Some(wakeups));
		let destroyed_future = async {
			while let Some(event) = status_stream.try_next().await? {
				if let tg::sandbox::status::Event::Status(status) = event {
					match status {
						tg::sandbox::Status::Destroyed | tg::sandbox::Status::Destroying => {
							return Err(tg::error!(%sandbox, "the sandbox was destroyed"));
						},
						tg::sandbox::Status::Stopped => {
							return Err(tg::error!(%sandbox, "the sandbox is not started"));
						},
						tg::sandbox::Status::Started
						| tg::sandbox::Status::Starting
						| tg::sandbox::Status::Stopping => {},
					}
				}
			}
			Err(tg::error!(%sandbox, "the sandbox status stream ended"))
		};
		let destroyed_future = pin!(destroyed_future);
		tokio::select! {
			result = started_future.as_mut() => result,
			result = destroyed_future => {
				let started = Self::try_get_process_start_from_index(session, id).await?;
				tangram_server_core::checkpoint!(session.server, "process.spawn.boot.ended", process = %id)
					.await;
				if started {
					return Ok(());
				}

				// Wait for pending writes before checking whether the process started before its sandbox's boot ended.
				session.wait_for_index_writes().await?;
				if Self::try_get_process_start_from_index(session, id).await? {
					return Ok(());
				}
				result
			},
		}
	}

	async fn wait_for_process_start_from_index(
		&self,
		session: &Session,
		id: &tg::process::Id,
		mut wakeups: BoxStream<'static, ()>,
	) -> tg::Result<()> {
		loop {
			tangram_server_core::checkpoint!(session.server, "process.spawn.start.index", process = %id)
				.await;
			if Self::try_get_process_start_from_index(session, id).await? {
				return Ok(());
			}
			if wakeups.next().await.is_none() {
				return Err(tg::error!("the process status wakeup stream ended"));
			}
		}
	}

	async fn try_get_process_start_from_index(
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<bool> {
		let process = session
			.server
			.index
			.try_get_process(id)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to get the process"))?;
		let started = process
			.and_then(|process| process.status)
			.is_some_and(|status| !status.is_queued());

		Ok(started)
	}

	async fn spawn_process_apply_connected(
		session: &Session,
		output: &mut Output,
		connected_event: tangram_server_runner_core::process::ConnectedEvent,
	) -> tg::Result<()> {
		let id = connected_event.process.node;
		output.lease = Some(connected_event.lease);

		let now = session.server.clock.unix_timestamp();
		Self::cache_process_parent_permission(session, &id, now).await;
		output.id = Some(id);

		Ok(())
	}

	async fn spawn_process_runner_arg(
		session: &Session,
		output: &Output,
		lease: tg::process::Lease,
	) -> tg::Result<RunnerArg> {
		// Verify the command without waiting for its objects to arrive.
		let objects = output.data.command.objects();
		let args = objects.iter().map(|object| {
			tangram_server_core::verify::Arg::object_read(object.clone())
				.search(false)
				.syncs(false)
		});
		let authorizations = session.verify_batch(args).boxed().await?;

		let authorizations = std::iter::zip(objects, authorizations)
			.map(|(object, authorization)| (object.node, authorization))
			.collect::<Vec<_>>();
		let command_permissions = authorizations
			.iter()
			.filter_map(|(object, authorization)| {
				let tg::authorization::permission::Set::Object(permissions) =
					authorization.permissions
				else {
					unreachable!()
				};
				(!permissions.is_empty()).then_some((object.clone(), permissions))
			})
			.collect();

		// Create the process for the runner.
		let data = output.data.clone();
		let id = output.id.clone();
		let options = data.command.options.clone();

		let parent = output.parent.clone();
		let token = output.process_token.clone();
		let process = tg::runner::control::Process {
			command_permissions,
			data,
			id,
			lease,
			leases: Vec::new(),
			link_parent: output.link_parent,
			open: Vec::new(),
			options,
			parent,
			token,
		};
		Ok(RunnerArg {
			authorizations,
			process,
		})
	}

	async fn cache_accepted_command_permissions(
		session: &Session,
		id: Option<&tg::process::Id>,
		sandbox: &tg::sandbox::Id,
		authorizations: Vec<(tg::object::Id, tangram_server_core::verify::Output)>,
	) {
		// Give the process access to its command while the index catches up.
		let Some(id) = id else {
			return;
		};
		let principal = tg::Principal::Process(id.clone());
		let sandbox = tg::Principal::Sandbox(sandbox.clone());
		for (object, authorization) in authorizations {
			let sandbox = object.is_artifact().then_some(&sandbox);
			for recipient in std::iter::once(&principal).chain(sandbox) {
				session
					.cache_sync_permissions_for(
						recipient,
						object.clone().into(),
						&authorization.syncs,
					)
					.await;
				if authorization.permissions.is_empty() {
					continue;
				}
				let permissions = authorization.permissions.iter().collect();
				session
					.cache_permissions_for(
						recipient,
						object.clone().into(),
						permissions,
						None,
						authorization.expires_at,
					)
					.await;
			}
		}
	}

	#[tracing::instrument(name = "process.spawn_existing", level = "debug", skip_all, fields(process = output.id.as_ref().map(ToString::to_string), sandbox = output.data.sandbox.as_ref().map(ToString::to_string)), err(level = "debug"))]
	async fn spawn_process_local_in_existing_sandbox(
		&self,
		session: &Session,
		output: &Output,
		location: Option<&tg::location::Arg>,
		public: bool,
	) -> tg::Result<tangram_server_runner_core::process::ConnectedEvent> {
		let lease = tg::process::Lease::new();
		let process = Self::spawn_process_runner_arg(session, output, lease).await?;
		let sandbox = output
			.data
			.sandbox
			.clone()
			.ok_or_else(|| tg::error!("the scheduled process has no sandbox"))?;

		// Send the request to the sandbox's holder in a task when the spawn created the process's ID, so that a dropped spawn does not leave the process queued.
		let component = self.clone();
		let id = output.id.clone();
		let location = location.cloned();
		let session = session.clone();
		let request = async move {
			component
				.spawn_process_local_in_existing_sandbox_request(
					&session,
					&sandbox,
					location.as_ref(),
					process,
					public,
					id.as_ref(),
				)
				.boxed()
				.await
		};
		let connected_event = if let Some(id) = output.id.clone() {
			let task = tokio::spawn(request.instrument(tracing::Span::current()));
			task.await
				.map_err(|error| tg::error!(!error, process = %id, "the spawn task panicked"))??
		} else {
			request.await?
		};

		Ok(connected_event)
	}

	async fn spawn_process_local_in_existing_sandbox_request(
		&self,
		session: &Session,
		sandbox: &tg::sandbox::Id,
		location: Option<&tg::location::Arg>,
		arg: RunnerArg,
		public: bool,
		id: Option<&tg::process::Id>,
	) -> tg::Result<tangram_server_runner_core::process::ConnectedEvent> {
		let RunnerArg {
			mut authorizations,
			process,
		} = arg;

		// Send the spawn with the public flag, so that the spawn's holder writes the public permission of a process whose ID the spawn created, and a runner that derives the process's ID carries it to the process's home.
		let queued = process.clone();
		let arg = tg::sandbox::control::SpawnProcessServerRequestArg {
			boot: None,
			process,
			public,
		};
		let request = tg::sandbox::control::ServerRequestArg::SpawnProcess(arg);
		let retry = session.server.config.control.request_retry.clone().into();
		let timeout = session.server.config.control.request_timeout;
		let options = tangram_server_core::control::Options { retry, timeout };
		// Spawn preparation has already checked sandbox access and the request origin.
		let response = if let Some(control) = session
			.server
			.components
			.runner
			.try_get_sandbox_control_runner(sandbox, location)
		{
			// Write the queued record of a process whose ID the spawn created before this server's runner holds the process, because this server is the runner's server, with the boot from the lookup of the control.
			let control_sender = control.sender;
			if id.is_some() {
				self.write_queued_process(session, &queued, sandbox, Some(control.boot), public)
					.await?;

				// The queued process keeps its command permissions even if the runner cannot start it.
				Self::cache_accepted_command_permissions(
					session,
					id,
					sandbox,
					std::mem::take(&mut authorizations),
				)
				.await;
			}
			let result = async {
				let response = control_sender.request(request).await.map_err(
					|error| tg::error!(!error, %sandbox, process = ?id, "the spawn process request failed"),
				)?;
				let std::ops::ControlFlow::Break(response) = response else {
					return Err(tg::error!(%sandbox, process = ?id, "the sandbox is not started"));
				};
				Ok(response)
			}
			.await;

			// Finish the process as failed from this server's memory if this server's runner did not take it, because this server holds the process that it recorded, and return the recorded process.
			match (result, id) {
				(Ok(response), _) => response,
				(Err(error), Some(id)) => {
					let data = queued.data.clone().without_location();
					if let Err(error) = self
						.finish_queued_process(&session.server, id, data, error.to_data_or_id(), 0)
						.await
					{
						tracing::error!(error = %error.trace(), process = %id, "failed to finish the unstarted process");
					}
					let output = tg::sandbox::control::SpawnProcessClientResponseOutput {
						lease: queued.lease,
						process: tg::Referent::with_node(id.clone()),
					};
					tg::sandbox::control::ClientResponseOutput::SpawnProcess(output)
				},
				(Err(error), None) => return Err(error),
			}
		} else {
			// Subscribe before sending the request, so that a stop or destroy between the request and the wait cannot be missed.
			let mut wakeups = session
				.server
				.components
				.sandbox
				.create_sandbox_status_wakeup_stream(
					session,
					sandbox,
					session.context.stopper.clone(),
					None,
				)
				.await?;

			// Send the request to the sandbox's holder, and send it again on each status wakeup, so that it reaches the runner once the sandbox starts.
			let arg = tangram_server_core::holder::Arg {
				checkpoint: None,
				deadline: session.server.control_read_deadline(),
				exhaustive: true,
				id: tangram_server_core::control::id(),
				mode: tangram_server_core::holder::Mode::Write,
				options,
				request,
				wakeups: &mut wakeups,
			};
			let output = session
				.server
				.components
				.sandbox
				.request_sandbox_holder(session, sandbox, arg)
				.await?
				.ok_or_else(|| tg::error!("the sandbox status wakeup stream ended"))?;

			// A sandbox that is stopped or destroyed has no holder to spawn the process.
			let status = output
				.indexed
				.and_then(|sandbox| sandbox.data)
				.map(|data| data.data.status);
			match (output.reply, status) {
				(Some(Ok(response)), _) => response,
				(_, Some(tg::sandbox::Status::Destroyed | tg::sandbox::Status::Destroying)) => {
					return Err(tg::error!(
						code = tg::error::Code::Cancellation,
						%sandbox,
						"the sandbox was destroyed"
					));
				},
				(_, Some(tg::sandbox::Status::Stopped | tg::sandbox::Status::Stopping)) => {
					return Err(tg::error!(
						code = tg::error::Code::Cancellation,
						%sandbox,
						"the sandbox is not started"
					));
				},
				(Some(Err(error)), _) => {
					return Err(
						tg::error!(!error, %sandbox, process = ?id, "the spawn process request failed"),
					);
				},
				(None, _) => {
					return Err(
						tg::error!(%sandbox, process = ?id, "failed to find the sandbox to spawn the process"),
					);
				},
			}
		};
		let output = response
			.try_unwrap_spawn_process()
			.map_err(|_| tg::error!("expected a spawn process response"))?;
		if let Some(id) = id
			&& output.process.node != *id
		{
			return Err(tg::error!(
				actual = %output.process.node,
				expected = %id,
				"the runner returned an invalid process"
			));
		}

		// For a remote holder, the reply confirms acceptance.
		if !authorizations.is_empty() {
			Self::cache_accepted_command_permissions(session, id, sandbox, authorizations).await;
		}

		let connected_event = tangram_server_runner_core::process::ConnectedEvent {
			lease: output.lease,
			process: output.process,
		};

		Ok(connected_event)
	}

	/// Write the queued record of a process with its creator's permissions and the public permission of a public process.
	async fn write_queued_process(
		&self,
		session: &Session,
		process: &tg::runner::control::Process,
		sandbox: &tg::sandbox::Id,
		boot: Option<u64>,
		public: bool,
	) -> tg::Result<()> {
		let now = session.server.clock.unix_timestamp();
		let record =
			Self::create_queued_process_arg(session, process, sandbox, boot, now, true, public)
				.await?;
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(record))],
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
			.map_err(|error| tg::error!(!error, %sandbox, "failed to write the process"))?;

		Ok(())
	}

	#[tracing::instrument(name = "process.spawn_new", level = "debug", skip_all, fields(process = output.id.as_ref().map(ToString::to_string), sandbox = output.data.sandbox.as_ref().map(ToString::to_string)), err(level = "debug"))]
	async fn spawn_process_local_in_new_sandbox(
		&self,
		session: &Session,
		output: &mut Output,
		lease: tg::process::Lease,
		public: bool,
		enqueue_stopper: Option<Stopper>,
	) -> tg::Result<NewSandboxOutput> {
		let super::local::SandboxArg {
			arg,
			mount_fds,
			owner,
		} = output
			.sandbox_arg
			.clone()
			.ok_or_else(|| tg::error!("missing the sandbox arg"))?;
		let RunnerArg {
			authorizations,
			process,
		} = Self::spawn_process_runner_arg(session, output, lease).await?;
		if let Some(allocation) = output.allocation.take() {
			let location = session.local_location(arg.location.as_ref())?;
			let handoff =
				mount_fds.map(|mounts| tangram_server_runner_core::handoff::Handoff { mounts });
			let spawn_sandbox_task_arg = tangram_server_runner_core::sandbox::SpawnSandboxTaskArg {
				allocation,
				arg,
				boot: 0,
				creator: session.context.principal.clone(),
				handoff,
				id: None,
				location,
				owner,
				placed: false,
				process: Some(process),
				public,
				scheduled: false,
				sequence: tangram_index::sandbox::put::FIRST_HOLDER_WRITE,
				token: None,
			};

			// Hand the process to this server's runner on the shortcut path, and wait for the sandbox to be ready.
			let task = session
				.server
				.components
				.runner
				.spawn_sandbox_task(&session.server, spawn_sandbox_task_arg);
			let mut events = task.events;
			let event = events
				.recv()
				.await
				.ok_or_else(|| tg::error!("the sandbox event sender was dropped"))?;
			let ready_event = match event {
				Ok(tangram_server_runner_core::sandbox::Event::Destroyed) => {
					return Err(tg::error!(
						code = tg::error::Code::Cancellation,
						"the sandbox was destroyed before it became ready"
					));
				},
				Ok(tangram_server_runner_core::sandbox::Event::Ready(ready_event)) => ready_event,
				Err(error) => {
					// Wait for the sandbox's boot to end, so that the runner records the end of a boot that connected before the spawn does.
					while let Some(event) = events.recv().await {
						if matches!(
							event,
							Ok(tangram_server_runner_core::sandbox::Event::Destroyed)
						) {
							break;
						}
					}
					return Err(error);
				},
			};

			Self::cache_accepted_command_permissions(
				session,
				output.id.as_ref(),
				&ready_event.sandbox,
				authorizations,
			)
			.await;
			return Ok(NewSandboxOutput::Ready(ready_event));
		}

		let sandbox = output
			.data
			.sandbox
			.clone()
			.ok_or_else(|| tg::error!("the scheduled process has no sandbox"))?;

		// Give the assignment the connect's opens, and offer the opens to the connect's readers and writers.
		let mut process = process;
		if let Some(open) = output.open.take() {
			process.open = open.requests();
			open.offer();
		}

		// Pin a sandbox with host mounts to this server's runner, and hand off the opened descriptors.
		let runner = if mount_fds.is_some() {
			let runner = session
				.server
				.components
				.runner
				.local_runner_id(&session.server)
				.ok_or_else(|| {
					tg::error!("a server without a local runner cannot mount host paths")
				})?;
			Some(runner)
		} else {
			None
		};

		let owner_ancestors = session
			.server
			.components
			.scheduler
			.get_owner_ancestors(session, &owner)
			.await?;
		let request = tangram_server_scheduler_core::EnqueueSandboxRequestArg {
			arg,
			boot: 0,
			created_at: session.server.clock.unix_timestamp(),
			creator: session.context.principal.clone(),
			owner,
			owner_ancestors,
			parent: output.parent_sandbox.clone(),
			previous_allocation: None,
			process: Some(process),
			public,
			runner,
			sandbox: sandbox.clone(),
			scheduler: output.scheduler.clone(),
			token: output.sandbox_token.clone(),
		};
		if let Some(mounts) = mount_fds {
			let handoff = tangram_server_runner_core::handoff::Handoff { mounts };
			session
				.server
				.components
				.runner
				.state()
				.handoffs()
				.insert(sandbox.clone(), 0, handoff);
		}
		let result = session
			.server
			.components
			.scheduler
			.try_enqueue_sandbox(session, request, EnqueueWait::Wait(enqueue_stopper))
			.await;
		let enqueue_output = match result {
			Ok(output) => output,
			Err(error) => {
				session
					.server
					.components
					.runner
					.state()
					.handoffs()
					.remove(&sandbox, 0);
				return Err(tg::error!(
					!error,
					sandbox = %sandbox,
					process = ?output.id,
					"failed to enqueue the sandbox"
				));
			},
		};
		let scheduler = match enqueue_output {
			EnqueueOutput::Cancelled => {
				session
					.server
					.components
					.runner
					.state()
					.handoffs()
					.remove(&sandbox, 0);
				return Ok(NewSandboxOutput::Cancelled);
			},
			EnqueueOutput::Declined => {
				session
					.server
					.components
					.runner
					.state()
					.handoffs()
					.remove(&sandbox, 0);
				return Ok(NewSandboxOutput::Declined);
			},
			EnqueueOutput::Enqueued(scheduler) => scheduler,
		};
		output.scheduler = Some(scheduler);
		Self::cache_accepted_command_permissions(
			session,
			output.id.as_ref(),
			&sandbox,
			authorizations,
		)
		.await;

		Ok(NewSandboxOutput::Enqueued)
	}
}
