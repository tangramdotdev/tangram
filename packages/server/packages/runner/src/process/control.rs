use {
	self::{
		signal::RunProcessControlSignalTaskArg, stdin::RunProcessControlStdinTaskArg,
		tty::RunProcessControlTtyTaskArg,
	},
	super::stdio::{self, RunProcessStdioTaskArg},
	crate::Component,
	bytes::Bytes,
	futures::{
		FutureExt as _, StreamExt as _, TryFutureExt as _, TryStreamExt as _, stream::BoxStream,
	},
	std::{collections::VecDeque, sync::Arc},
	tangram_client::prelude::*,
	tangram_futures::task::{Stopper, Task},
	tangram_server_core::Session,
	tangram_server_process_core::control::local::{self, Responder},
	tracing::Instrument as _,
};

mod signal;
mod stdin;
mod tty;

pub(super) type ProcessControlSender = tg::process::control::Sender;

pub(super) type ProcessControlResponseReceiver = tg::process::control::Response;

pub(super) struct RunProcessControlTaskArg {
	pub io: Arc<super::Io>,
	pub pipe: super::Pipe,

	/// The boot of the process, which finishes the process as failed if no server answers its finish.
	pub boot: std::sync::Arc<tangram_server_runner_core::sandbox::Boot>,

	pub control: tg::process::control::Connection,

	pub exited: Stopper,

	pub finish: tokio::sync::oneshot::Receiver<ProcessControlResponseReceiver>,

	pub finished: tangram_server_runner_core::sandbox::Unaccepted,

	pub linger_stopper: Stopper,

	pub local: tokio::sync::mpsc::Receiver<Box<local::Message>>,

	pub location: tg::Location,

	pub outcome_sync: tokio::sync::oneshot::Receiver<()>,

	/// The process, which the control task finishes as failed through its boot if no server answers its finish.
	pub process: tg::runner::control::Process,

	pub sandbox: tangram_sandbox::Sandbox,

	pub sandbox_process: tokio::sync::watch::Receiver<Option<Arc<tangram_sandbox::Process>>>,

	pub stderr: tg::process::Stdio,

	pub stderr_buffered: tokio::sync::oneshot::Sender<tg::Result<()>>,

	pub stderr_progress: Option<BoxStream<'static, tg::Result<Bytes>>>,

	pub stdin: tg::process::Stdio,

	pub stdout: tg::process::Stdio,

	pub stdout_buffered: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

struct RunProcessControlHandlerTaskArg {
	control: tg::process::control::Connection,
	local: tokio::sync::mpsc::Receiver<Box<local::Message>>,
	location: tg::Location,
	sender: ProcessControlSender,
	signal_sender: tokio::sync::mpsc::Sender<(
		String,
		tg::process::control::SignalServerRequestArg,
		Responder,
	)>,
	stdin_sender: tokio::sync::mpsc::Sender<stdin::Write>,
	stdio_sender: tokio::sync::mpsc::Sender<stdio::Message>,
	tty_sender:
		tokio::sync::mpsc::Sender<(String, tg::process::control::TtyServerRequestArg, Responder)>,
}

struct OpenProcessStdinRelayArg<'a> {
	id: String,
	location: &'a tg::Location,
	relays: &'a mut tokio::task::JoinSet<()>,
	responder: Responder,
	stdin_arg: tg::process::stdio::read::Arg,
	stdin_sender: &'a tokio::sync::mpsc::Sender<stdin::Write>,
}

struct OpenProcessStdioRelayArg<'a> {
	id: String,
	location: &'a tg::Location,
	relays: &'a mut tokio::task::JoinSet<()>,
	responder: Responder,
	stdio_arg: tg::process::stdio::read::Arg,
	stdio_sender: &'a tokio::sync::mpsc::Sender<stdio::Message>,
}

/// The data written to a relay, which the reader acknowledges.
#[derive(Default)]
struct RelaySent {
	ended: bool,
	items: VecDeque<RelaySentItem>,
	position: Option<u64>,
}

/// A written chunk's end in combined coordinates, which the write reports, and in the read's coordinates, which the kept chunks are released by.
struct RelaySentItem {
	combined: u64,
	end: u64,
}

impl Component {
	fn acquire_process_lease(
		lease: tg::process::Lease,
		session: &Session,
	) -> tg::Result<tg::process::control::AcquireLeaseClientResponseOutput> {
		let tg::Principal::Process(id) = &session.context.principal else {
			return Err(tg::error!("expected a process principal"));
		};
		session
			.server
			.components
			.runner
			.state()
			.try_update_process(id, |process| {
				let lease = if process.data.status.is_finished() || process.stopper.stopped() {
					None
				} else {
					process.leases.insert(lease);
					Some(lease)
				};
				tg::process::control::AcquireLeaseClientResponseOutput {
					data: process.data.clone(),
					lease,
				}
			})
			.ok_or_else(|| tg::error!(%id, "failed to find the process"))
	}

	fn release_process_lease(
		session: &Session,
		arg: &tg::process::control::ReleaseLeaseServerRequestArg,
	) -> tg::Result<tg::process::control::ReleaseLeaseClientResponseOutput> {
		let tg::Principal::Process(id) = &session.context.principal else {
			return Err(tg::error!("expected a process principal"));
		};
		session
			.server
			.components
			.runner
			.state()
			.try_update_process(id, |process| {
				if process.data.status.is_finished() {
					return tg::process::control::ReleaseLeaseClientResponseOutput {
						released: false,
					};
				}
				let released = process.leases.remove(&arg.lease);
				if released && process.leases.is_empty() {
					process.stopper.stop();
				}
				tg::process::control::ReleaseLeaseClientResponseOutput { released }
			})
			.ok_or_else(|| tg::error!(%id, "failed to find the process"))
	}

	/// Create the response of a runner that does not hold the process, which asks the request's sender to send the request again.
	#[must_use]
	fn process_control_not_holder_response(id: String) -> tg::process::control::ClientMessage {
		let response =
			tg::process::control::ClientResponse::with_retry(id, tg::control::Retry::NotHolder);
		tg::process::control::ClientMessage::Response(response)
	}

	#[must_use]
	pub(super) fn process_control_response(
		id: String,
		result: tg::Result<tg::process::control::ClientResponseOutput>,
	) -> tg::process::control::ClientMessage {
		let (error, output) = match result {
			Ok(output) => {
				let error = None;
				let output = Some(output);
				(error, output)
			},
			Err(error) => {
				let error = Some(tg::error::Data {
					code: error.code(),
					kind: error.kind(),
					message: Some(error.to_string()),
					..Default::default()
				});
				let output = None;
				(error, output)
			},
		};
		tg::process::control::ClientMessage::Response(tg::process::control::ClientResponse {
			error,
			id,
			output,
			retry: None,
		})
	}

	#[tracing::instrument(name = "process.control", level = "debug", skip_all, fields(process = %session.context.principal), err(level = "debug"))]
	pub(super) async fn run_process_control_task(
		&self,
		session: &Session,
		arg: RunProcessControlTaskArg,
	) -> tg::Result<()> {
		let RunProcessControlTaskArg {
			io,
			pipe,
			boot,
			control,
			exited,
			finish,
			finished,
			linger_stopper,
			local,
			location,
			outcome_sync,
			process,
			sandbox,
			sandbox_process,
			stderr,
			stderr_buffered,
			stderr_progress,
			stdin,
			stdout,
			stdout_buffered,
		} = arg;
		let sender = control.sender();
		let capacity = session
			.server
			.config
			.runner
			.process_control_channel_capacity;

		let (stdio_sender, stdio_receiver) = tokio::sync::mpsc::channel::<stdio::Message>(capacity);
		let stdio_task = self.spawn_process_stdio_task(
			session,
			RunProcessStdioTaskArg {
				io,
				pipe,
				receiver: stdio_receiver,
				sandbox: sandbox.clone(),
				sandbox_process: sandbox_process.clone(),
				stderr,
				stderr_buffered,
				stderr_progress,
				stdout,
				stdout_buffered,
			},
		);

		let (stdin_sender, stdin_receiver) = tokio::sync::mpsc::channel::<stdin::Write>(capacity);
		let stdin_task = self.spawn_process_control_stdin_task(
			session,
			RunProcessControlStdinTaskArg {
				exited,
				receiver: stdin_receiver,
				sandbox: sandbox.clone(),
				sandbox_process: sandbox_process.clone(),
				stdin,
			},
		);

		let (signal_sender, signal_receiver) = tokio::sync::mpsc::channel::<(
			String,
			tg::process::control::SignalServerRequestArg,
			Responder,
		)>(capacity);
		let signal_task = self.spawn_process_control_signal_task(RunProcessControlSignalTaskArg {
			receiver: signal_receiver,
			sandbox: sandbox.clone(),
			sandbox_process: sandbox_process.clone(),
		});

		let (tty_sender, tty_receiver) = tokio::sync::mpsc::channel::<(
			String,
			tg::process::control::TtyServerRequestArg,
			Responder,
		)>(capacity);
		let tty_task = self.spawn_process_control_tty_task(RunProcessControlTtyTaskArg {
			receiver: tty_receiver,
			sandbox,
			sandbox_process,
		});

		let handler_task = self.spawn_process_control_handler_task(
			session,
			RunProcessControlHandlerTaskArg {
				control,
				local,
				location,
				sender: sender.clone(),
				signal_sender,
				stdin_sender,
				stdio_sender,
				tty_sender,
			},
		);

		// Wait for a server to answer the process's finish. If no server answers it, finish the process as failed through its boot before this finish is dropped, so that the end of the boot still waits for a finish of the process.
		let result = async {
			let receiver = finish.await.map_err(|_| {
				tg::error!("failed to receive the process finish response receiver")
			})?;
			let started = std::time::Instant::now();
			tracing::debug!(process = %session.context.principal, "waiting for the process finish response");
			let output = Self::receive_process_control_client_response(receiver)
				.await
				.map_err(|error| tg::error!(!error, "failed to receive the finish process response"))?;
			output
				.try_unwrap_finish()
				.map_err(|_| tg::error!("expected a finish process response"))?;
			tracing::info!(elapsed = ?started.elapsed(), process = %session.context.principal, "received the process finish response");
			Ok::<_, tg::Error>(())
		}
		.await;
		if let Err(error) = result {
			self.finish_accepted_processes(session, &boot, vec![process], error.to_data_or_id());
			drop(finished);
			return Err(error);
		}
		finished.answered();

		tangram_server_core::checkpoint!(session.server, "runner.process.control.finish.succeeded")
			.await;

		// Keep control open until the command and outcome pushes complete, or until the runner stops.
		let pushed = tokio::select! {
			result = outcome_sync => result.is_ok(),
			() = linger_stopper.wait() => false,
		};
		if pushed {
			session.schedule_permission_eviction(session.context.principal.clone());
		}

		let stdio_task = async {
			stdio_task
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "the process stdio task panicked"))??;
			if pushed {
				let message = tg::process::control::ClientMessage::Notification(
					tg::process::control::ClientNotification::End,
				);
				sender.send(message).await.ok();
			}
			sender.wait_for_empty().await;

			Ok::<_, tg::Error>(())
		};
		let linger_time_to_live = session.server.config.runner.process_state_time_to_live;
		tokio::select! {
			result = stdio_task => result?,
			() = linger_stopper.wait() => {},
			() = session.server.clock.sleep(linger_time_to_live) => {},
		}

		tangram_server_core::checkpoint!(session.server, "runner.process.control.linger.finished")
			.await;

		// Abort the other tasks.
		handler_task.abort();
		stdin_task.abort();
		signal_task.abort();
		tty_task.abort();

		tangram_server_core::checkpoint!(session.server, "runner.process.control.finished").await;

		Ok(())
	}

	pub(super) fn send_process_control_client_request_inner(
		sender: &ProcessControlSender,
		arg: tg::process::control::ClientRequestArg,
		priority: tg::process::control::Priority,
	) -> impl Future<Output = tg::Result<ProcessControlResponseReceiver>> + Send {
		let id = tangram_server_core::control::id();
		let request =
			tg::process::control::ClientMessage::Request(tg::process::control::ClientRequest {
				arg,
				id,
			});
		sender.request(request, priority).boxed()
	}

	pub(super) async fn receive_process_control_client_response(
		response_receiver: ProcessControlResponseReceiver,
	) -> tg::Result<tg::process::control::ServerResponseOutput> {
		// Receive the response.
		let response = response_receiver
			.await
			.map_err(|_| tg::error!("the process control response stream ended"))?;
		let tg::process::control::ServerMessage::Response(response) = response else {
			return Err(tg::error!("expected a control response"));
		};
		if let Some(error) = response.error {
			let error = tg::Error::try_from(error)
				.map_err(|source| tg::error!(!source, "failed to deserialize the error"))?;

			return Err(error);
		}
		let output = response
			.output
			.ok_or_else(|| tg::error!("missing the process control response output"))?;

		Ok(output)
	}

	fn spawn_process_control_handler_task(
		&self,
		session: &Session,
		arg: RunProcessControlHandlerTaskArg,
	) -> Task<tg::Result<()>> {
		let component = self.clone();
		let session = session.clone();
		Task::spawn(move |_| {
			async move {
				component
					.run_process_control_handler_task(&session, arg)
					.boxed()
					.await
			}
			.in_current_span()
			.inspect_err(
				|error| tracing::error!(error = %error.trace(), "the process control handler task failed"),
			)
		})
	}

	async fn run_process_control_handler_task(
		&self,
		session: &Session,
		arg: RunProcessControlHandlerTaskArg,
	) -> tg::Result<()> {
		let RunProcessControlHandlerTaskArg {
			control,
			mut local,
			location,
			sender,
			signal_sender,
			stdin_sender,
			stdio_sender,
			tty_sender,
		} = arg;

		// Retain an in-flight receive across local requests because acknowledging a remote message can yield.
		let mut control = futures::stream::try_unfold(control, |mut control| async move {
			let event = control.recv_event_with_ack().await?;
			Ok::<_, tg::Error>(event.map(|event| (event, control)))
		})
		.boxed();
		let mut local_open = true;
		use tangram_server_core::control::handlers::{Handlers, Order};
		let mut requests = Handlers::default();
		let mut leases = Order::default();
		let mut opens = Order::default();
		let mut signals = Order::default();
		let mut ttys = Order::default();
		// Keep backpressure on the local stdio channel, while still polling
		// control and completing other requests.
		let mut io: Option<futures::future::BoxFuture<'_, ()>> = None;
		let mut relays = tokio::task::JoinSet::new();
		loop {
			let (message, sender) = tokio::select! {
				result = requests.reap() => return result,
				Some(_) = relays.join_next(), if !relays.is_empty() => continue,
				event = control.try_next() => {
					let Some(event) = event.map_err(|source| tg::error!(!source, "failed to get the next control request"))? else { break; };
					match event {
						tg::control::Event::Message(message) => (message, Responder::Remote(sender.clone())),
						tg::control::Event::Reconnect => continue,
					}
				},
				() = async { io.as_mut().unwrap().await }, if io.is_some() => {
					io = None;
					continue;
				},
				message = local.recv(), if local_open && io.is_none() => {
					match message.map(|message| *message) {
						Some(local::Message::Ack { position, streams }) => {
							let stdio_sender = stdio_sender.clone();
							io = Some(async move {
								let message = stdio::Message::Ack { position, streams };
								stdio_sender.send(message).await.ok();
							}.boxed());
							continue;
						},
						Some(local::Message::Read { arg, sender }) => {
							let stdio_sender = stdio_sender.clone();
							let (done, wait) = tokio::sync::oneshot::channel();
							requests.spawn_ordered(&mut opens, async move {
								Self::open_process_stdio_read(&stdio_sender, arg, sender).await;
								done.send(()).ok();
								Ok(())
							});
							io = Some(async move { wait.await.ok(); }.boxed());
							continue;
						},
						Some(local::Message::Request { request, sender }) => (tg::process::control::ServerMessage::Request(request), sender),
						Some(local::Message::Write { data, sender }) => {
							let stdin_sender = stdin_sender.clone();
							io = Some(async move {
								let write = stdin::Write { data, sender };
								if let Err(tokio::sync::mpsc::error::SendError(write)) = stdin_sender.send(write).await {
									let error = tg::error!("the process stdin task has finished");
									write.sender.send(Err(error)).ok();
								}
							}.boxed());
							continue;
						},
						None => { local_open = false; continue; },
					}
				},
			};
			match message {
				tg::process::control::ServerMessage::Request(message) => {
					let request_id = message.id;

					// Respond to every request that the runner does not hold the process once the runner has released it or abandoned its boot, including the opens of relays and the leases.
					let held = match &session.context.principal {
						tg::Principal::Process(process) => {
							let state = session.server.components.runner.state();
							state
								.try_get_process_sandbox(process)
								.and_then(|id| state.try_get_held_boot(&id))
								.is_some_and(|sandbox| sandbox.processes.contains_key(process))
						},
						_ => true,
					};
					if !held {
						let response = Self::process_control_not_holder_response(request_id);
						requests.spawn(async move { sender.send(response).await });
						continue;
					}

					// Opens already have a task for the lifetime of the relay.
					match message.arg {
						tg::process::control::ServerRequestArg::Open(open)
							if open
								.arg
								.streams
								.contains(&tg::process::stdio::Stream::Stdin) =>
						{
							let arg = OpenProcessStdinRelayArg {
								id: request_id,
								location: &location,
								relays: &mut relays,
								responder: sender,
								stdin_arg: open.arg,
								stdin_sender: &stdin_sender,
							};
							self.open_process_stdin_relay(session, arg);
							continue;
						},
						tg::process::control::ServerRequestArg::Open(open) => {
							let arg = OpenProcessStdioRelayArg {
								id: request_id,
								location: &location,
								relays: &mut relays,
								responder: sender,
								stdio_arg: open.arg,
								stdio_sender: &stdio_sender,
							};
							self.open_process_stdio_relay(session, arg, &mut requests, &mut opens);
							continue;
						},

						_ => (),
					}
					let order = match &message.arg {
						tg::process::control::ServerRequestArg::AcquireLease(_)
						| tg::process::control::ServerRequestArg::ReleaseLease(_)
						| tg::process::control::ServerRequestArg::Finish(_) => Some(&mut leases),
						tg::process::control::ServerRequestArg::Signal(_) => Some(&mut signals),
						tg::process::control::ServerRequestArg::Tty(_) => Some(&mut ttys),
						_ => None,
					};
					let session = session.clone();
					let signal_sender = signal_sender.clone();
					let tty_sender = tty_sender.clone();
					let task = async move {
						let session = &session;
						match message.arg {
							tg::process::control::ServerRequestArg::AcquireLease(arg) => {
								let result = Self::acquire_process_lease(arg.lease, session)
									.map(tg::process::control::ClientResponseOutput::AcquireLease);
								let response = Self::process_control_response(request_id, result);
								sender.send(response).await?;
							},
							tg::process::control::ServerRequestArg::Finish(finish) => {
								// Respond that the runner does not hold the process if the runner has released it or abandoned its boot.
								let result = match &session.context.principal {
									tg::Principal::Process(process) => {
										let finished = session
											.server
											.components
											.runner
											.state()
											.try_update_process(process, |process| {
												if !process.data.status.is_finished() {
													process.finish.get_or_insert(finish);
													process.stopper.stop();
												}
											});
										if finished.is_none() {
											let response =
												Self::process_control_not_holder_response(
													request_id,
												);
											sender.send(response).await?;
											return Ok(());
										}
										Ok(tg::process::control::ClientResponseOutput::Finish(
											tg::process::control::FinishClientResponseOutput {},
										))
									},
									_ => Err(tg::error!("expected a process principal")),
								};
								let response = Self::process_control_response(request_id, result);
								sender.send(response).await?;
							},
							tg::process::control::ServerRequestArg::Get(_) => {
								// Respond with the process, or that the runner does not hold it if the runner has released it.
								let result = match &session.context.principal {
									tg::Principal::Process(process) => {
										let data = session
											.server
											.components
											.runner
											.state()
											.try_get_process(process);
										let Some(data) = data else {
											let response =
												Self::process_control_not_holder_response(
													request_id,
												);
											sender.send(response).await?;
											return Ok(());
										};
										let output =
											tg::process::control::ClientResponseOutput::Get(
												tg::process::control::GetClientResponseOutput {
													data: data.into(),
													sync: None,
												},
											);
										Ok(output)
									},
									_ => Err(tg::error!("expected a process principal")),
								};
								let response = Self::process_control_response(request_id, result);
								sender.send(response).await?;
							},
							tg::process::control::ServerRequestArg::GetChildren(arg) => {
								// Respond that the runner does not hold the process if the runner has released it or abandoned its boot.
								let result = match &session.context.principal {
									tg::Principal::Process(process) => {
										let children = session
											.server
											.components
											.runner
											.state()
											.try_get_process_children(
												process,
												arg.position,
												arg.length,
											);
										let Some(children) = children else {
											let response =
												Self::process_control_not_holder_response(
													request_id,
												);
											sender.send(response).await?;
											return Ok(());
										};
										Ok(tg::process::control::ClientResponseOutput::GetChildren(
											children.into(),
										))
									},
									_ => Err(tg::error!("expected a process principal")),
								};
								let response = Self::process_control_response(request_id, result);
								sender.send(response).await?;
							},
							tg::process::control::ServerRequestArg::Open(_) => unreachable!(),
							tg::process::control::ServerRequestArg::ReleaseLease(arg) => {
								let result = Self::release_process_lease(session, &arg)
									.map(tg::process::control::ClientResponseOutput::ReleaseLease);
								let response = Self::process_control_response(request_id, result);
								sender.send(response).await?;
							},
							tg::process::control::ServerRequestArg::Signal(signal) => {
								tangram_server_core::checkpoint!(session.server, "runner.process.control.signal.received", process = %session.context.principal).await;

								// Respond that the runner does not hold the process if the runner has released it, and reject a signal to a cacheable process.
								let result = match &session.context.principal {
									tg::Principal::Process(process) => {
										let data = session
											.server
											.components
											.runner
											.state()
											.try_get_process(process);
										match data {
											Some(data) if data.cacheable => Some(Err(
												tg::error!(%process, "cannot signal cacheable processes"),
											)),
											Some(_) => None,
											None => {
												let response =
													Self::process_control_not_holder_response(
														request_id,
													);
												sender.send(response).await?;
												return Ok(());
											},
										}
									},
									_ => Some(Err(tg::error!("expected a process principal"))),
								};
								if let Some(result) = result {
									let response =
										Self::process_control_response(request_id, result);
									sender.send(response).await?;
									return Ok(());
								}

								// Queue the signal.
								signal_sender
									.send((request_id, signal, sender))
									.await
									.map_err(|_| {
										tg::error!("failed to queue the process signal request")
									})?;
							},
							tg::process::control::ServerRequestArg::Tty(tty) => {
								tangram_server_core::checkpoint!(session.server, "runner.process.control.tty.received", process = %session.context.principal).await;

								// Respond that the runner does not hold the process if the runner has released it.
								let released = match &session.context.principal {
									tg::Principal::Process(process) => session
										.server
										.components
										.runner
										.state()
										.try_get_process(process)
										.is_none(),
									_ => false,
								};
								if released {
									let response =
										Self::process_control_not_holder_response(request_id);
									sender.send(response).await?;
									return Ok(());
								}

								// Queue the request.
								tty_sender
									.send((request_id, tty, sender))
									.await
									.map_err(|_| {
										tg::error!("failed to queue the process tty request")
									})?;
							},
						}
						Ok(())
					};
					if let Some(order) = order {
						requests.spawn_ordered(order, task);
					} else {
						requests.spawn(task);
					}
				},
				tg::process::control::ServerMessage::Notification(notification) => {
					match notification {}
				},
				tg::process::control::ServerMessage::Response(_) => {},
				tg::process::control::ServerMessage::Ack(_) => unreachable!(),
			}
		}

		if let Some(io) = io {
			io.await;
		}
		requests.drain().await?;

		// Wait for the relays to finish, so that they are aborted only with this task.
		while relays.join_next().await.is_some() {}

		Ok(())
	}

	async fn open_process_stdio_read(
		stdio_sender: &tokio::sync::mpsc::Sender<stdio::Message>,
		arg: tg::process::stdio::read::Arg,
		sender: stdio::Sender,
	) {
		let message = stdio::Message::Read { arg, sender };
		if let Err(error) = stdio_sender.send(message).await
			&& let stdio::Message::Read { sender, .. } = error.0
		{
			let error = tg::error!("the process output reader has finished");
			sender.try_send(Err(error)).ok();
		}
	}

	fn open_process_stdio_relay(
		&self,
		session: &Session,
		arg: OpenProcessStdioRelayArg<'_>,
		requests: &mut tangram_server_core::control::handlers::Handlers,
		opens: &mut tangram_server_core::control::handlers::Order,
	) {
		let OpenProcessStdioRelayArg {
			id,
			location,
			relays,
			responder,
			stdio_arg,
			stdio_sender,
		} = arg;
		// Write the read's bytes to the relay, and answer the open request when the write ends.
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let streams = stdio_arg.streams.clone();

		let component = self.clone();
		let session = session.clone();
		let location = location.clone();
		let stdio_sender = stdio_sender.clone();
		// Register reads in receive order. A later open replaces the earlier
		// reader, so only registration is ordered, never the relay itself.
		let registration = stdio_sender.clone();
		requests.spawn_ordered(opens, async move {
			Self::open_process_stdio_read(&registration, stdio_arg, sender).await;
			Ok(())
		});
		relays.spawn(
			async move {
				let result = component
					.write_process_stdio_relay(
						&session,
						&location,
						id.clone(),
						streams,
						receiver,
						&stdio_sender,
					)
					.await
					.map(|()| {
						tg::process::control::ClientResponseOutput::Open(
							tg::process::control::OpenClientResponseOutput {},
						)
					});
				let response = Self::process_control_response(id, result);
				responder.send_low(response).await.ok();
			}
			.in_current_span(),
		);
	}

	async fn write_process_stdio_relay(
		&self,
		session: &Session,
		location: &tg::Location,
		open: String,
		streams: Vec<tg::process::stdio::Stream>,
		receiver: tokio::sync::mpsc::Receiver<tg::Result<tg::process::stdio::read::ServerMessage>>,
		stdio_sender: &tokio::sync::mpsc::Sender<stdio::Message>,
	) -> tg::Result<()> {
		let tg::Principal::Process(id) = &session.context.principal else {
			return Err(tg::error!("expected a process principal"));
		};

		// Convert the read's messages to the write's data, ending the body at the read's limit or timeout. Record each item's combined end, which the write reports, with its end in the read's coordinates, which the kept chunks are released by.
		let combined = streams.len() > 1;
		let sent = Arc::new(std::sync::Mutex::new(RelaySent::default()));
		let input = futures::stream::unfold(Some(receiver), |receiver| async move {
			let mut receiver = receiver?;
			loop {
				let message = receiver.recv().await.unwrap_or_else(|| {
					Err(tg::error!(
						code = tg::error::Code::Cancellation,
						"the process read was superseded"
					))
				});
				match message {
					Ok(tg::process::stdio::read::ServerMessage::Notification(
						tg::process::stdio::read::Event::Chunk(chunk),
					)) => {
						let data = tg::process::stdio::write::Data::Chunk(chunk);
						return Some((Ok(data), Some(receiver)));
					},
					Ok(tg::process::stdio::read::ServerMessage::Notification(_)) => (),
					Ok(tg::process::stdio::read::ServerMessage::Response(
						tg::process::stdio::read::Output::End(end),
					)) => {
						let data = tg::process::stdio::write::Data::End(end);
						return Some((Ok(data), None));
					},
					Ok(tg::process::stdio::read::ServerMessage::Response(_)) => return None,
					Err(error) => return Some((Err(error), None)),
				}
			}
		})
		.inspect({
			let sent = sent.clone();
			move |result| {
				let mut sent = sent.lock().unwrap();
				match result {
					Ok(tg::process::stdio::write::Data::Chunk(chunk)) => {
						let length = chunk.bytes.len() as u64;
						let end = if combined {
							chunk.combined_position + length
						} else {
							chunk.stream_position + length
						};
						let item = RelaySentItem {
							combined: chunk.combined_position + length,
							end,
						};
						sent.items.push_back(item);
						sent.position = Some(chunk.combined_position + length);
					},
					Ok(tg::process::stdio::write::Data::End(end)) => {
						sent.ended = true;
						sent.position = Some(end.combined_position);
					},
					Err(_) => (),
				}
			}
		})
		.fuse()
		.boxed();

		// Write to the relay and wait for the write to complete.
		let arg = tg::process::stdio::write::stream::Arg {
			id: Some(open),
			location: Some(location.clone().into()),
			streams: streams.clone(),
		};
		let result = session
			.try_write_process_stdio(&tg::Either::Right(id.clone()), arg, input)
			.await;
		let output = tangram_futures::retry::once(result)?
			.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;
		let mut output = tangram_server_core::http::until_closed(output);

		// Release the kept chunks as the reader acknowledges them.
		let mut acknowledged = None::<tg::process::stdio::write::Output>;
		while let Some(value) = output.try_next().await? {
			let mut position = None;
			{
				let mut sent = sent.lock().unwrap();
				while sent
					.items
					.front()
					.is_some_and(|item| item.combined <= value.position)
				{
					position = sent.items.pop_front().map(|item| item.end);
				}
			}
			if let Some(position) = position {
				let message = stdio::Message::Ack {
					position,
					streams: streams.clone(),
				};
				stdio_sender.send(message).await.ok();
			}

			acknowledged = Some(value);
		}

		// The write succeeded only if the reader acknowledged everything sent.
		let (position, ended) = {
			let sent = sent.lock().unwrap();
			(sent.position, sent.ended)
		};
		let complete = match (position, acknowledged) {
			(None, _) => true,
			(Some(_), Some(output)) if ended => output.closed,
			(Some(position), Some(output)) => output.position >= position,
			(Some(_), None) => false,
		};
		if !complete {
			return Err(tg::error!(
				"the stdio relay write ended before it was acknowledged"
			));
		}

		Ok(())
	}

	fn open_process_stdin_relay(&self, session: &Session, arg: OpenProcessStdinRelayArg<'_>) {
		let OpenProcessStdinRelayArg {
			id,
			location,
			relays,
			responder,
			stdin_arg,
			stdin_sender,
		} = arg;
		// Read the stdin bytes from the relay, and answer the open request when stdin closes.
		let component = self.clone();
		let session = session.clone();
		let stdin_sender = stdin_sender.clone();
		let location = location.clone();
		relays.spawn(
			async move {
				let result = if stdin_arg.streams.as_slice() == [tg::process::stdio::Stream::Stdin]
				{
					component
						.read_process_stdin_relay(&session, &location, id.clone(), &stdin_sender)
						.await
				} else {
					Err(tg::error!(
						"cannot read stdin and stdout or stderr in a single request"
					))
				};
				let result = result.map(|()| {
					tg::process::control::ClientResponseOutput::Open(
						tg::process::control::OpenClientResponseOutput {},
					)
				});
				let response = Self::process_control_response(id, result);
				responder.send_low(response).await.ok();
			}
			.in_current_span(),
		);
	}

	async fn read_process_stdin_relay(
		&self,
		session: &Session,
		location: &tg::Location,
		open: String,
		stdin_sender: &tokio::sync::mpsc::Sender<stdin::Write>,
	) -> tg::Result<()> {
		let tg::Principal::Process(id) = &session.context.principal else {
			return Err(tg::error!("expected a process principal"));
		};

		// Read the relay, reporting each written position and whether stdin closed on the request body.
		let (written_sender, written_receiver) = tokio::sync::watch::channel((0, false));
		let input = tokio_stream::wrappers::WatchStream::from_changes(written_receiver)
			.map(|(position, closed)| {
				Ok(tg::process::stdio::read::ClientMessage::Ack { closed, position })
			})
			.boxed();
		let arg = tg::process::stdio::read::Arg {
			id: Some(open),
			location: Some(location.clone().into()),
			streams: vec![tg::process::stdio::Stream::Stdin],
			..Default::default()
		};
		let result = session
			.try_read_process_stdio(&tg::Either::Right(id.clone()), arg, input)
			.await;
		let output = tangram_futures::retry::once(result)?
			.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;
		let mut output = tangram_server_core::http::until_closed(output);

		// Write each chunk into the process.
		let mut written_sender = Some(written_sender);
		let mut ended = false;
		while let Some(message) = output.try_next().await? {
			let data = match message {
				tg::process::stdio::read::ServerMessage::Notification(
					tg::process::stdio::read::Event::Chunk(chunk),
				) => tg::process::stdio::write::Data::Chunk(chunk),
				tg::process::stdio::read::ServerMessage::Notification(_) => continue,
				tg::process::stdio::read::ServerMessage::Response(
					tg::process::stdio::read::Output::End(end),
				) => tg::process::stdio::write::Data::End(end),
				tg::process::stdio::read::ServerMessage::Response(_) => break,
			};
			let chunk = matches!(data, tg::process::stdio::write::Data::Chunk(_));
			let (sender, receiver) = tokio::sync::oneshot::channel();
			let write = stdin::Write { data, sender };
			stdin_sender
				.send(write)
				.await
				.map_err(|_| tg::error!("the process stdin task has finished"))?;
			let written = receiver
				.await
				.map_err(|_| tg::error!("the process stdin task has finished"))??;
			match chunk {
				true if !written.closed => {
					if let Some(written_sender) = &written_sender {
						written_sender.send_replace((written.position, false));
					}
				},
				true => {
					// Report the bytes written before stdin closed, and read until the acknowledgments finish, so that the position reaches the server before the open request is answered.
					if let Some(written_sender) = written_sender.take() {
						written_sender.send_replace((written.position, true));
					}
					while output.try_next().await?.is_some() {}
					return Ok(());
				},
				// Close stdin, report that it closed, and end the request body, so that the server can acknowledge EOF.
				false => {
					ended = true;
					if let Some(written_sender) = written_sender.take() {
						written_sender.send_replace((written.position, true));
					}
				},
			}
		}

		// Fail a read that ends before EOF.
		if !ended {
			return Err(tg::error!("the stdin relay ended before EOF"));
		}

		Ok(())
	}
}
