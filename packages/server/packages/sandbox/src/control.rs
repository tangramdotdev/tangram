use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream::BoxStream},
	num::ToPrimitive as _,
	std::{
		ops::ControlFlow,
		sync::{
			Arc,
			atomic::{AtomicBool, Ordering},
		},
	},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_index::prelude::*,
	tangram_messenger::Messenger as _,
	tangram_server_core::Session,
	tangram_server_sandbox_common::control::{Discarded, connected_subject, discarded_subject},
};

mod destroy;
mod stop;

pub(crate) mod service;

#[derive(Clone)]
pub(crate) struct ClientMessage(pub(crate) tg::sandbox::control::ClientMessage);

#[derive(Clone)]
pub(crate) struct ServerMessage(pub(crate) tg::sandbox::control::ServerMessage);

impl Component {
	pub async fn subscribe_sandbox_connection(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
	) -> tg::Result<super::ConnectionFuture> {
		let mut connected_stream = session
			.server
			.messenger
			.subscribe::<()>(connected_subject(id))
			.await
			.map_err(|error| {
				tg::error!(
					!error,
					sandbox = %id,
					"failed to subscribe to the sandbox control connection"
				)
			})?;
		let mut discarded_stream = session
			.server
			.messenger
			.subscribe::<tangram_messenger::payload::Json<Discarded>>(discarded_subject(id))
			.await
			.map_err(|error| {
				tg::error!(
					!error,
					sandbox = %id,
					"failed to subscribe to sandbox discard notifications"
				)
			})?;
		let id = id.clone();
		let future = async move {
			tokio::select! {
				result = connected_stream.try_next() => {
					result
						.map_err(|error| {
							tg::error!(
								!error,
								sandbox = %id,
								"failed to receive the sandbox control connection"
							)
						})?
						.ok_or_else(|| {
							tg::error!(
								sandbox = %id,
								"the sandbox control connection subscription ended"
							)
						})?;

					Ok(())
				},
				result = discarded_stream.try_next() => {
					let discarded = result
						.map_err(|error| {
							tg::error!(
								!error,
								sandbox = %id,
								"failed to receive a sandbox discard notification"
							)
						})?
						.ok_or_else(|| {
							tg::error!(
								sandbox = %id,
								"the sandbox discard notification subscription ended"
							)
						})?
						.payload
						.0;
					let error = tg::Error::try_from(discarded.error).map_err(|source| {
						tg::error!(
							!source,
							sandbox = %id,
							"failed to deserialize the sandbox discard error"
						)
					})?;

					Err(tg::error!(!error, sandbox = %id, "failed to create the sandbox"))
				},
			}
		}
		.boxed();

		Ok(future)
	}

	pub(crate) async fn get_sandbox_control_stream_with_context(
		&self,
		session: &Session,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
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
		let location = session.local_location(arg.location.as_ref())?;
		let output = match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.get_sandbox_control_stream_region(session, arg, stream, region)
					.await?
			},
			tg::Location::Local(_) => {
				let output = self
					.get_sandbox_control_stream_local(session, arg, stream)
					.await?;
				ControlFlow::Break(output)
			},
			tg::Location::Remote(tg::location::Remote { name, region }) => {
				self.get_sandbox_control_stream_remote(session, arg, stream, name, region)
					.await?
			},
		};
		Ok(output)
	}

	async fn get_sandbox_control_stream_local(
		&self,
		session: &Session,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> tg::Result<(
		tg::sandbox::control::Header,
		BoxStream<'static, tg::Result<ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>>>,
	)> {
		self.get_sandbox_control_stream_local_inner(session, arg, stream)
			.boxed()
			.await
	}

	async fn get_sandbox_control_stream_local_inner(
		&self,
		session: &Session,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> tg::Result<(
		tg::sandbox::control::Header,
		BoxStream<'static, tg::Result<ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>>>,
	)> {
		// Authenticate the connection as its sandbox, or as a runner that proves that it derived the sandbox's ID, which receives the sandbox's token.
		let id = arg
			.id
			.ok_or_else(|| tg::error!("a sandbox control connection requires a sandbox id"))?;
		let token = match (&session.context.principal, &arg.proof) {
			(tg::Principal::Sandbox(sandbox), _) if sandbox == &id => session.context.token.clone(),
			(tg::Principal::Runner(runner), Some(proof)) => {
				if arg.runner.as_ref() != Some(runner) {
					return Err(tg::error!(
						unauthorized,
						%runner,
						"a sandbox control connection's runner must be its principal"
					));
				}
				let now = session.server.clock.unix_timestamp();
				let now = now.to_u64().unwrap_or_default() * 1000;
				let window = session.server.config.sandbox.id_proof_window;
				proof.verify_recent(&id, runner, now, window)?;
				let token = session
					.server
					.components
					.authentication
					.create_sandbox_token_string(&session.server, id.clone())?;
				Some(token)
			},
			(tg::Principal::Sandbox(sandbox), _) => {
				return Err(tg::error!(sandbox = %sandbox, %id, "invalid sandbox"));
			},
			_ => return Err(tg::error!(unauthorized, "unauthorized")),
		};
		let context = tangram_server_core::context::Context {
			principal: tg::Principal::Sandbox(id.clone()),
			token: token.clone(),
			..session.context.clone()
		};
		let session = session.server.session(&context);
		let create = arg
			.create
			.ok_or_else(|| tg::error!("a sandbox control connection requires a create"))?;

		// Answer the requests for the sandbox for as long as the connection lasts, starting before initialization so that the requests that verify the runner do not wait for it.
		let service = self.spawn_sandbox_control_service_task(&session, &id, arg.runner.clone());
		if arg.proof.is_some() {
			tangram_server_core::checkpoint!(session.server, "sandbox.control.shortcut.received", sandbox = %id)
				.await;
		}

		let created_at = if let Some(created_at) = arg.created_at {
			created_at
		} else {
			session.server.clock.unix_timestamp()
		};
		let boot = arg.boot;
		let runner = arg.runner;
		let sequence = arg.sequence;

		// Prepare and submit initialization before accepting subsequent requests.
		tangram_server_core::checkpoint!(session.server, "sandbox.control.connect", sandbox = %id)
			.await;
		let create = tg::process::control::SandboxCreate {
			allocation: arg.allocation,
			arg: create,
			created_at,
			creator: arg.creator,
			owner: arg.owner,
			runner: runner.clone(),
		};
		let mut sandbox = self
			.prepare_sandbox_control_index_arg(&session, &id, create)
			.await?;
		if let Some(data) = &mut sandbox.data {
			data.data.boot = boot;
		}
		sandbox.sequence = sequence;

		// Record the runner and remove the boot from the scheduler's queue in the same transaction.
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
			.map_err(|error| tg::error!(!error, "failed to index the sandbox"))?;
		tangram_server_core::checkpoint!(session.server, "sandbox.control.index.submitted", sandbox = %id).await;

		let capacity = session.server.config.sandbox.control_channel_capacity;
		let (sender, receiver) = tokio::sync::mpsc::channel(capacity);
		let control = tangram_server_core::control::Stream::new(
			stream,
			sender,
			tangram_server_core::control::stream_options(&session.server.config.control),
		);
		let control_sender = control.sender();

		// Watch for the index to record that the connection's boot ended, and then ask the runner to end the boot, so that a runner that still holds a boot that the index ended without it, such as a boot that the sandbox's scheduler ended for a runner that it declared dead, does not keep running it.
		let ended = Arc::new(AtomicBool::new(false));
		let ended_request_id = tangram_server_core::control::id();
		let indexed = session
			.server
			.index
			.try_get_sandbox(&id)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to get the sandbox"))?;
		if Self::sandbox_boot_ended(indexed.as_ref(), boot) {
			ended.store(true, Ordering::SeqCst);
		}
		let ended_task = Task::spawn({
			let component = self.clone();
			let ended = ended.clone();
			let ended_request_id = ended_request_id.clone();
			let id = id.clone();
			let sender = control_sender.clone();
			let session = session.clone();
			move |_| async move {
				// Wait for the index to record that the boot ended.
				let mut indexed = indexed;
				if !ended.load(Ordering::SeqCst) {
					let Ok(mut wakeups) = component
						.create_sandbox_status_wakeup_stream(&session, &id, None, None)
						.await
					else {
						return;
					};
					loop {
						if wakeups.next().await.is_none() {
							return;
						}
						indexed = session
							.server
							.index
							.try_get_sandbox(&id)
							.await
							.ok()
							.flatten();
						if Self::sandbox_boot_ended(indexed.as_ref(), boot) {
							ended.store(true, Ordering::SeqCst);
							break;
						}
					}
				}

				// Ask the runner to abandon the boot, destroying a sandbox that the index records as destroying or destroyed, and stopping any other, which keeps its directory for its next start, and writing nothing more for the boot. A runner that already ended the boot has nothing left to do.
				let destroyed = indexed
					.as_ref()
					.and_then(|sandbox| sandbox.data.as_ref())
					.is_some_and(|data| {
						data.data.status.is_destroying() || data.data.status.is_destroyed()
					});
				let arg = if destroyed {
					tg::sandbox::control::ServerRequestArg::Destroy(
						tg::sandbox::control::DestroyServerRequestArg {
							abandon: true,
							error: None,
						},
					)
				} else {
					tg::sandbox::control::ServerRequestArg::Stop(
						tg::sandbox::control::StopServerRequestArg { abandon: true },
					)
				};
				let request = tg::sandbox::control::ServerRequest {
					arg,
					id: ended_request_id,
				};
				sender
					.send(tg::sandbox::control::ServerMessage::Request(request))
					.await
					.ok();
			}
		});

		// Serve the requests to the sandbox's holder by passing them to the connection, and respond that the connection does not hold a boot that the index records as ended.
		let handle = {
			let component = self.clone();
			let ended = ended.clone();

			let id = id.clone();
			let sender = control_sender.clone();
			let server = session.server.clone();
			move |message: tg::sandbox::control::ServerMessage| {
				let component = component.clone();
				let ended = ended.clone();

				let id = id.clone();
				let sender = sender.clone();
				let server = server.clone();
				async move {
					if let tg::sandbox::control::ServerMessage::Request(request) = &message
						&& ended.load(Ordering::SeqCst)
					{
						let response = tg::sandbox::control::ClientResponse::with_retry(
							request.id.clone(),
							tg::control::Retry::NotHolder,
						);
						component
							.publish_sandbox_holder_response(
								&server,
								&id,
								tangram_server_core::sandbox::Holder::Runner,
								response,
							)
							.await?;
						return Ok(());
					}
					// Only the control service for the requested boot can take this
					// offer. Receipt of a control frame alone says nothing about ownership.
					if let tg::sandbox::control::ServerMessage::Request(request) = &message
						&& let tg::sandbox::control::ServerRequestArg::SpawnProcess(spawn) =
							&request.arg
						&& spawn.boot == Some(boot)
						&& !component.0.holders.ack(
							&id,
							tangram_server_core::sandbox::Holder::Runner,
							&request.id,
						) {
						return Ok(());
					}
					sender.send(message).await?;
					Ok(())
				}
				.boxed()
			}
		};
		let server_messages_task = self
			.serve_sandbox_holder(
				&session.server,
				&id,
				tangram_server_core::sandbox::Holder::Runner,
				handle,
			)
			.await?;

		// Publish the sandbox's status only now that the connection serves the sandbox's holder, so that a request sent again on the status change reaches the holder.
		Self::spawn_publish_sandbox_status_task(&session.server, &id);

		let control_task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			let id = id.clone();

			let runner = runner.clone();

			move |_| async move {
				let mut control = control;
				let mut requests = tangram_server_core::control::handlers::Handlers::default();
				let mut order = tangram_server_core::control::handlers::Order::default();
				while let Some(message) = requests.receive(control.recv_without_ack()).await? {
					match message {
						// A control acknowledgment only means the runner received the
						// message. The runner may still say it is not the holder.
						tg::sandbox::control::ClientMessage::Ack(_) => (),
						tg::sandbox::control::ClientMessage::Notification(
							tg::sandbox::control::ClientNotification::End,
						) => {
							session
								.schedule_permission_eviction(tg::Principal::Sandbox(id.clone()));
						},
						tg::sandbox::control::ClientMessage::Request(request) => {
							let request_id = request.id;
							control.acknowledge(request_id.clone()).await?;
							let component = component.clone();
							let session = session.clone();
							let id = id.clone();
							let control_sender = control_sender.clone();
							let runner = runner.clone();
							requests.spawn_ordered(&mut order, async move {
								let result = match request.arg {
									tg::sandbox::control::ClientRequestArg::Destroy(request) => {
										component
											.destroy_sandbox_control_request(
												&session, &id, request, created_at, runner,
											)
											.await
											.map(
												tg::sandbox::control::ServerResponseOutput::Destroy,
											)
									},
									tg::sandbox::control::ClientRequestArg::Stop(request) => {
										component
											.stop_sandbox_control_request(
												&session, &id, request, created_at, runner,
											)
											.await
											.map(tg::sandbox::control::ServerResponseOutput::Stop)
									},
								};
								let response =
									Self::sandbox_control_server_response(request_id, result);
								control_sender.send(response).await.map_err(|error| {
									tg::error!(
										!error,
										"failed to send the sandbox control response"
									)
								})?;
								Ok(())
							});
						},
						tg::sandbox::control::ClientMessage::Response(response) => {
							// Acknowledge the response to the connection's request to end the boot, which no other server waits for, so that the runner stops sending it.
							if response.id == ended_request_id {
								let ack = tg::sandbox::control::ServerMessage::Ack(
									tg::sandbox::control::ServerAck { id: response.id },
								);
								control_sender.send(ack).await.map_err(|error| {
									tg::error!(
										!error,
										"failed to send the sandbox control acknowledgement"
									)
								})?;
								continue;
							}
							let component = component.clone();
							let server = session.server.clone();
							let id = id.clone();
							let control_sender = control_sender.clone();
							requests.spawn(async move {
								let response_id = response.id.clone();
								let delivered = component
									.publish_sandbox_holder_response(
										&server,
										&id,
										tangram_server_core::sandbox::Holder::Runner,
										response,
									)
									.await?;
								// A response can precede the new registration on reconnect.
								// Leave it in the runner's outbox until a caller takes it.
								if !delivered {
									return Ok(());
								}
								let ack = tg::sandbox::control::ServerMessage::Ack(
									tg::sandbox::control::ServerAck { id: response_id },
								);
								control_sender.send(ack).await
							});
						},
					}
				}
				requests.drain().await
			}
		});

		let stream = tokio_stream::wrappers::ReceiverStream::new(receiver)
			.attach(server_messages_task)
			.attach(control_task)
			.attach(ended_task)
			.attach(service)
			.map(|message| Ok(ControlFlow::Break(*message)))
			.with_stopper(session.context.stopper.clone())
			.boxed();

		Self::publish_sandbox_control_connected(&session.server, &id).await?;

		let header = tg::sandbox::control::Header { id, token };

		Ok((header, stream))
	}

	/// Whether the index records that a boot ended, because the sandbox is stopped at the boot, is destroyed, or has a later boot.
	fn sandbox_boot_ended(indexed: Option<&tangram_index::sandbox::Sandbox>, boot: u64) -> bool {
		indexed
			.and_then(|sandbox| sandbox.data.as_ref())
			.is_some_and(|data| {
				data.data.boot > boot
					|| data.data.status.is_destroyed()
					|| (data.data.boot == boot && data.data.status.is_stopped())
			})
	}

	pub async fn prepare_sandbox_control_index_arg(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		create: tg::process::control::SandboxCreate,
	) -> tg::Result<tangram_index::sandbox::put::Arg> {
		let tg::process::control::SandboxCreate {
			allocation,
			arg: create,
			created_at,
			creator,
			owner,
			runner,
		} = create;
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &owner)
			.await?;
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let data = tg::sandbox::get::Output {
			data: tg::sandbox::Data {
				allocation,
				boot: 0,
				cpu: create.cpu,
				creator,
				error: None,
				expires_at: None,
				hostname: create.hostname,
				id: id.clone(),
				memory: create.memory,
				mounts: create.mounts,
				network: create.network,
				owner,
				status: tg::sandbox::Status::Started,
				stopped_at: None,
				storage: create.storage,
				time_to_live: create.time_to_live,
				time_to_stop: create.time_to_stop,
				usage: None,
			},
			location: Some(location.clone()),
		};
		let arg = tangram_index::sandbox::put::Arg {
			account,
			created_at,
			data: Some(data),
			id: id.clone(),
			location: Some(location),
			permissions: Vec::new(),
			principal: tg::Principal::Sandbox(id.clone()),
			process: None,
			processes: None,
			queue: None,
			runner,
			scheduler: None,
			sequence: 0,
			stopped_boot: None,
			stopped_usage: None,
			touched_at: created_at,
		};
		Ok(arg)
	}

	/// Log that a runner reported no usage for a sandbox when this server tracks usage.
	fn warn_missing_sandbox_usage(session: &Session, data: &tg::sandbox::Data) {
		if session.server.config.usage.enabled && data.usage.is_none() {
			tracing::warn!(sandbox = %data.id, "the runner reported no usage for the sandbox");
		}
	}

	fn sandbox_control_server_response(
		id: String,
		result: tg::Result<tg::sandbox::control::ServerResponseOutput>,
	) -> tg::sandbox::control::ServerMessage {
		let (error, output) = match result {
			Ok(output) => (None, Some(output)),
			Err(error) => (
				Some(tg::error::Data {
					message: Some(error.to_string()),
					..Default::default()
				}),
				None,
			),
		};
		tg::sandbox::control::ServerMessage::Response(tg::sandbox::control::ServerResponse {
			error,
			id,
			output,
		})
	}

	async fn get_sandbox_control_stream_region(
		&self,
		session: &Session,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
		region: String,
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
		let id = arg.id.clone();
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, ?id, "failed to get the region client"),
		)?;
		let arg = tg::sandbox::control::Arg {
			location: Some(
				tg::Location::Local(tg::location::Local {
					region: Some(region.clone()),
				})
				.into(),
			),
			..arg
		};
		let output = client
			.get_sandbox_control_stream(arg, stream)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the control stream"),
			)?
			.map_break(|(header, stream)| {
				let stream = stream.with_stopper(session.context.stopper.clone()).boxed();
				(header, stream)
			})
			.map_continue(
				|error| tg::error!(!error, region = %region, "failed to get the control stream"),
			);
		Ok(output)
	}

	async fn get_sandbox_control_stream_remote(
		&self,
		session: &Session,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
		remote: String,
		region: Option<String>,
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
		let id = arg.id.clone();
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, ?id, "failed to get the remote client"),
			)?;
		let mut context = client.context().clone();
		context.set_token(session.context.token.clone());

		// Remove the claim to act for a process or sandbox, which only a runner's token may make, when the connection uses its own token.
		if session.context.token.is_some() {
			context.set_process(None);
			context.set_sandbox(None);
		}
		let client = client.client().session(&context);
		let arg = tg::sandbox::control::Arg {
			location: Some(tg::Location::Local(tg::location::Local { region }).into()),
			..arg
		};
		let output = client
			.get_sandbox_control_stream(arg, stream)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, "failed to get the control stream"),
			)?
			.map_break(|(header, stream)| {
				let trusted = client.trusted();
				let stream = stream.map_ok(move |mut message| {
					if !trusted
						&& let ControlFlow::Break(tg::sandbox::control::ServerMessage::Request(
							request,
						)) = &mut message
						&& let tg::sandbox::control::ServerRequestArg::SpawnProcess(arg) =
							&mut request.arg
					{
						Arc::make_mut(arg).process.command_permissions.clear();
					}
					message
				});
				let stream = stream.with_stopper(session.context.stopper.clone()).boxed();
				(header, stream)
			})
			.map_continue(
				|error| tg::error!(!error, remote = %remote, "failed to get the control stream"),
			);
		Ok(output)
	}

	pub(crate) async fn send_sandbox_control_request(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		request_id: String,
		arg: tg::sandbox::control::ServerRequestArg,
		options: tangram_server_core::control::Options,
		resend: Option<futures::stream::BoxStream<'static, ()>>,
	) -> tg::Result<
		futures::future::BoxFuture<
			'static,
			tg::Result<tg::Result<tg::sandbox::control::ClientResponseOutput>>,
		>,
	> {
		let offer = matches!(
			&arg,
			tg::sandbox::control::ServerRequestArg::SpawnProcess(spawn) if spawn.boot.is_some()
		);
		let kind = match &arg {
			tg::sandbox::control::ServerRequestArg::Destroy(_) => "destroy",
			tg::sandbox::control::ServerRequestArg::Get(_) => "get",
			tg::sandbox::control::ServerRequestArg::GetProcesses(_) => "get_processes",
			tg::sandbox::control::ServerRequestArg::SpawnProcess(_) => "spawn_process",
			tg::sandbox::control::ServerRequestArg::Start(_) => "start",
			tg::sandbox::control::ServerRequestArg::Stop(_) => "stop",
		};
		tangram_server_core::checkpoint!(session.server, "sandbox.control.request", sandbox = %id, kind).await;
		let request = ServerMessage(tg::sandbox::control::ServerMessage::Request(
			tg::sandbox::control::ServerRequest {
				arg,
				id: request_id,
			},
		));
		let mut request = Arc::new(request);
		let component = self.clone();
		let id = id.clone();
		let mut resend = resend.unwrap_or_else(|| futures::stream::pending().boxed());
		Ok(async move {
			let mut attempt = 0;
			loop {
				let response = component
					.0
					.holders
					.request(
						&id,
						request.clone(),
						Some(tangram_server_service::RequestOptions {
							retry: &options.retry,
							timeout: options.timeout,
							wakeups: &mut resend,
						}),
					)
					.await;
				let response = match response {
					Ok(response) => response,
					// A saved offer is bound to a particular boot. Re-register with
					// its original ID after reconnect so a pending response can reach us.
					Err(
						tangram_server_service::Error::OwnerLost
						| tangram_server_service::Error::Timeout,
					) if offer => continue,
					Err(source) => {
						return Err(tg::error!(!source, "failed to contact the sandbox holder"));
					},
				};
				let ClientMessage(tg::sandbox::control::ClientMessage::Response(message)) =
					response
				else {
					return Err(tg::error!("invalid holder response"));
				};
				match message.into_result() {
					Ok(ControlFlow::Break(output)) => return Ok(Ok(output)),
					Err(error) => return Ok(Err(error)),
					Ok(ControlFlow::Continue(_)) => {
						// The holder explicitly declined to operate, so the new
						// delivery must not hit a completed control inbox entry.
						let tg::sandbox::control::ServerMessage::Request(next) =
							&mut Arc::make_mut(&mut request).0
						else {
							unreachable!()
						};
						next.id = tangram_server_core::control::id();
						attempt += 1;
						let delay =
							tangram_futures::retry::delay_for_attempt(attempt, &options.retry);
						tokio::select! {
							() = tokio::time::sleep(delay) => (),
							Some(()) = resend.next() => (),
						}
					},
				}
			}
		}
		.boxed())
	}

	pub(crate) async fn get_sandbox_control_stream_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept and content type headers.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let content_type = request
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()
			.map_err(|error| {
				tg::error!(argument, !error, "failed to parse the content type header")
			})?;
		let tangram_content_type = tg::sandbox::control::TANGRAM_CONTENT_TYPE;
		let output_encoding =
			tangram_http::frame::Encoding::from_accept(accept.as_ref(), tangram_content_type)
				.map_err(|error| tg::error!(argument, !error, "invalid accept type"))?;
		let input_encoding = tangram_http::frame::Encoding::from_content_type(
			content_type
				.as_ref()
				.ok_or_else(|| tg::error!(argument, "missing the content type"))?,
			tangram_content_type,
		)
		.map_err(|error| tg::error!(argument, !error, "invalid content type"))?;

		// Parse the arg.
		let (arg, request) = request
			.arg_with_tangram::<tg::sandbox::control::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Decode the request stream.
		let max_frame_size = session.server.config.sync.max_frame_size;
		let stream = input_encoding.decode(request, max_frame_size);

		// Get the response stream, responding that the server is unavailable if the stream could not reach a server.
		let output = self
			.get_sandbox_control_stream_with_context(session, arg, stream)
			.boxed()
			.await?;
		let (header, stream) = match output {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => {
				return Err(tg::error!(
					unavailable,
					!error,
					"failed to get the control stream"
				));
			},
		};

		// Create the body.
		let content_type = output_encoding.content_type(tangram_content_type);
		let body = output_encoding.encode(
			tangram_server_core::http::until_closed(stream),
			max_frame_size,
		);
		let body = tangram_http::body::header::set(body, &header, output_encoding.serialization())
			.map_err(|error| tg::error!(!error, "failed to serialize the header"))?;

		// Create the response.
		let response = http::Response::builder()
			.header(http::header::CONTENT_TYPE, content_type.to_string())
			.body(body)
			.unwrap();

		Ok(response)
	}
}

impl tangram_messenger::Payload for ClientMessage {
	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error>
	where
		Self: Sized,
	{
		let message =
			deser_json::from_slice(&bytes).map_err(tangram_messenger::Error::deserialization)?;
		Ok(Self(message))
	}

	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		let message =
			tangram_util::json::to_vec(&self.0).map_err(tangram_messenger::Error::serialization)?;
		Ok(message.into())
	}
}

impl tangram_messenger::Payload for ServerMessage {
	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error>
	where
		Self: Sized,
	{
		let message =
			deser_json::from_slice(&bytes).map_err(tangram_messenger::Error::deserialization)?;
		Ok(Self(message))
	}

	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		let message =
			tangram_util::json::to_vec(&self.0).map_err(tangram_messenger::Error::serialization)?;
		Ok(message.into())
	}
}
