use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _,
		stream::{BoxStream, FuturesUnordered},
	},
	num::ToPrimitive as _,
	std::{collections::BTreeMap, ops::ControlFlow, sync::Arc},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{
		body::Boxed as BoxBody,
		request::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tangram_messenger::Messenger,
	tangram_server_core::{Session, verify},
	tg::process::data::CommandExt as _,
};

pub(crate) mod connection;
pub(crate) mod finish;
pub(crate) mod service;

#[derive(Clone)]
pub(crate) struct ClientMessage(pub(crate) tg::process::control::ClientMessage);

#[derive(Clone)]
pub(crate) struct ServerMessage(pub(crate) tg::process::control::ServerMessage);

struct IndexProcessControlArg {
	assign: bool,
	boot: u64,
	command_objects: Vec<tg::node::Arg<tg::object::Id>>,
	data: tg::process::Data,
	name: tg::Name,
	parent: Option<tg::process::Id>,
	public: bool,
	sandbox: Option<tg::process::control::SandboxCreate>,
	sequence: u64,
}

/// The parent and the sandbox that a start's shortcut proof proves, and whether the start makes the process public.
struct VerifyProcessControlStartOutput {
	command_ancestors: BTreeMap<tg::object::Id, Vec<tg::Id>>,
	parent: Option<tg::process::Id>,
	public: bool,
	sandbox: Option<tg::process::control::SandboxCreate>,
}

impl Component {
	pub(crate) async fn try_get_process_control_stream_with_context(
		&self,
		session: &Session,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::control::Header,
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
				>,
			)>,
			tg::Error,
		>,
	> {
		self.try_get_process_control_stream_inner(session, arg, stream)
			.boxed()
			.await
	}

	pub(crate) async fn try_get_process_control_stream_inner(
		&self,
		session: &Session,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::control::Header,
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
				>,
			)>,
			tg::Error,
		>,
	> {
		let location = session.local_location(arg.location.as_ref())?;
		let output = match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.try_get_process_control_stream_region(session, arg, stream, region)
					.await?
			},
			tg::Location::Local(_) => {
				self.try_get_process_control_stream_local(session, arg, stream)
					.boxed()
					.await?
			},
			tg::Location::Remote(tg::location::Remote { name, region }) => {
				self.try_get_process_control_stream_remote(session, arg, stream, name, region)
					.await?
			},
		};
		Ok(output)
	}

	async fn try_get_process_control_stream_local(
		&self,
		session: &Session,
		mut arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::control::Header,
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
				>,
			)>,
			tg::Error,
		>,
	> {
		// Authenticate the connection as its process, or as a runner that proves that it derived the process's ID, which starts a process on the shortcut path.
		let local_process_control = session.context.local_process_control;
		let id = arg.id.clone();
		let proof = arg.proof.take();
		let shortcut_start = matches!(
			&arg.mode,
			tg::process::control::Mode::Start(start) if start.shortcut.is_some()
		);
		let (shortcut, known_runner, token) = match (&session.context.principal, proof) {
			(tg::Principal::Process(process), None) if process == &id => {
				(false, None, session.context.token.clone())
			},
			(tg::Principal::Runner(runner), Some(proof)) => {
				Self::verify_process_control_proof(session, &id, runner, &proof)?;
				let token = session
					.server
					.components
					.authentication
					.create_process_token_string(&session.server, id.clone())?;
				(true, Some(runner.clone()), Some(token))
			},
			(tg::Principal::Root, None) => {
				let token = session
					.server
					.components
					.authentication
					.create_process_token_string(&session.server, id.clone())?;
				(shortcut_start, None, Some(token))
			},
			_ => {
				return Err(tg::error!(unauthorized, %id, "unauthorized"));
			},
		};
		let context = tangram_server_core::context::Context {
			principal: tg::Principal::Process(id.clone()),
			token: token.clone(),
			..session.context.clone()
		};
		let process_session = session.server.session(&context);

		let account;
		let runner;
		let mut parent = None;
		match arg.mode {
			tg::process::control::Mode::Resume { .. } => {
				if local_process_control {
					process_session.wait_for_priority_index_writes().await?;
				}
				let process = self.get_process_from_index(&process_session, &id).await?;
				process
					.status
					.ok_or_else(|| tg::error!(%id, "missing the process data"))?;

				account = process_session
					.server
					.components
					.usage
					.usage_account(&process_session, &process.owner)
					.await?;

				// Restore the runner that hosts the process's sandbox, so that the service of a resumed process answers its runner as the service of its start did.
				runner = Self::get_process_control_runner(
					session,
					known_runner,
					process.sandbox.as_ref(),
				)
				.await?;
			},
			tg::process::control::Mode::Start(start) => {
				if shortcut {
					tangram_server_core::checkpoint!(session.server, "process.control.start.received", process = %id)
						.await;
				}
				let tg::process::control::StartClientRequestArg {
					boot,
					data,
					lease: _,
					name,
					sequence,
					shortcut: shortcut_arg,
				} = start;

				// Require a process on the shortcut path to prove with their tokens that its runner runs its parent and hosts its sandbox, and require a scheduled process not to. Fail the requests that wait for a rejected shortcut start.
				let proven = self
					.verify_process_control_start(session, &id, shortcut, shortcut_arg, &data)
					.await;
				let VerifyProcessControlStartOutput {
					command_ancestors,
					parent: start_parent,
					public,
					sandbox,
				} = match proven {
					Ok(output) => output,
					Err(error) => {
						if shortcut {
							self.spawn_process_control_rejection_task(session, &id, &error);
						}
						return Err(error);
					},
				};
				parent.clone_from(&start_parent);

				// Resolve the runner through the sandbox before publishing the process control service.
				runner =
					Self::get_process_control_runner(session, known_runner, data.sandbox.as_ref())
						.await?;

				let command_objects = data.command.object_args(&command_ancestors);
				// Pass the parent's command permissions to the shortcut child.
				if let Some(parent) = &parent {
					let args = command_objects
						.iter()
						.cloned()
						.map(verify::Arg::object_read);
					process_session
						.handoff_permissions(
							&tg::Principal::Process(parent.clone()),
							&tg::Principal::Process(id.clone()),
							data.sandbox.as_ref(),
							args,
							None,
						)
						.await?;
				}
				let index_arg = IndexProcessControlArg {
					assign: shortcut,
					boot,
					command_objects,
					data: data.clone(),
					name,
					parent: start_parent,
					public,
					sandbox,
					sequence,
				};
				// Enqueue initialization before acknowledging the start or accepting subsequent requests. Continue if the index cannot accept the batch, so that the client retries the start, and reject the start for any other error.
				let result = self
					.index_process_control(&process_session, index_arg)
					.boxed()
					.await;
				match result {
					Ok(ControlFlow::Break(start_account)) => account = start_account,
					Ok(ControlFlow::Continue(error)) => return Ok(ControlFlow::Continue(error)),
					Err(error) => {
						if shortcut {
							self.spawn_process_control_rejection_task(session, &id, &error);
						}
						return Err(error);
					},
				}
			},
		}

		// Use the runner's sync for remote outcomes.
		let sync = if local_process_control {
			None
		} else {
			Some(
				session
					.server
					.components
					.scheduler
					.get_runner_sync(session, &runner)
					.await?,
			)
		};

		let service_arg = service::Arg {
			parent: parent.clone(),
			runner,
		};
		let service = self.spawn_process_control_service_task(&process_session, &id, service_arg);

		let capacity = session.server.config.process.control_channel_capacity;
		let (sender_high, receiver_high) = tokio::sync::mpsc::channel(capacity);
		let (sender_low, receiver_low) = tokio::sync::mpsc::channel(capacity);
		let config = session.server.config.process.control;
		let mut control = connection::Connection::new(stream, sender_high, sender_low, config);
		let control_sender = control.sender();

		// Serve the requests to the process's holder by passing them to the connection.
		let handle = {
			let sender = control_sender.clone();
			move |message: tg::process::control::ServerMessage| {
				let sender = sender.clone();
				async move {
					let low = matches!(
						&message,
						tg::process::control::ServerMessage::Request(
							tg::process::control::ServerRequest {
								arg: tg::process::control::ServerRequestArg::Open(_),
								..
							}
						)
					);
					if low {
						sender.send_low(message).await?;
					} else {
						sender.send(message).await?;
					}
					Ok(())
				}
				.boxed()
			}
		};
		let request_task = self
			.serve_process_holder(
				&session.server,
				&id,
				tangram_server_core::sandbox::Holder::Runner,
				handle,
			)
			.await?;

		// Publish the process's status only now that the connection serves the process's holder, so that a request sent again on the status change reaches the holder.
		Self::spawn_publish_process_status_task(&session.server, &id);

		let response_task = Task::spawn({
			let component = self.clone();
			let session = process_session.clone();
			let id = id.clone();

			move |_| async move {
				let mut requests = tangram_server_core::control::handlers::Handlers::default();
				let mut order = tangram_server_core::control::handlers::Order::default();
				while let Some(message) = requests.receive(control.recv_without_ack()).await? {
					match message {
						// A control acknowledgment only means the runner received the
						// message. The runner may still say it is not the holder.
						tg::process::control::ClientMessage::Ack(_) => (),
						tg::process::control::ClientMessage::Notification(
							tg::process::control::ClientNotification::End,
						) => {
							session
								.schedule_permission_eviction(tg::Principal::Process(id.clone()));
						},
						tg::process::control::ClientMessage::Notification(
							tg::process::control::ClientNotification::ChildSpawned,
						) => {
							Self::publish_process_child_spawned(&session.server, &id).await?;
						},
						tg::process::control::ClientMessage::Notification(
							tg::process::control::ClientNotification::BorrowableCapacity(
								notification,
							),
						) => {
							let runner = notification.runner;
							let scheduler = notification.scheduler;
							let notification =
								tangram_server_scheduler_core::Notification::BorrowableCapacity(
									tangram_server_scheduler_core::BorrowableCapacityNotification {
										available: notification.available,
										capacity: notification.capacity,
										heartbeat_index: notification.heartbeat_index,
										parent: notification.parent,
										runner,
									},
								);
							session
								.server
								.messenger
								.publish(
									tangram_server_scheduler_core::scheduler_notification_subject(
										&scheduler,
									),
									notification,
								)
								.await
								.map_err(|error| {
									tg::error!(
										!error,
										"failed to publish the borrowable capacity notification"
									)
								})?;
						},
						tg::process::control::ClientMessage::Request(request) => {
							let request_id = request.id;
							control
								.acknowledge_with_priority(
									request_id.clone(),
									tg::process::control::Priority::High,
								)
								.await?;
							let component = component.clone();
							let session = session.clone();
							let id = id.clone();
							let control_sender = control_sender.clone();
							let parent = parent.clone();
							let account = account.clone();
							let sync = sync.clone();
							requests.spawn_ordered(&mut order, async move {
								let result = match request.arg {
									tg::process::control::ClientRequestArg::Finish(arg) => {
										component
											.finish_process_control_request(
												&session,
												&id,
												Arc::unwrap_or_clone(arg),
												parent.as_ref(),
												sync,
												account,
											)
											.boxed()
											.await
											.map(tg::process::control::ServerResponseOutput::Finish)
									},
									tg::process::control::ClientRequestArg::Start(_) => {
										Ok(tg::process::control::ServerResponseOutput::Start(
											tg::process::control::StartServerResponseOutput {},
										))
									},
								};
								let response =
									Self::process_control_server_response(request_id, result);
								control_sender.send(response).await?;
								Ok(())
							});
						},
						tg::process::control::ClientMessage::Response(mut response) => {
							if let Some(tg::process::control::ClientResponseOutput::Get(output)) =
								&mut response.output
							{
								output.sync = sync.clone();
							}
							let component = component.clone();
							let server = session.server.clone();
							let id = id.clone();
							let control_sender = control_sender.clone();
							requests.spawn(async move {
								let response_id = response.id.clone();
								let delivered = component
									.publish_process_holder_response(
										&server,
										&id,
										tangram_server_core::sandbox::Holder::Runner,
										response,
									)
									.boxed()
									.await?;
								// A response can precede the new registration on reconnect.
								// Leave it in the runner's outbox until a caller takes it.
								if !delivered {
									return Ok(());
								}
								let ack = tg::process::control::ServerMessage::Ack(
									tg::process::control::ServerAck { id: response_id },
								);
								control_sender.send(ack).await
							});
						},
					}
				}
				requests.drain().await
			}
		});

		let stream = tangram_server_core::control::priority_stream(receiver_high, receiver_low)
			.attach(request_task)
			.attach(response_task)
			.attach(service)
			.map(|message| Ok(ControlFlow::Break(*message)))
			.with_stopper(process_session.context.stopper.clone())
			.boxed();

		let header = tg::process::control::Header { token };

		tangram_server_core::checkpoint!(session.server, "process.control.header", process = %id)
			.await;

		Ok(ControlFlow::Break(Some((header, stream))))
	}

	async fn get_process_control_runner(
		session: &Session,
		runner: Option<tg::runner::Id>,
		sandbox: Option<&tg::sandbox::Id>,
	) -> tg::Result<tg::runner::Id> {
		use tangram_index::prelude::*;
		if let Some(runner) = runner {
			return Ok(runner);
		}
		if session.context.local_process_control {
			return session
				.server
				.components
				.runner
				.local_runner_id(&session.server)
				.ok_or_else(|| tg::error!("missing the local runner"));
		}
		let sandbox = sandbox.ok_or_else(|| tg::error!("missing the process sandbox"))?;
		if let Some(runner) = session
			.server
			.index
			.try_get_sandbox(sandbox)
			.await?
			.and_then(|sandbox| sandbox.runner)
		{
			return Ok(runner);
		}

		// Ask the sandbox's control service while the index catches up.
		let control = session
			.server
			.components
			.sandbox
			.try_get_sandbox_control_runner(sandbox);
		let index = async {
			session.wait_for_priority_index_writes().await?;
			let sandbox = session.server.index.try_get_sandbox(sandbox).await?;
			Ok(sandbox.and_then(|sandbox| sandbox.runner))
		};
		let mut lookups = FuturesUnordered::from_iter([control, index.boxed()]);
		let mut error = None;
		while let Some(result) = lookups.next().await {
			match result {
				Ok(Some(runner)) => return Ok(runner),
				Ok(None) => (),
				Err(source) => error = Some(source),
			}
		}

		Err(error.unwrap_or_else(|| tg::error!(%sandbox, "failed to find the sandbox's runner")))
	}

	/// Prepare and submit a start's index writes, continuing if the index cannot accept them, and failing for any other error.
	async fn index_process_control(
		&self,
		session: &Session,
		arg: IndexProcessControlArg,
	) -> tg::Result<ControlFlow<Option<tg::usage::Account>, tg::Error>> {
		let IndexProcessControlArg {
			assign,
			boot,
			command_objects,
			data,
			name,
			parent,
			public,
			sandbox,
			sequence,
		} = arg;
		let id = data.id.clone();
		tangram_server_core::checkpoint!(session.server, "process.control.index.started", process = %id).await;
		let data = data.without_location();
		let sandbox_id = data
			.sandbox
			.as_ref()
			.ok_or_else(|| tg::error!(%id, "the running process has no sandbox"))?;
		let sandbox = if let Some(sandbox) = sandbox {
			let mut sandbox = session
				.server
				.components
				.sandbox
				.prepare_sandbox_control_index_arg(session, sandbox_id, sandbox)
				.await?;
			sandbox.sequence = sequence;
			Some(sandbox)
		} else {
			None
		};
		let account = if let Some(sandbox) = &sandbox {
			sandbox.account.clone()
		} else {
			session
				.server
				.components
				.usage
				.usage_account(session, &tg::Principal::Sandbox(sandbox_id.clone()))
				.await?
		};
		let touched_at = session.server.clock.unix_timestamp();
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let mut captures = tangram_index::capture::Captures::default();
		let permission_arg =
			Self::create_process_sandbox_permission_arg(session, &id, sandbox_id, touched_at)?;
		captures.permissions.push(permission_arg);
		if assign {
			let parent = parent
				.as_ref()
				.ok_or_else(|| tg::error!("a process on the shortcut path must have a parent"))?;

			// Give the parent, which is the process's creator, its permission, give the public permission when the owner is anonymous or the process is public, and apply them only if the put is accepted.
			let config = &session.server.config.process;
			let creator = tg::Principal::Process(parent.clone());
			let permissions = tangram_server_process_core::permission::spawn_permission_args(
				&creator,
				&data.owner,
				public,
				&id,
				touched_at,
				config.permission_time_to_live,
				config.permission_time_to_touch,
			)?;
			captures.permissions.extend(permissions);

			// Give the process the parent's access to its command.
			let destination = id.clone().into();
			let roots = command_objects.into_iter().map(|root| root.map(Into::into));
			let source = tg::Principal::Process(parent.clone());
			let command_captures = session
				.server
				.components
				.authorization
				.create_captures(
					session,
					destination,
					None,
					roots.into_iter().collect(),
					source,
					touched_at,
				)
				.await?;
			captures.extend(command_captures);
		}
		let process_arg = tangram_index::process::put::Arg {
			account: account.clone(),
			boot: Some(boot),
			cached: false,
			captures,
			children: None,
			command: Some(data.command.objects()),
			command_id: data.command.command_id()?.into(),
			data: Some(data.clone()),
			error: None,
			id: id.clone(),
			location: Some(location),
			log: None,
			metadata: tg::process::Metadata::default(),
			name,
			output: None,
			parent: parent.clone(),
			parent_process: None,
			permissions: Vec::new(),
			principal: tg::Principal::Process(id.clone()),
			queue: None,
			sandbox: Some(sandbox_id.clone()),
			sequence,
			storage: tg::process::storage::Set::NODE,
			strict: false,
			time_to_touch: session.server.config.process.time_to_touch,
			touched_at,
		};

		// A sandbox created with the process carries it, and otherwise the process refers to its sandbox.
		let write = if let Some(mut sandbox) = sandbox {
			sandbox.process = Some(Box::new(process_arg));
			tangram_index::Write::PutSandbox(Box::new(sandbox))
		} else {
			tangram_index::Write::PutProcess(Box::new(process_arg))
		};
		let writes = vec![write];

		// Submit the prepared writes without waiting for their index commit, continuing if the index cannot accept them.
		let index_arg = tangram_index::write::Arg { writes };
		let result = session
			.server
			.components
			.indexer
			.enqueue(
				&session.server,
				tangram_server_core::indexer::EnqueueArg::with_index(index_arg),
			)
			.await;
		if let Err(error) = result {
			let error = tg::error!(!error, "failed to index the process");
			return Ok(ControlFlow::Continue(error));
		}
		tangram_server_core::checkpoint!(session.server, "process.control.index.submitted", process = %id).await;

		// Finish can arrive before this write is indexed. Keep the account on the connection
		// so that finishing never has to ask this same connection for the process owner.
		Ok(ControlFlow::Break(account))
	}

	/// Verify that a runner derived a process's ID within the proof window.
	fn verify_process_control_proof(
		session: &Session,
		id: &tg::process::Id,
		runner: &tg::runner::Id,
		proof: &tg::process::id::Proof,
	) -> tg::Result<()> {
		let now = session.server.clock.unix_timestamp();
		let now = now.to_u64().unwrap_or_default() * 1000;
		let window = session.server.config.process.id_proof_window;
		proof.verify_recent(id, runner, now, window)?;
		Ok(())
	}

	/// Verify a start's shortcut proof, returning its parent, whether it makes the process public, and the sandbox that it creates.
	async fn verify_process_control_start(
		&self,
		session: &Session,
		id: &tg::process::Id,
		shortcut: bool,
		shortcut_arg: Option<tg::process::control::Shortcut>,
		data: &tg::process::Data,
	) -> tg::Result<VerifyProcessControlStartOutput> {
		data.validate_id(id)?;
		match (shortcut, shortcut_arg) {
			(true, Some(shortcut_arg)) => {
				let tg::process::control::Shortcut {
					command_ancestors,
					parent,
					public,
					sandbox,
				} = shortcut_arg;
				if let Some(token) = &parent.token {
					let principal = tg::Principal::Process(parent.id.clone());
					self.verify_process_control_start_token(session, token, principal)
						.await?;
				} else {
					// Verify with the parent's control service that the runner that starts the process started its parent.
					let tg::Principal::Runner(_) = &session.context.principal else {
						return Err(tg::error!(
							unauthorized,
							"a parent without a token requires a runner"
						));
					};
					self.authorize_with_process_control_service(
						&parent.id,
						&session.context.principal,
					)
					.await?;
				}
				let sandbox_id = data.sandbox.as_ref().ok_or_else(|| {
					tg::error!("a process on the shortcut path must have a sandbox")
				})?;
				if let Some(token) = &sandbox.token {
					let principal = tg::Principal::Sandbox(sandbox_id.clone());
					self.verify_process_control_start_token(session, token, principal)
						.await?;
				} else {
					// Verify with the sandbox's control service that the runner that starts the process hosts its sandbox.
					let tg::Principal::Runner(_) = &session.context.principal else {
						return Err(tg::error!(
							unauthorized,
							"a sandbox without a token requires a runner"
						));
					};
					session
						.server
						.components
						.sandbox
						.authorize_with_sandbox_control_service(
							session,
							sandbox_id,
							&session.context.principal,
						)
						.await?;
				}

				// Require the parent to be the process's creator, because the parent receives the creator's permission on the process.
				let creator = tg::Principal::Process(parent.id.clone());
				if data.creator != creator {
					return Err(tg::error!(
						unauthorized,
						creator = %data.creator,
						parent = %parent.id,
						"the creator of a process on the shortcut path must be its parent"
					));
				}

				let output = VerifyProcessControlStartOutput {
					command_ancestors,
					parent: Some(parent.id),
					public,
					sandbox: sandbox.create,
				};
				Ok(output)
			},
			(true, None) => Err(tg::error!(
				unauthorized,
				"a process on the shortcut path must prove its parent and sandbox"
			)),
			(false, Some(_)) => Err(tg::error!(
				"a scheduled process's start must not have a shortcut proof"
			)),
			(false, None) => {
				let output = VerifyProcessControlStartOutput {
					command_ancestors: BTreeMap::new(),
					parent: None,
					public: false,
					sandbox: None,
				};
				Ok(output)
			},
		}
	}

	/// Verify that a token in a process control start authenticates as the given principal.
	async fn verify_process_control_start_token(
		&self,
		session: &Session,
		token: &str,
		principal: tg::Principal,
	) -> tg::Result<()> {
		// Accept any token from the root, since the root may act as any principal.
		if matches!(session.context.principal, tg::Principal::Root) {
			return Ok(());
		}

		// Authenticate the token and require it to authenticate as the principal.
		let authentication = session
			.server
			.components
			.authentication
			.authenticate(&session.server, session.context.origin, Some(token))
			.await?;
		if authentication.principal != principal {
			return Err(tg::error!(
				unauthorized,
				%principal,
				"invalid token for a process on the shortcut path"
			));
		}
		Ok(())
	}

	fn process_control_server_response(
		id: String,
		result: tg::Result<tg::process::control::ServerResponseOutput>,
	) -> tg::process::control::ServerMessage {
		let (error, output) = match result {
			Ok(output) => (None, Some(output)),
			Err(error) => {
				let error = tg::error::Data {
					code: error.code(),
					message: Some(error.to_string()),
					source: Some(tg::Named::with_node(
						error.to_data_or_id().map_left(Box::new),
					)),
					..Default::default()
				};
				(Some(error), None)
			},
		};
		tg::process::control::ServerMessage::Response(tg::process::control::ServerResponse {
			error,
			id,
			output,
		})
	}

	async fn try_get_process_control_stream_region(
		&self,
		session: &Session,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
		region: String,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::control::Header,
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
				>,
			)>,
			tg::Error,
		>,
	> {
		let id = arg.id.clone();
		let client = session
			.get_region_session_for_process(&region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, ?id, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.clone()),
		});
		let arg = tg::process::control::Arg {
			location: Some(location.into()),
			..arg
		};
		let output = client
			.try_get_process_control_stream(arg, stream)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the control stream"),
			)?;
		let output = output.map_break(|output| {
			output.map(|(header, stream)| {
				let stream = stream.with_stopper(session.context.stopper.clone()).boxed();
				(header, stream)
			})
		});
		let output = output.map_continue(
			|error| tg::error!(!error, region = %region, "failed to get the control stream"),
		);
		Ok(output)
	}

	async fn try_get_process_control_stream_remote(
		&self,
		session: &Session,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
		remote: String,
		region: Option<String>,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::control::Header,
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
				>,
			)>,
			tg::Error,
		>,
	> {
		let id = arg.id.clone();
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &remote)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, ?id, "failed to get the remote client"),
			)?;
		let context = client.context().clone();
		context.set_token(session.context.token.clone());
		let client = client.client().session(&context);
		let mut arg = arg;
		if let tg::process::control::Mode::Start(start) = &mut arg.mode {
			let data = &mut start.data;
			if let tg::Either::Left(command) = &mut data.command {
				**command = command.as_ref().clone().without_location();
			}
		}
		let arg = tg::process::control::Arg {
			location: Some(
				tg::Location::Local(tg::location::Local {
					region: region.clone(),
				})
				.into(),
			),
			..arg
		};
		let output = client
			.try_get_process_control_stream(arg, stream)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, "failed to get the control stream"),
			)?;
		let output = output.map_break(|output| {
			output.map(|(header, stream)| {
				let stream = stream.with_stopper(session.context.stopper.clone()).boxed();
				(header, stream)
			})
		});
		let output = output.map_continue(
			|error| tg::error!(!error, remote = %remote, "failed to get the control stream"),
		);

		Ok(output)
	}

	/// Create a future that waits for a process to leave the queued status, and resolves to whether it started, because a process can finish without starting.
	pub(crate) fn create_wait_process_start_future(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> crate::stdio::read::Start {
		let component = self.clone();
		let session = session.clone();
		let id = id.clone();
		async move {
			let mut wakeups = component
				.create_process_status_wakeup_stream(
					&session,
					&id,
					session.context.stopper.clone(),
					None,
				)
				.await?;
			loop {
				let Some((process, data)) = component
					.try_get_process_with_data_from_index(&session, &id)
					.await?
				else {
					return Ok(true);
				};
				let Some(status) = process.status else {
					return Ok(true);
				};
				if !status.is_queued() {
					let started =
						!status.is_finished() || data.is_some_and(|data| data.started_at.is_some());
					return Ok(started);
				}
				if wakeups.next().await.is_none() {
					return Err(tg::error!("the process status wakeup stream ended"));
				}
			}
		}
		.boxed()
		.shared()
	}

	pub(crate) async fn send_process_control_request(
		&self,
		_session: &Session,
		id: &tg::process::Id,
		request_id: String,
		arg: tg::process::control::ServerRequestArg,
		options: tangram_server_core::control::Options,
		resend: Option<futures::stream::BoxStream<'static, ()>>,
	) -> tg::Result<
		futures::future::BoxFuture<
			'static,
			tg::Result<tg::Result<tg::process::control::ClientResponseOutput>>,
		>,
	> {
		let request = ServerMessage(tg::process::control::ServerMessage::Request(
			tg::process::control::ServerRequest {
				arg,
				id: request_id,
			},
		));
		let request = Arc::new(request);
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
					.await
					.map_err(|source| {
						tg::error!(!source, "failed to contact the process holder")
					})?;
				let ClientMessage(tg::process::control::ClientMessage::Response(message)) =
					response
				else {
					return Err(tg::error!("invalid holder response"));
				};
				match message.into_result() {
					Ok(ControlFlow::Break(output)) => return Ok(Ok(output)),
					Err(error) => return Ok(Err(error)),
					Ok(ControlFlow::Continue(_)) => {
						// The request ID also identifies the stdio relay.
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

	pub(crate) async fn try_get_process_control_stream_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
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
		let tangram_content_type = tg::process::control::TANGRAM_CONTENT_TYPE;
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
			.arg_with_tangram::<tg::process::control::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.ok_or_else(|| tg::error!(argument, "missing the arg"))?;

		// Decode the request stream.
		let max_frame_size = session.server.config.sync.max_frame_size;
		let stream = input_encoding.decode(request, max_frame_size);

		// Get the response stream, responding that the server is unavailable if the stream could not reach a server.
		let output = self
			.try_get_process_control_stream_with_context(session, arg, stream)
			.boxed()
			.await?;
		let (header, stream) = match output {
			ControlFlow::Break(Some(output)) => output,
			ControlFlow::Break(None) => {
				return Ok(http::Response::builder()
					.not_found()
					.empty()
					.unwrap()
					.boxed_body());
			},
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
	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		let bytes =
			tangram_serialize::to_vec(&self.0).map_err(tangram_messenger::Error::serialization)?;
		Ok(bytes.into())
	}

	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error>
	where
		Self: Sized,
	{
		let message = tangram_serialize::from_slice(&bytes)
			.map_err(tangram_messenger::Error::deserialization)?;
		Ok(Self(message))
	}
}

impl tangram_messenger::Payload for ServerMessage {
	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		let bytes =
			tangram_serialize::to_vec(&self.0).map_err(tangram_messenger::Error::serialization)?;
		Ok(bytes.into())
	}

	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error>
	where
		Self: Sized,
	{
		let message = tangram_serialize::from_slice(&bytes)
			.map_err(tangram_messenger::Error::deserialization)?;
		Ok(Self(message))
	}
}
