use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, stream::FuturesUnordered},
	std::collections::BTreeSet,
	tangram_client::prelude::*,
	tangram_futures::stream::TryExt as _,
	tangram_http::{
		body::Boxed as BoxBody,
		request::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tangram_server_core::{Session, location::await_local_future_over_regions_remotes_futures},
};

impl Component {
	#[tracing::instrument(name = "sandbox.start_request", level = "info", skip_all, fields(sandbox = %id), err(level = "debug"))]
	pub(crate) async fn try_start_sandbox(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::start::Arg,
	) -> tg::Result<Option<bool>> {
		if let Some(output) = self.try_start_sandbox_runner(session, id, &arg).await? {
			return Ok(Some(output));
		}
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Create the request's ID, which the passes without and with a search share, so that the holder acts on the request once.
		let request_id = tangram_server_core::control::id();

		// Start the sandbox locally without a search.
		if current
			&& let Some(output) = self
				.try_start_sandbox_local(session, id, &request_id, &arg, false)
				.boxed()
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to start the sandbox"))?
		{
			return Ok(Some(output));
		}

		// Search locally while trying the regions and then the remotes.
		let local_future = async {
			if !current {
				return Ok(None);
			}
			self.try_start_sandbox_local(session, id, &request_id, &arg, true)
				.boxed()
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to start the sandbox"))
		};
		let regions_and_remotes_future = async {
			if let Some(local) = &locations.local
				&& let Some(output) = self
					.try_start_sandbox_regions(session, id, &arg, &local.regions)
					.await
					.map_err(
						|error| tg::error!(!error, %id, "failed to start the sandbox in another region"),
					)? {
				return Ok(Some(output));
			}
			self.try_start_sandbox_remotes(session, id, &arg, &locations.remotes)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to start the sandbox in a remote"))
		};
		let output = await_local_future_over_regions_remotes_futures(
			local_future,
			regions_and_remotes_future,
		)
		.boxed()
		.await?;

		Ok(output)
	}

	async fn try_start_sandbox_runner(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::start::Arg,
	) -> tg::Result<Option<bool>> {
		let Some(runner) = self
			.try_get_sandbox_boot_runner(session, id, arg.location.as_ref())
			.await?
		else {
			return Ok(None);
		};
		if !self
			.authorize_sandbox_runner(
				session,
				id,
				arg.tokens.local_authorization(),
				tg::authorization::permission::sandbox::Permission::Parent,
			)
			.await?
		{
			return Ok(None);
		}
		let Some(status) = session
			.server
			.components
			.runner
			.state()
			.sandboxes()
			.get(runner.index)
			.map(|sandbox| sandbox.status)
		else {
			return Ok(None);
		};

		// A started sandbox has nothing left to start. Start any other sandbox through its holder, which cancels a pending stop of a boot that is starting, or through the index, which reserves the next boot of one that is stopped.
		match status {
			tg::sandbox::Status::Destroyed | tg::sandbox::Status::Destroying => {
				Err(tg::error!(%id, "the sandbox was destroyed"))
			},
			tg::sandbox::Status::Started => Ok(Some(false)),
			tg::sandbox::Status::Starting
			| tg::sandbox::Status::Stopped
			| tg::sandbox::Status::Stopping => Ok(None),
		}
	}

	async fn try_start_sandbox_local(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		request_id: &str,
		arg: &tg::sandbox::start::Arg,
		exhaustive: bool,
	) -> tg::Result<Option<bool>> {
		// Authorize the start.
		let permission = tg::authorization::Permission::Sandbox(
			tg::authorization::permission::sandbox::Permission::Parent,
		);
		let resource = tg::Referent::with_node_and_tokens(id.clone(), arg.tokens.clone());
		let authorized = session
			.authorize_with_exhaustive(resource, permission, exhaustive)
			.await?
			.check_exhaustion()?;
		if !authorized.permissions.contains(permission) {
			return Ok(None);
		}

		// Subscribe before sending the request, so that a start or stop between the request and the wait cannot be missed.
		let mut wakeups = self
			.create_sandbox_status_wakeup_stream(session, id, session.context.stopper.clone(), None)
			.await?;

		// Send the request to the sandbox's holder until the sandbox is starting or started, or this start reserves the next boot of a stopped sandbox.
		let mut next_request_id = request_id.to_owned();
		let boot = loop {
			// Use the call's request ID for the first request, and a new one for each later request, which asks again after the sandbox changed.
			let request_id =
				std::mem::replace(&mut next_request_id, tangram_server_core::control::id());
			let request = tg::sandbox::control::ServerRequestArg::Start(
				tg::sandbox::control::StartServerRequestArg {},
			);
			let retry = session.server.config.control.request_retry.clone().into();
			let timeout = session.server.config.control.request_timeout;
			let options = tangram_server_core::control::Options { retry, timeout };
			let holder_arg = crate::holder::Arg {
				checkpoint: None,
				deadline: session.server.control_read_deadline(),
				exhaustive,
				id: request_id,
				mode: tangram_server_core::holder::Mode::Write,
				options,
				request,
				wakeups: &mut wakeups,
			};
			let mut output = self
				.request_sandbox_holder(session, id, holder_arg, |_| false)
				.boxed()
				.await?
				.ok_or_else(|| tg::error!("the sandbox status wakeup stream ended"))?;

			// A sandbox in a remote is not started here.
			if output
				.indexed
				.as_ref()
				.and_then(|sandbox| sandbox.location.as_ref())
				.is_some_and(tg::Location::is_remote)
			{
				return Ok(None);
			}

			// A boot that is starting or started has nothing left to start, a destroyed sandbox cannot be started, a stopped sandbox starts its next boot, and a sandbox that neither the index nor a holder has does not exist.
			let status = output
				.indexed
				.as_ref()
				.and_then(|sandbox| sandbox.data.as_ref())
				.map(|data| data.data.status);
			let mut status = match (output.reply, status) {
				(Some(Ok(tg::sandbox::control::ClientResponseOutput::Start(reply))), _) => {
					// Trust the index over a holder whose boot the index records as stopped, because the stop of a boot in the index is final, and the holder has not yet learned that its boot ended.
					let indexed = match &output.indexed {
						Some(indexed) => Some(indexed.clone()),
						None => self.try_get_sandbox_from_index(session, id).await?,
					};
					let stopped = indexed
						.as_ref()
						.and_then(|sandbox| sandbox.data.as_ref())
						.is_some_and(|data| {
							data.data.status.is_stopped() && data.data.boot >= reply.data.data.boot
						});
					if stopped {
						output.indexed = indexed;
						tg::sandbox::Status::Stopped
					} else {
						reply.data.data.status
					}
				},
				(Some(Ok(_)), _) => {
					return Err(tg::error!(%id, "expected a start sandbox response"));
				},
				(
					_,
					Some(
						status @ (tg::sandbox::Status::Destroyed
						| tg::sandbox::Status::Destroying
						| tg::sandbox::Status::Stopped),
					),
				) => status,
				(Some(Err(error)), _) => {
					return Err(
						tg::error!(!error, %id, "the start sandbox control request failed"),
					);
				},
				(None, _) => return Ok(None),
			};

			// Reserve the next boot in the index once the index records that the sandbox is stopped, which only one start does, and enqueue it. A boot that its holder is stopping is not stopped in the index yet.
			if matches!(
				status,
				tg::sandbox::Status::Stopped | tg::sandbox::Status::Stopping
			) {
				let stopped = |sandbox: &tangram_index::sandbox::Sandbox| {
					sandbox
						.data
						.as_ref()
						.is_some_and(|data| data.data.status.is_stopped())
				};
				let indexed = match output.indexed {
					Some(indexed) if stopped(&indexed) => Some(indexed),
					_ => {
						// Await the index writes, because the holder's write of the stop may not be applied yet.
						let arg = tg::index::Arg {
							updates: Some(BTreeSet::new()),
							..Default::default()
						};
						session.index(arg).await?.try_last().await?;
						self.try_get_sandbox_from_index(session, id).await?
					},
				};
				if let Some(indexed) = indexed.filter(stopped) {
					if let Some(boot) = self.try_start_stopped_sandbox(session, id, indexed).await?
					{
						break boot;
					}

					// Read the sandbox again, because another start reserved its next boot or a destroy ended it.
					let indexed = self
						.try_get_sandbox_from_index(session, id)
						.await?
						.and_then(|sandbox| sandbox.data)
						.map(|data| data.data.status);
					match indexed {
						Some(tg::sandbox::Status::Stopped) | None => continue,
						Some(indexed) => status = indexed,
					}
				}
			}
			match status {
				tg::sandbox::Status::Destroyed | tg::sandbox::Status::Destroying => {
					return Err(tg::error!(%id, "the sandbox was destroyed"));
				},
				tg::sandbox::Status::Started => return Ok(Some(false)),
				tg::sandbox::Status::Starting => {
					// Wait for the boot that is starting, because this server's runner may still have the state of an earlier boot that stopped.
					if arg.wait {
						let boot = self
							.try_get_sandbox_from_index(session, id)
							.await?
							.and_then(|sandbox| sandbox.data)
							.filter(|data| data.data.status.is_starting())
							.map(|data| data.data.boot);
						if let Some(boot) = boot {
							self.wait_for_sandbox_boot(session, id, boot, &mut wakeups)
								.await?;
						} else {
							self.wait_for_sandbox_start(session, id, &mut wakeups)
								.await?;
						}
					}
					return Ok(Some(false));
				},
				tg::sandbox::Status::Stopped | tg::sandbox::Status::Stopping => {},
			}

			// Wait for the index to record the stop of a boot that is stopping.
			if wakeups.next().await.is_none() {
				return Err(tg::error!("the sandbox status wakeup stream ended"));
			}
		};

		// Wait for the boot to start if requested, because a connection alone does not identify the boot.
		if arg.wait {
			self.wait_for_sandbox_boot(session, id, boot, &mut wakeups)
				.await?;
		}

		Ok(Some(true))
	}

	/// Start the next boot of a sandbox that the index records as stopped, by asking the sandbox's scheduler to start it, which reserves the boot with a write that the index rejects unless the sandbox is still stopped at its boot, so that only one start creates the next boot, and which holds the boot once the write applies. Return `None` if the sandbox is no longer stopped at its boot. The sandbox's scheduler is the scheduler that first queued it.
	async fn try_start_stopped_sandbox(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		indexed: tangram_index::sandbox::Sandbox,
	) -> tg::Result<Option<u64>> {
		// Create the sandbox's arg from its data, and a new control token.
		let data = indexed.data.unwrap().data;
		let stopped_boot = data.boot;
		let boot = stopped_boot + 1;
		let mut arg = tg::sandbox::create::Arg {
			cpu: data.cpu,
			host: None,
			hostname: data.hostname.clone(),
			location: None,
			memory: data.memory,
			mounts: data.mounts.clone(),
			network: data.network.clone(),
			owner: Some(data.owner.clone()),
			storage: data.storage,
			time_to_live: data.time_to_live,
			time_to_stop: data.time_to_stop,
			wait: false,
		};

		// Validate and open the mount sources as the starting caller.
		let mount_fds = session.validate_sandbox_mounts(&mut arg.mounts).await?;
		let parent = session
			.server
			.try_get_request_origin_sandbox(session.context.origin)?
			.map(|sandbox| sandbox.id.clone());
		if let Some(parent) = parent {
			self.validate_sandbox_create_arg_with_parent(session, &arg, &parent)
				.await?;
		}
		let token = session
			.server
			.components
			.authentication
			.create_sandbox_authentication_token(&session.server, id.clone())?;

		// Get the sandbox's scheduler, which is the scheduler that first queued the sandbox, or for a sandbox that its runner's server created on the shortcut path, the scheduler of its runner, because a sandbox and a runner each belong to one scheduler for their whole lives.
		// Require the sandbox with host mounts to start on this server's runner.
		let mut runner = indexed.runner;
		if mount_fds.is_some() {
			let local = session
				.server
				.components
				.runner
				.local_runner_id(&session.server)
				.ok_or_else(|| {
					tg::error!("a server without a local runner cannot mount host paths")
				})?;
			if let Some(placed) = &runner
				&& placed != &local
			{
				return Err(tg::error!(
					%id,
					"cannot mount host paths on another runner"
				));
			}
			runner = Some(local);
		}
		let scheduler = if let Some(scheduler) = indexed.scheduler {
			scheduler
		} else if let Some(runner) = &runner {
			session
				.server
				.index
				.try_get_runner(runner)
				.await
				.map_err(|error| tg::error!(!error, %runner, "failed to get the runner"))?
				.and_then(|runner| runner.scheduler)
				.ok_or_else(|| tg::error!(%id, %runner, "the sandbox's runner has no scheduler"))?
		} else {
			return Err(tg::error!(%id, "the sandbox has no scheduler"));
		};

		// Create the request.
		let owner_ancestors = session
			.server
			.components
			.scheduler
			.get_owner_ancestors(session, &data.owner)
			.await?;
		let request = tangram_server_scheduler_core::EnqueueSandboxRequestArg {
			arg,
			boot,
			created_at: indexed.created_at,
			creator: data.creator.clone(),
			owner: data.owner.clone(),
			owner_ancestors,
			parent: None,
			previous_allocation: data.allocation,
			process: None,
			public: false,
			runner,
			sandbox: id.clone(),
			scheduler: Some(scheduler.clone()),
			token: Some(token),
		};

		// Ask the scheduler to start the boot, which it accepts once the index applied the start's write.
		tangram_server_core::checkpoint!(session.server, "sandbox.start.enqueue", sandbox = %id)
			.await;
		if let Some(mounts) = mount_fds {
			let handoff = tangram_server_runner_core::handoff::Handoff { mounts };
			session
				.server
				.components
				.runner
				.state()
				.handoffs()
				.insert(id.clone(), boot, handoff);
		}
		let result = session
			.server
			.components
			.scheduler
			.try_enqueue_sandbox(
				session,
				request,
				tangram_server_core::scheduler::EnqueueWait::Fail,
			)
			.await;
		let output = match result {
			Ok(output) => output,
			Err(error) => {
				session
					.server
					.components
					.runner
					.state()
					.handoffs()
					.remove(id, boot);
				return Err(tg::error!(!error, %id, "failed to enqueue the sandbox"));
			},
		};
		if !matches!(
			output,
			tangram_server_core::scheduler::EnqueueOutput::Enqueued(_)
		) {
			session
				.server
				.components
				.runner
				.state()
				.handoffs()
				.remove(id, boot);
			return Ok(None);
		}

		Ok(Some(boot))
	}

	pub(crate) async fn wait_for_sandbox_boot(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		boot: u64,
		wakeups: &mut futures::stream::BoxStream<'static, ()>,
	) -> tg::Result<()> {
		let sandboxes = session.server.components.runner.state().sandboxes();
		loop {
			let updated = sandboxes.updated();
			let output = self
				.try_get_sandbox(session, id, tg::sandbox::get::Arg::default())
				.await?
				.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
			let data = output.data;
			if data.status.is_destroyed() || data.status.is_destroying() {
				let error = match data.error {
					Some(tg::Either::Left(data)) => tg::Error::try_from(data).ok(),
					Some(tg::Either::Right(_)) | None => None,
				};
				let error = if let Some(error) = error {
					tg::error!(!error, %id, "the sandbox was destroyed")
				} else {
					tg::error!(%id, "the sandbox was destroyed")
				};
				return Err(error);
			}
			if data.boot == boot {
				match data.status {
					tg::sandbox::Status::Started => return Ok(()),
					tg::sandbox::Status::Stopped | tg::sandbox::Status::Stopping => {
						let error = match data.error {
							Some(tg::Either::Left(data)) => tg::Error::try_from(data).ok(),
							Some(tg::Either::Right(_)) | None => None,
						};
						let error = if let Some(error) = error {
							tg::error!(!error, %id, "the sandbox failed to start")
						} else {
							tg::error!(%id, "the sandbox failed to start")
						};
						return Err(error);
					},
					tg::sandbox::Status::Destroyed
					| tg::sandbox::Status::Destroying
					| tg::sandbox::Status::Starting => {},
				}
			}
			tokio::select! {
				wakeup = wakeups.next() => {
					if wakeup.is_none() {
						return Err(tg::error!("the sandbox status wakeup stream ended"));
					}
				},
				() = updated => {},
			}
		}
	}

	pub(crate) async fn wait_for_sandbox_start(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		wakeups: &mut futures::stream::BoxStream<'static, ()>,
	) -> tg::Result<()> {
		loop {
			let output = self
				.try_get_sandbox(session, id, tg::sandbox::get::Arg::default())
				.await?
				.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
			match output.data.status {
				tg::sandbox::Status::Destroyed | tg::sandbox::Status::Destroying => {
					return Err(tg::error!(%id, "the sandbox was destroyed"));
				},
				tg::sandbox::Status::Started => return Ok(()),
				tg::sandbox::Status::Stopped | tg::sandbox::Status::Stopping => {
					return Err(tg::error!(%id, "the sandbox failed to start"));
				},
				tg::sandbox::Status::Starting => {},
			}
			if wakeups.next().await.is_none() {
				return Err(tg::error!("the sandbox status wakeup stream ended"));
			}
		}
	}

	async fn try_start_sandbox_regions(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::start::Arg,
		regions: &[String],
	) -> tg::Result<Option<bool>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_start_sandbox_region(session, id, arg, region))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(output) = result? else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_start_sandbox_region(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::start::Arg,
		region: &str,
	) -> tg::Result<Option<bool>> {
		let client = session.get_region_session(region).await.map_err(
			|error| tg::error!(!error, region = %region, %id, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::sandbox::start::Arg {
			location: Some(location.clone().into()),
			tokens: arg.tokens.for_location(&location),
			wait: arg.wait,
		};
		let Some(started) = client
			.try_start_sandbox(id, arg)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to start the sandbox"))?
		else {
			return Ok(None);
		};
		Ok(Some(started))
	}

	async fn try_start_sandbox_remotes(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::start::Arg,
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<Option<bool>> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_start_sandbox_remote(session, id, arg, remote))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(output) = result? else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_start_sandbox_remote(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::start::Arg,
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<Option<bool>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, %id, "failed to get the remote client"),
			)?;
		let location = tg::Location::Remote(tg::location::Remote {
			name: remote.name.clone(),
			region: None,
		});
		let arg = tg::sandbox::start::Arg {
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
			tokens: arg.tokens.for_location(&location),
			wait: arg.wait,
		};
		let Some(started) = client.try_start_sandbox(id, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to start the sandbox"),
		)?
		else {
			return Ok(None);
		};
		Ok(Some(started))
	}

	pub(crate) async fn try_start_sandbox_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		id: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let id = id
			.parse::<tg::sandbox::Id>()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the sandbox id"))?;
		let arg = request
			.json_or_default()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		let Some(started) = self
			.try_start_sandbox(session, &id, arg)
			.boxed()
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to start the sandbox"))?
		else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};
		if !started {
			return Ok(http::Response::builder()
				.status(http::StatusCode::CONFLICT)
				.empty()
				.unwrap()
				.boxed_body());
		}

		match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR)) => (),
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		}

		let response = http::Response::builder().empty().unwrap().boxed_body();

		Ok(response)
	}
}
