use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		future::BoxFuture,
		stream::{self, BoxStream, FuturesUnordered},
	},
	std::sync::{
		Arc, Mutex,
		atomic::{AtomicBool, Ordering},
	},
	tangram_client::prelude::*,
	tangram_futures::future::Ext as _,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::{
		Session,
		location::{
			await_first_found_of_local_regions_remotes_futures,
			await_regions_future_then_remotes_future, combine_results,
		},
	},
};

impl Component {
	pub async fn try_wait_process_future(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>
	{
		let output = self
			.try_wait_process_future_inner(session, process, arg)
			.await?;

		// Let tests observe that the request reached the server before it changes what the request observes.
		if output.is_some() {
			let process = match process {
				tg::Either::Left(nonce) => nonce.to_string(),
				tg::Either::Right(id) => id.to_string(),
			};
			tangram_server_core::checkpoint!(session.server, "process.wait.subscribed", process = %process).await;
		}

		Ok(output)
	}

	async fn try_wait_process_future_inner(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		mut arg: tg::process::wait::Arg,
	) -> tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>
	{
		let mut process = process.clone();
		if self
			.try_resolve_process(session, &mut process, &mut arg.location, &[])
			.await?
			.is_none()
		{
			return Ok(None);
		}
		let tg::Either::Right(id) = &process else {
			return self.try_wait_process_forward(session, &process, arg).await;
		};

		self.try_wait_process_future_with_cancel(session, id, arg, Arc::new(AtomicBool::new(true)))
			.await
	}

	pub(crate) async fn create_wait_process_finished_future_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<BoxFuture<'static, tg::Result<()>>> {
		if let Some(mut runner) = Self::try_get_process_runner_inner(session, id, None) {
			let component = self.clone();
			let session = session.clone();
			let id = id.clone();
			let future = async move {
				loop {
					let status = runner.processes.get(&id).map(|process| process.data.status);
					let Some(status) = status else {
						break;
					};
					if status.is_finished() {
						return Ok(());
					}
					if runner.changed.changed().await.is_err() {
						break;
					}
				}

				let wakeups = component
					.create_process_status_wakeup_stream(&session, &id, None, None)
					.await?;
				let stream =
					component.create_process_data_stream_local(&session, &id, None, Some(wakeups));
				Self::wait_process_finished_stream(stream).await?;

				Ok(())
			}
			.boxed();
			return Ok(future);
		}

		let wakeups = self
			.create_process_status_wakeup_stream(session, id, None, None)
			.await?;
		let stream = self.create_process_data_stream_local(session, id, None, Some(wakeups));
		let future = Self::wait_process_finished_stream(stream).boxed();

		Ok(future)
	}

	async fn wait_process_finished_stream(
		mut stream: BoxStream<'static, tg::Result<tg::process::Data>>,
	) -> tg::Result<()> {
		while let Some(data) = stream.try_next().await? {
			if data.status.is_finished() {
				return Ok(());
			}
		}
		Err(tg::error!(
			"the process status stream ended before the process finished"
		))
	}

	async fn try_wait_process_stream(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> tg::Result<
		Option<impl futures::Stream<Item = tg::Result<tg::process::wait::Event>> + Send + use<>>,
	> {
		let Some(future) = self.try_wait_process_future(session, process, arg).await? else {
			return Ok(None);
		};
		// Send the outcome, if there is one, and then the end event, so that the client can tell a completed wait from a lost connection.
		let stream = stream::once(future).flat_map(|result| {
			let events = match result {
				Ok(Some(outcome)) => vec![
					Ok(tg::process::wait::Event::Outcome(outcome)),
					Ok(tg::process::wait::Event::End),
				],
				Ok(None) => vec![Ok(tg::process::wait::Event::End)],
				Err(error) => vec![Err(error)],
			};
			stream::iter(events)
		});
		Ok(Some(stream))
	}

	pub(super) async fn try_wait_process_future_with_cancel(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::wait::Arg,
		cancel: Arc<AtomicBool>,
	) -> tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>
	{
		// This session owns cancellation; downstream waits only observe the process.
		let mut observe_arg = arg.clone();
		observe_arg.lease = None;
		let attach = |future, location: tg::Location| {
			Self::attach_wait_process_guard(
				session,
				id,
				&arg,
				Some(location.into()),
				cancel,
				future,
			)
		};

		let arg = &observe_arg;
		let process = tg::Either::Right(id.clone());
		let runner = match self.try_wait_process_runner(session, id, arg).await {
			Ok(Some((future, location))) => return Ok(Some(attach(future, location))),
			Ok(None) => Ok(None),
			Err(error) => Err(error),
		};

		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;
		let current = locations.local.as_ref().is_some_and(|local| local.current);

		let local = tg::Location::Local(tg::location::Local::default());

		// Wait for the local process without a search, keeping the permissions that are proven even if its data is missing.
		let permissions = Arc::new(Mutex::new(
			tg::authorization::permission::process::Set::empty(),
		));
		let result = if current {
			self.try_wait_process_local_with_permissions(session, id, false, &permissions)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to wait for the process"))
		} else {
			Ok(None)
		};
		let result = match result {
			Ok(Some(future)) => return Ok(Some(attach(future, local))),
			Ok(None) => Ok(()),
			Err(error) => Err(error),
		};

		// Search locally while trying the regions and then the remotes.
		let local_future = async {
			if !current {
				return Ok(None);
			}
			// Return the error of the pass without a search, because the search would only repeat it.
			result?;
			let future = self
				.try_wait_process_local_with_permissions(session, id, true, &permissions)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to wait for the process"))?;
			Ok(future.map(|future| (future, local)))
		};

		// Cache the permissions of the outcome's objects only if its source is trusted.
		let cache = |future: BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>| {
			let session = session.clone();
			let id = id.clone();
			let permissions = permissions.clone();
			async move {
				let outcome = future.await?;
				if let Some(outcome) = &outcome {
					let permissions = *permissions.lock().unwrap();
					Self::cache_process_outcome_permissions(&session, &id, permissions, outcome)
						.await?;
				}
				Ok(outcome)
			}
			.boxed()
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			let output = self
				.try_wait_process_regions(session, &process, arg.lease, &local.regions)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to wait for the process in another region"),
				)?;
			let output = output.map(|(future, region)| {
				let location = tg::Location::Local(tg::location::Local {
					region: Some(region),
				});
				(cache(future), location)
			});
			Ok(output)
		};
		let remotes_future = async {
			let output = self
				.try_wait_process_remotes(session, &process, arg.lease, &locations.remotes)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to wait for the process on the remote"),
				)?;
			let output = output.map(|(future, remote, trusted)| {
				let future = if trusted { cache(future) } else { future };
				let location = tg::Location::Remote(tg::location::Remote {
					name: remote.name.clone(),
					region: None,
				});
				(future, location)
			});
			Ok(output)
		};
		let output = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.boxed()
		.await;
		let Some((future, location)) = combine_results(runner, output)? else {
			return Ok(None);
		};

		Ok(Some(attach(future, location)))
	}

	async fn try_wait_process_forward(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>
	{
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			let output = self
				.try_wait_process_regions(session, process, arg.lease, &local.regions)
				.await
				.map_err(
					|error| tg::error!(!error, %process, "failed to wait for the process in another region"),
				)?;
			Ok(output.map(|(future, _)| future))
		};
		let remotes_future = async {
			let output = self
				.try_wait_process_remotes(session, process, arg.lease, &locations.remotes)
				.await
				.map_err(
					|error| tg::error!(!error, %process, "failed to wait for the process on the remote"),
				)?;
			Ok(output.map(|(future, _, _)| future))
		};
		let future =
			await_regions_future_then_remotes_future(regions_future, remotes_future).await?;

		Ok(future)
	}

	pub(super) async fn try_wait_process_runner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::wait::Arg,
	) -> tg::Result<
		Option<(
			BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>,
			tg::Location,
		)>,
	> {
		let Some(runner) = Self::try_get_process_runner_inner(session, id, arg.location.as_ref())
		else {
			return Ok(None);
		};
		let mut requested = tg::authorization::permission::process::Set::NODE;
		requested.insert(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS);
		requested.insert(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS);
		let Some(tg::authorization::permission::Set::Process(permissions)) = self
			.authorize_process_runner(session, id, requested)
			.await?
		else {
			return Ok(None);
		};
		let location = runner.location.clone();
		let component = self.clone();
		let session = session.clone();
		let id = id.clone();
		let arg = arg.clone();
		let future = async move {
			component
				.try_wait_process_runner_task(&session, &id, arg, runner, permissions)
				.await
		}
		.boxed();
		Ok(Some((future, location)))
	}

	fn try_wait_process_runner_task<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		mut arg: tg::process::wait::Arg,
		mut runner: crate::Runner,
		permissions: tg::authorization::permission::process::Set,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::outcome::Data>>> {
		async move {
			loop {
				let outcome = runner
					.processes
					.get(id)
					.map(|process| -> tg::Result<_> {
						if !process.data.status.is_finished() {
							return Ok(None);
						}
						let outcome =
							Self::create_process_outcome_data(&process.data, permissions)?;
						Ok(Some(outcome))
					})
					.transpose()?;
				let Some(outcome) = outcome else {
					arg.location = Some(runner.location_arg);
					let Some(future) = self
						.try_wait_process_future(session, &tg::Either::Right(id.clone()), arg)
						.boxed()
						.await?
					else {
						return Ok(None);
					};
					return future.await;
				};
				if let Some(outcome) = outcome {
					Self::cache_process_outcome_permissions(session, id, permissions, &outcome)
						.await?;
					return Ok(Some(outcome));
				}
				runner.changed.changed().await.ok();
			}
		}
		.boxed()
	}

	fn create_process_outcome_data(
		data: &tg::process::Data,
		permissions: tg::authorization::permission::process::Set,
	) -> tg::Result<tg::process::outcome::Data> {
		let exit = data
			.exit
			.ok_or_else(|| tg::error!("expected the exit to be set"))?;
		let mut outcome = tg::process::outcome::Data {
			checksum: data.checksum.actual.clone(),
			error: data.error(),
			exit,
			output: data.output.clone(),
		};

		if !permissions.contains(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS) {
			outcome.error = outcome
				.error
				.map(|error| error.map_left(tg::error::Data::without_location));
		}
		if !permissions.contains(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS) {
			outcome.output = outcome.output.map(tg::value::Data::without_location);
		}
		Ok(outcome)
	}

	pub(super) async fn try_wait_process_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		exhaustive: bool,
	) -> tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>
	{
		let permissions = Mutex::new(tg::authorization::permission::process::Set::empty());
		self.try_wait_process_local_with_permissions(session, id, exhaustive, &permissions)
			.await
	}

	async fn try_wait_process_local_with_permissions(
		&self,
		session: &Session,
		id: &tg::process::Id,
		exhaustive: bool,
		permissions: &Mutex<tg::authorization::permission::process::Set>,
	) -> tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>
	{
		let mut wakeups = self
			.create_process_status_wakeup_stream(session, id, session.context.stopper.clone(), None)
			.await?;
		let mut requested = tg::authorization::permission::process::Set::NODE;
		requested.insert(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS);
		requested.insert(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS);
		let deadline = session.server.control_read_deadline();
		let Some(observation) = self
			.try_get_process_observation_local_with_permissions(
				session,
				id,
				deadline,
				requested,
				exhaustive,
				Some(&mut wakeups),
				permissions,
			)
			.await?
		else {
			return Ok(None);
		};

		let permissions = observation.permissions;

		// Read the process again in the stream if its status changed during the read.
		let initial = (!observation.woken).then_some(observation.data);
		let mut stream = self.create_process_data_stream_local(session, id, initial, Some(wakeups));
		let id = id.clone();
		let session = session.clone();
		let future = async move {
			let process = loop {
				let process = stream.try_next().await?.ok_or_else(|| {
					tg::error!("the process status stream ended before the process finished")
				})?;
				if process.status.is_finished() {
					break process;
				}
			};
			let outcome = Self::create_process_outcome_data(&process, permissions)?;
			Self::cache_process_outcome_permissions(&session, &id, permissions, &outcome).await?;
			Ok(Some(outcome))
		};

		Ok(Some(future.boxed()))
	}

	async fn try_wait_process_regions(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		lease: Option<tg::process::Lease>,
		regions: &[String],
	) -> tg::Result<
		Option<(
			BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>,
			String,
		)>,
	> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_wait_process_region(session, process, lease, region))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(future)) => {
					result = Ok(Some(future));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(future) = result? else {
			return Ok(None);
		};
		Ok(Some(future))
	}

	async fn try_wait_process_region(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		lease: Option<tg::process::Lease>,
		region: &str,
	) -> tg::Result<
		Option<(
			BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>,
			String,
		)>,
	> {
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});

		let arg = tg::process::wait::Arg {
			lease,
			location: Some(location.into()),
		};
		let Some(future) = client.try_wait_process_future(process, arg).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to wait for the process"),
		)?
		else {
			return Ok(None);
		};
		let future = future.boxed();
		Ok(Some((future, region.to_owned())))
	}

	async fn try_wait_process_remotes(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		lease: Option<tg::process::Lease>,
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<
		Option<(
			BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>,
			tangram_server_core::location::Remote,
			bool,
		)>,
	> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_wait_process_remote(session, process, lease, remote))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(future)) => {
					result = Ok(Some(future));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(future) = result? else {
			return Ok(None);
		};
		Ok(Some(future))
	}

	async fn try_wait_process_remote(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		lease: Option<tg::process::Lease>,
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<
		Option<(
			BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>,
			tangram_server_core::location::Remote,
			bool,
		)>,
	> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;
		let trusted = client.trusted();

		let arg = tg::process::wait::Arg {
			lease,
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
		};
		let Some(future) = client.try_wait_process_future(process, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to wait for the process"),
		)?
		else {
			return Ok(None);
		};
		let future = future.boxed();
		Ok(Some((future, remote.clone(), trusted)))
	}

	pub(super) fn attach_wait_process_guard(
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::wait::Arg,
		location: Option<tg::location::Arg>,
		cancel: Arc<AtomicBool>,
		future: BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>,
	) -> BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>> {
		// Remove the parent's child leases when the child finishes.
		let future = if matches!(session.context.principal, tg::Principal::Process(_)) {
			let session = session.clone();
			let child = id.clone();
			async move {
				let result = future.await;
				if matches!(&result, Ok(Some(_))) {
					Self::remove_finished_process_child_lease(&session, &child);
				}
				result
			}
			.boxed()
		} else {
			future
		};

		// If a lease is provided, attach a cancellation guard.
		if let Some(lease) = arg.lease {
			let future = {
				let cancel = cancel.clone();

				async move {
					let result = future.await;
					if matches!(&result, Ok(Some(_))) {
						cancel.store(false, Ordering::SeqCst);
					}
					result
				}
			}
			.boxed();

			// Release the lease even if the request's server is shutting down.
			let mut release_session = session.clone();
			release_session.context.stopper = None;
			let checkpoint_id = id.clone();
			let id = id.clone();
			let server = release_session.server.clone();
			let guard = std::mem::DropGuard::new((), move |()| {
				// Cancel the process if the wait did not complete, after a checkpoint that lets tests observe the decision.
				let cancel = cancel.load(Ordering::SeqCst)
					&& release_session.releases_leases_on_disconnect();
				if !cancel && server.checkpoints.is_none() {
					return;
				}
				let arg = tg::process::cancel::Arg {
					location: location.clone(),
					lease,
				};
				tokio::spawn(async move {
					tangram_server_core::checkpoint!(server, "process.wait.release", process = %id, cancel = %cancel)
						.await;
					if cancel {
						release_session
							.cancel_process(&tg::Either::Right(id.clone()), arg)
							.await
							.ok();
					}
				});
			});
			let server = session.server.clone();
			let future = async move {
				tangram_server_core::checkpoint!(server, "process.wait.attach", process = %checkpoint_id).await;

				future.await
			}
			.boxed();

			future.attach(guard).boxed()
		} else {
			future
		}
	}

	pub(super) fn remove_finished_process_child_lease(session: &Session, child: &tg::process::Id) {
		let tg::Principal::Process(parent) = &session.context.principal else {
			return;
		};
		session
			.server
			.components
			.runner
			.state()
			.try_update_process(parent, |process| {
				if let Some(child) = process.children.get_mut(child) {
					child.lease = None;
					child.location = None;
				}
			});
	}

	pub(crate) async fn try_wait_process_future_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		process: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		// Parse the process.
		let process = process
			.parse::<tg::Either<tg::Nonce, tg::process::Id>>()
			.map_err(|_| tg::error!(argument, "failed to parse the process"))?;

		// Parse the arg.
		let (arg, request) = request
			.arg::<tg::process::wait::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Get the accept header.
		let accept: Option<mime::Mime> = request
			.parse_header(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Get the stream.
		let Some(stream) = self.try_wait_process_stream(session, &process, arg).await? else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};

		// Create the response.
		session.stream_response(
			accept.as_ref(),
			tg::process::wait::TANGRAM_CONTENT_TYPE,
			stream,
		)
	}
}
