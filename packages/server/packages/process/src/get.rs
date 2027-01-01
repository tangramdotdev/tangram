use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _, future,
		stream::{self, BoxStream, FuturesUnordered},
	},
	std::sync::Mutex,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		authorization::cache,
		location::{await_first_found_of_local_regions_remotes_futures, combine_results},
		process::{TryGetProcessRegionsArg, TryGetProcessRemotesArg},
		verify,
	},
};

mod permissions;

const NODE: tg::authorization::Permission = tg::authorization::Permission::Process(
	tg::authorization::permission::process::Permission::Node,
);

/// A process from a region or remote.
pub(crate) struct RemoteProcess {
	output: tg::process::get::Output,
	trusted: bool,
}

struct TryGetProcessRegionArg<'a> {
	availability: bool,
	id: &'a tg::process::Id,
	metadata: bool,
	region: &'a str,
}

struct TryGetProcessRemoteArg<'a> {
	availability: bool,
	id: &'a tg::process::Id,
	metadata: bool,
	remote: &'a tangram_server_core::location::Remote,
}

impl Component {
	pub async fn try_get_process(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::get::Arg,
	) -> tg::Result<Option<tg::process::get::Output>> {
		let runner = self.try_get_process_runner(session, id, &arg).boxed().await;
		if let Ok(Some(output)) = &runner
			&& !output.data.status.is_finished()
		{
			return runner;
		}
		let mut arg = arg;
		if let Ok(Some(output)) = &runner {
			arg.location = output.location.clone().map(Into::into);
		}

		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Keep the same read and deadline across both verification passes.
		let mut lookup = tangram_server_holder::Lookup::new(|miss| {
			self.try_get_process_local_inner_with_miss(
				session,
				id,
				tangram_server_core::control::id(),
				arg.metadata,
				false,
				Some(miss),
			)
		});
		let mut verification = verify::Output::with_permissions(empty_permissions());
		let local: tg::Result<Option<tg::process::get::Output>> = async {
			if !current {
				return Ok(None);
			}
			let found = lookup.first().await?;
			verification = self
				.authorize_process_get(session, id, true, false)
				.boxed()
				.await?;
			if verification.permissions.contains(NODE)
				&& found
				&& let Some(output) = lookup.finish().await?
			{
				let output = self
					.create_local_process_get_output(
						session,
						id,
						arg.metadata,
						arg.availability,
						verification.clone(),
						output,
					)
					.await?;
				return Ok(Some(output));
			}
			Ok(None)
		}
		.boxed()
		.await;
		let local = match local {
			Ok(Some(output)) => {
				let output = Self::select_process_get_output(output, runner);
				return Ok(Some(output));
			},
			Ok(None) => Ok(()),
			Err(error) => Err(error),
		};

		// Search locally for the missing permission or data while trying the regions and then the remotes, sharing the permissions proven so far.
		let verification = Mutex::new(verification);
		let local_future = async {
			if !current {
				return Ok(None);
			}
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			let output = self
				.try_get_process_local_with_verification(
					session,
					id,
					lookup.finish(),
					arg.metadata,
					arg.availability,
					true,
					&verification,
				)
				.await?;
			Ok(output.map(tg::Either::Left))
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			let regions_arg = TryGetProcessRegionsArg {
				availability: arg.availability,
				id,
				metadata: arg.metadata,
				regions: &local.regions,
			};
			let process = self
				.try_get_process_regions(session, regions_arg)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to get the process from another region"),
				)?;
			Ok(process.map(tg::Either::Right))
		};
		let remotes_future = async {
			let remotes_arg = TryGetProcessRemotesArg {
				availability: arg.availability,
				id,
				metadata: arg.metadata,
				remotes: &locations.remotes,
			};
			let process = self
				.try_get_process_remotes(session, remotes_arg)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to get the process from a remote"),
				)?;
			Ok(process.map(tg::Either::Right))
		};
		let output = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.boxed()
		.await;
		let output = match output {
			Ok(Some(tg::Either::Left(output))) => output,
			Ok(Some(tg::Either::Right(process))) => {
				let verification = verification.into_inner().unwrap();
				self.create_remote_process_get_output(session, verification, process)
					.await?
			},
			Ok(None) => return runner,
			Err(error) => return combine_results(runner, Err(error)),
		};
		let output = Self::select_process_get_output(output, runner);

		Ok(Some(output))
	}

	/// Select the output of the runner that holds the process unless the other output is finished.
	fn select_process_get_output(
		output: tg::process::get::Output,
		runner: tg::Result<Option<tg::process::get::Output>>,
	) -> tg::process::get::Output {
		if output.data.status.is_finished() {
			return output;
		}
		runner.ok().flatten().unwrap_or(output)
	}

	async fn try_get_process_runner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::get::Arg,
	) -> tg::Result<Option<tg::process::get::Output>> {
		let Some(runner) = Self::try_get_process_runner_inner(session, id, arg.location.as_ref())
		else {
			return Ok(None);
		};
		let authorization = self.authorize_process_get(session, id, true, true).await?;
		let permission = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		);
		if !authorization.permissions.contains(permission) {
			return Ok(None);
		}
		let Some(data) = runner.processes.get(id).map(|process| process.data.clone()) else {
			return Ok(None);
		};

		let mut output =
			Self::create_process_get_output(session, data, Some(runner.location.clone()), None);

		let permissions = authorization.permissions;
		let tg::authorization::permission::Set::Process(set) = permissions else {
			unreachable!()
		};
		output.permissions = set;
		Self::cache_process_get_permissions(session, id, permissions, &output).await?;

		// Read index-only fields at the process's original location.
		if arg.metadata || arg.availability {
			let locations = session.locations(Some(&runner.location_arg)).await?;
			let current = locations.local.as_ref().is_some_and(|local| local.current);
			let metadata_future = async {
				if !arg.metadata {
					return Ok(None);
				}
				if current {
					return self
						.try_get_process_metadata_local_with_permissions(session, id, permissions)
						.await;
				}
				let arg = tg::process::metadata::Arg {
					location: Some(runner.location_arg.clone()),
				};
				self.try_get_process_metadata(session, id, arg).await
			};
			let availability_future = async {
				if !arg.availability {
					return Ok(None);
				}
				if current {
					return self
						.try_get_process_availability_local_with_permissions(
							session,
							id,
							permissions,
						)
						.await;
				}
				let arg = tg::process::availability::Arg {
					location: Some(runner.location_arg.clone()),
				};
				self.try_get_process_availability(session, id, arg).await
			};
			(output.metadata, output.availability) =
				future::try_join(metadata_future, availability_future).await?;
		}

		Ok(Some(output))
	}

	pub async fn try_get_process_local_with_permissions(
		&self,
		session: &Session,
		id: &tg::process::Id,
		permissions: tg::authorization::permission::Set,
		metadata: bool,
	) -> tg::Result<Option<tg::process::get::Output>> {
		let node = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		);
		if !permissions.contains(node) {
			tracing::trace!(%id, principal = ?session.context.principal, "authorization denied");
			return Ok(None);
		}
		let Some(mut output) = self
			.try_get_process_local_inner(
				session,
				id,
				tangram_server_core::control::id(),
				metadata,
				true,
			)
			.await?
		else {
			return Ok(None);
		};
		let tg::authorization::permission::Set::Process(set) = permissions else {
			unreachable!()
		};
		output.permissions = set;
		if metadata {
			output.metadata = self
				.try_get_process_metadata_local_with_permissions(session, id, permissions)
				.await?;
		}
		Ok(Some(output))
	}

	#[expect(clippy::too_many_arguments)]
	pub async fn try_get_process_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		request_id: String,
		metadata: bool,
		availability: bool,
		node: Option<tg::process::get::Output>,
		exhaustive: bool,
	) -> tg::Result<Option<tg::process::get::Output>> {
		let verification = verify::Output::with_permissions(empty_permissions());
		let verification = Mutex::new(verification);
		self.try_get_process_local_with_verification(
			session,
			id,
			async {
				match node {
					Some(node) => Ok(Some(node)),
					None => {
						self.try_get_process_local_inner(
							session, id, request_id, metadata, exhaustive,
						)
						.await
					},
				}
			},
			metadata,
			availability,
			exhaustive,
			&verification,
		)
		.await
	}

	/// Get the process locally, verifying only a permission that the caller has not already proven.
	#[expect(clippy::too_many_arguments)]
	async fn try_get_process_local_with_verification(
		&self,
		session: &Session,
		id: &tg::process::Id,
		read: impl Future<Output = tg::Result<Option<tg::process::get::Output>>> + Send,
		metadata: bool,
		availability: bool,

		exhaustive: bool,
		verification: &Mutex<verify::Output>,
	) -> tg::Result<Option<tg::process::get::Output>> {
		// Verify the permission if it is not proven.
		let proven = verification.lock().unwrap().permissions.contains(NODE);
		if !proven {
			let output = self
				.authorize_process_get(session, id, true, exhaustive)
				.boxed()
				.await?;
			let proven = output.permissions.contains(NODE);
			*verification.lock().unwrap() = output;
			if !proven {
				return Ok(None);
			}
		}

		let mut output = read.await?;
		// Wait for the data to arrive through a sync, then read the process again.
		if output.is_none() {
			let storage = tg::storage::Set::Process(tg::process::storage::Set::NODE);
			if session
				.verify(
					verify::Arg::new(id.clone())
						.required(empty_permissions())
						.storage(storage)
						.search(exhaustive)
						.resolve_syncs(exhaustive),
				)
				.boxed()
				.await?
				.outcome
				!= tangram_server_core::authorization::Outcome::Satisfied
			{
				return Ok(None);
			}
			output = self
				.try_get_process_local_inner(
					session,
					id,
					tangram_server_core::control::id(),
					metadata,
					exhaustive,
				)
				.boxed()
				.await?;
		}

		// Create the output.
		let Some(output) = output else {
			return Ok(None);
		};
		let verification = verification.lock().unwrap().clone();
		let output = self
			.create_local_process_get_output(
				session,
				id,
				metadata,
				availability,
				verification,
				output,
			)
			.await?;

		Ok(Some(output))
	}

	async fn create_local_process_get_output(
		&self,
		session: &Session,
		id: &tg::process::Id,
		metadata: bool,
		availability: bool,
		verification: verify::Output,
		mut output: tg::process::get::Output,
	) -> tg::Result<tg::process::get::Output> {
		let permissions = verification.permissions;
		let tg::authorization::permission::Set::Process(set) = permissions else {
			unreachable!()
		};
		output.permissions = set;
		Self::cache_process_get_permissions(session, id, permissions, &output).await?;
		if metadata {
			output.metadata = self
				.try_get_process_metadata_local_with_permissions(session, id, permissions)
				.await?;
		}
		if availability {
			output.availability = self
				.try_get_process_availability_local_with_permissions(session, id, permissions)
				.await?;
		}

		Ok(output)
	}

	/// Combine the permissions proven locally with the permissions from a region or remote, then cache the permissions of its objects and store it.
	pub(crate) async fn create_remote_process_get_output(
		&self,
		session: &Session,
		mut verification: verify::Output,
		process: RemoteProcess,
	) -> tg::Result<tg::process::get::Output> {
		let RemoteProcess {
			mut output,
			trusted,
		} = process;
		let id = output.data.id.clone();

		// Combine the permissions.
		verification
			.permissions
			.insert(tg::authorization::permission::Set::Process(
				output.permissions,
			));
		let tg::authorization::permission::Set::Process(set) = verification.permissions else {
			unreachable!()
		};
		output.permissions = set;

		// Cache the permissions of the process's objects only if the source of its data is trusted, because the data is not verified by its ID.
		if trusted {
			Self::cache_process_get_permissions(session, &id, verification.permissions, &output)
				.await?;
		}

		// Spawn a task to put the process if it is finished and from a remote.
		if output.data.status.is_finished()
			&& output
				.location
				.as_ref()
				.is_some_and(tg::Location::is_remote)
		{
			self.spawn_remote_process_put_task(session, &output.data, output.location.as_ref());
		}

		Ok(output)
	}

	pub(crate) async fn authorize_process_get(
		&self,
		session: &Session,
		id: &tg::process::Id,
		descendants: bool,
		exhaustive: bool,
	) -> tg::Result<tangram_server_core::verify::Output> {
		let resource = id.clone();
		let permission = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		);
		let requested = if descendants {
			Self::process_read_permissions(session)
		} else {
			tg::authorization::permission::process::Set::NODE
		};
		let output = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permission)
					.optional(tg::authorization::permission::Set::Process(requested))
					.search(exhaustive)
					.resolve_syncs(exhaustive),
			)
			.await?;

		Ok(output)
	}

	pub async fn get_process_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		metadata: bool,
	) -> tg::Result<tg::process::get::Output> {
		let output = self
			.try_get_process_local_inner(
				session,
				id,
				tangram_server_core::control::id(),
				metadata,
				true,
			)
			.await?
			.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;

		Ok(output)
	}

	pub(crate) async fn try_get_process_local_inner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		request_id: String,
		metadata: bool,
		exhaustive: bool,
	) -> tg::Result<Option<tg::process::get::Output>> {
		self.try_get_process_local_inner_with_miss(
			session, id, request_id, metadata, exhaustive, None,
		)
		.await
	}
	async fn try_get_process_local_inner_with_miss(
		&self,
		session: &Session,
		id: &tg::process::Id,
		request_id: String,
		metadata: bool,
		exhaustive: bool,
		miss: Option<tokio::sync::oneshot::Sender<()>>,
	) -> tg::Result<Option<tg::process::get::Output>> {
		// Subscribe before reading to avoid missing a status change between the read and subscription.
		let mut wakeups = self
			.create_process_status_wakeup_stream(session, id, None, None)
			.await?;

		// Get the process from its holder or the index. A finished process requires the index, because the holder does not have its log.
		let deadline = session.server.control_read_deadline();
		let arg =
			Self::get_process_holder_arg(session, deadline, request_id, exhaustive, &mut wakeups);
		let index_required = |response: &tg::process::control::ClientResponseOutput| {
			metadata
				|| matches!(
					response,
					tg::process::control::ClientResponseOutput::Get(output)
						if output.data.status.is_finished()
				)
		};
		let output = self
			.request_process_holder_with_miss(session, id, arg, index_required, miss)
			.boxed()
			.await?
			.ok_or_else(|| tg::error!("the process status wakeup stream ended"))?;
		let control = match output.response.and_then(Result::ok) {
			Some(response) => {
				Self::try_get_process_data_from_holder_response(session, id, response).await?
			},
			None => None,
		};

		let (data, location, metadata) = match (control, output.indexed) {
			(None, None) => return Ok(None),
			(None, Some((indexed, indexed_data))) => {
				let Some(data) = indexed_data else {
					return Ok(None);
				};
				let metadata = metadata.then_some(indexed.metadata);
				(data, indexed.location, metadata)
			},
			(Some(data), None) => (data, None, None),
			(Some(data), Some((indexed, indexed_data))) => {
				let data = indexed_data
					.filter(|data| data.status.is_finished())
					.unwrap_or(data);
				let metadata = metadata.then_some(indexed.metadata);
				(data, indexed.location, metadata)
			},
		};
		let output = Self::create_process_get_output(session, data, location, metadata);

		Ok(Some(output))
	}

	/// Create the arg for a get request to the holder of a process, which the index answers when the holder does not.
	pub(super) fn get_process_holder_arg<'a>(
		session: &Session,
		deadline: tokio::time::Instant,
		id: String,
		exhaustive: bool,
		wakeups: &'a mut BoxStream<'static, ()>,
	) -> crate::holder::Arg<'a> {
		let request = tg::process::control::ServerRequestArg::Get(
			tg::process::control::GetServerRequestArg {},
		);
		let retry = session.server.config.control.get_retry.clone().into();
		let timeout = session.server.config.control.read_timeout;
		let options = tangram_server_core::control::Options { retry, timeout };
		crate::holder::Arg {
			checkpoint: Some("process.get"),
			deadline,
			exhaustive,
			id,
			mode: tangram_server_core::holder::Mode::Read,
			options,
			request,
			wakeups,
		}
	}

	/// Get the process's data from its holder's response to a get request.
	pub(super) async fn try_get_process_data_from_holder_response(
		session: &Session,
		id: &tg::process::Id,
		response: tg::process::control::ClientResponseOutput,
	) -> tg::Result<Option<tg::process::Data>> {
		let Ok(output) = response.try_unwrap_get() else {
			return Ok(None);
		};
		output.data.validate_id(id)?;
		let mut data = std::sync::Arc::unwrap_or_clone(output.data);
		if let Some(sync) = &output.sync {
			data = data.without_location();
			Self::cache_process_outcome_sync_permissions(
				session,
				&tg::Principal::Process(id.clone()),
				&data,
				sync,
			)
			.await;
		}
		Ok(Some(data))
	}

	/// Wait for the index to have a process that a read of the index did not find, if the process's holder answers for it, and return whether to read the index again. Verify the caller's permission first, so that the wait does not reveal that the process exists.
	pub(crate) async fn wait_for_new_process(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<bool> {
		// Verify the permission.
		let verification = self
			.authorize_process_get(session, id, false, true)
			.boxed()
			.await?;
		if !verification.permissions.contains(NODE) {
			return Ok(false);
		}

		// Wait for a server to accept the start of a process that this server's runner holds, after which its record is enqueued, unless its control connection fails or the runner abandons its boot.
		let location = tg::Location::Local(tg::location::Local::default()).into();
		let started =
			Self::try_get_process_runner_inner(session, id, Some(&location)).and_then(|runner| {
				let process = runner.processes.get(id)?;
				Some(process.started.clone())
			});
		if let Some(mut started) = started {
			tangram_server_core::checkpoint!(session.server, "process.start.wait", process = %id)
				.await;
			if started.wait_for(|started| *started).await.is_err() {
				return Ok(false);
			}
			session.wait_for_priority_index_writes().await?;
			return Ok(true);
		}

		// Ask the process's holder, whose response shows that the process exists and that its record is enqueued.
		let mut wakeups = self
			.create_process_status_wakeup_stream(session, id, None, None)
			.await?;
		let deadline = session.server.control_read_deadline();
		let request_id = tangram_server_core::control::id();
		let arg = Self::get_process_holder_arg(session, deadline, request_id, true, &mut wakeups);
		let output = self
			.request_process_holder(session, id, arg, |_| false)
			.boxed()
			.await?
			.ok_or_else(|| tg::error!("the process status wakeup stream ended"))?;
		if output.indexed.is_some_and(|(_, data)| data.is_some()) {
			return Ok(true);
		}
		if !matches!(output.response, Some(Ok(_))) {
			return Ok(false);
		}
		session.wait_for_priority_index_writes().await?;

		Ok(true)
	}

	pub(crate) async fn get_process_from_index(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<tangram_index::process::Process> {
		self.try_get_process_from_index(session, id)
			.await?
			.ok_or_else(|| tg::error!(%id, "failed to find the process in the index"))
	}

	pub(crate) async fn try_get_process_from_index(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<Option<tangram_index::process::Process>> {
		if let Some(process) = session.server.index.try_get_process(id).await?
			&& process.status.is_some()
		{
			return Ok(Some(process));
		}

		// Await the index writes, which alone produce a process's status and data.
		session.wait_for_priority_index_writes().await?;

		session.server.index.try_get_process(id).await
	}

	pub(crate) async fn get_process_with_data_from_index(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<(tangram_index::process::Process, Option<tg::process::Data>)> {
		self.try_get_process_with_data_from_index(session, id)
			.await?
			.ok_or_else(|| tg::error!(%id, "failed to find the process in the index"))
	}

	/// Read a process and its data from the index, awaiting indexing on a miss only if the read is exhaustive.
	pub(crate) async fn try_get_process_with_data_from_index_with_exhaustive(
		&self,
		session: &Session,
		id: &tg::process::Id,
		exhaustive: bool,
	) -> tg::Result<Option<(tangram_index::process::Process, Option<tg::process::Data>)>> {
		if exhaustive {
			self.try_get_process_with_data_from_index(session, id).await
		} else {
			session.server.index.try_get_process_with_data(id).await
		}
	}

	pub(crate) async fn try_get_process_with_data_from_index(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<Option<(tangram_index::process::Process, Option<tg::process::Data>)>> {
		// A child link can reach the index before the holder writes the process data.
		if let Some(output) = session.server.index.try_get_process_with_data(id).await? {
			if output.1.is_some() {
				return Ok(Some(output));
			}
			tangram_server_core::checkpoint!(session.server, "process.get.index.incomplete", process = %id).await;
		}

		// Await the index writes, which alone produce a process's status and data.
		session.wait_for_priority_index_writes().await?;

		session.server.index.try_get_process_with_data(id).await
	}

	fn create_process_get_output(
		session: &Session,
		data: tg::process::Data,
		location: Option<tg::Location>,
		metadata: Option<tg::process::Metadata>,
	) -> tg::process::get::Output {
		let location = location.unwrap_or_else(|| {
			tg::Location::Local(tg::location::Local {
				region: session.server.config.region.clone(),
			})
		});
		tg::process::get::Output {
			availability: None,
			data,
			location: Some(location),
			metadata,
			permissions: tg::authorization::permission::process::Set::empty(),
		}
	}

	pub(crate) async fn try_get_process_regions(
		&self,
		session: &Session,
		arg: TryGetProcessRegionsArg<'_>,
	) -> tg::Result<Option<RemoteProcess>> {
		let TryGetProcessRegionsArg {
			availability,
			id,
			metadata,
			regions,
		} = arg;
		let mut futures = regions
			.iter()
			.map(|region| {
				let arg = TryGetProcessRegionArg {
					availability,
					id,
					metadata,
					region,
				};
				self.try_get_process_region(session, arg)
			})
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

		result
	}

	async fn try_get_process_region(
		&self,
		session: &Session,
		arg: TryGetProcessRegionArg<'_>,
	) -> tg::Result<Option<RemoteProcess>> {
		let TryGetProcessRegionArg {
			availability,
			id,
			metadata,
			region,
		} = arg;
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::process::get::Arg {
			availability,
			location: Some(location.clone().into()),
			metadata,
		};
		let Some(mut output) = client.try_get_process(id, arg).await.map_err(
			|error| tg::error!(!error, %id, region = %region, "failed to get the process"),
		)?
		else {
			return Ok(None);
		};
		output.location = Some(location);
		Self::cache_remote_process_permissions(session, &output).await;
		let process = RemoteProcess {
			output,
			trusted: true,
		};
		Ok(Some(process))
	}

	pub(crate) async fn try_get_process_remotes(
		&self,
		session: &Session,
		arg: TryGetProcessRemotesArg<'_>,
	) -> tg::Result<Option<RemoteProcess>> {
		let TryGetProcessRemotesArg {
			availability,
			id,
			metadata,
			remotes,
		} = arg;
		let mut futures = remotes
			.iter()
			.map(|remote| {
				let arg = TryGetProcessRemoteArg {
					availability,
					id,
					metadata,
					remote,
				};
				self.try_get_process_remote(session, arg)
			})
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

		result
	}

	fn spawn_remote_process_put_task(
		&self,
		session: &Session,
		data: &tg::process::Data,
		location: Option<&tg::Location>,
	) {
		let component = self.clone();
		let mut task_session = session.clone();
		task_session.context.stopper = None;
		self.remote_put_tasks
			.spawn(|_| {
				let data = data.clone();
				let id = data.id.clone();
				let location = location.cloned().map(Into::into);

				async move {
					if let Err(error) = component
						.cache_process_remote_task(&task_session, data, location)
						.boxed()
						.await
					{
						tracing::error!(error = %error.trace(), %id, "failed to cache the process");
					}
				}
			})
			.detach();
	}

	async fn cache_process_remote_task(
		&self,
		session: &Session,
		data: tg::process::Data,
		location: Option<tg::location::Arg>,
	) -> tg::Result<()> {
		let arg = tg::process::children::get::Arg {
			location: location.clone(),
			..Default::default()
		};
		let children = session
			.try_get_process_children(&tg::Either::Right(data.id.clone()), arg)
			.await?
			.ok_or_else(|| tg::error!("expected the process to exist"))?
			.map_ok(|chunk| stream::iter(chunk.data).map(Ok::<_, tg::Error>))
			.try_flatten()
			.try_collect()
			.await?;
		let arg = tg::process::put::Arg {
			children: Some(children),
			data,
			location: None,
			public: false,
		};
		let options = tangram_server_process_core::put::Options {
			defer_index: false,
			location: location.and_then(|location| location.to_location()),
			outcome_sync: None,
			sequence: 0,
			store_data: true,
		};
		self.put_process_local(session, arg, options)
			.boxed()
			.await?;

		Ok(())
	}

	async fn try_get_process_remote(
		&self,
		session: &Session,
		arg: TryGetProcessRemoteArg<'_>,
	) -> tg::Result<Option<RemoteProcess>> {
		let TryGetProcessRemoteArg {
			availability,
			id,
			metadata,
			remote,
		} = arg;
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
		let location = remote.local_arg();
		let arg = tg::process::get::Arg {
			availability,
			location: Some(location),
			metadata,
		};
		let Some(mut output) = client.try_get_process(id, arg).await.map_err(
			|error| tg::error!(!error, %id, remote = %remote.name, "failed to get the process"),
		)?
		else {
			return Ok(None);
		};

		// Ignore the permissions from an untrusted remote.
		if !trusted {
			output.permissions = tg::authorization::permission::process::Set::empty();
		}

		output.location = Some(remote.location(output.location.as_ref()));
		Self::cache_remote_process_permissions(session, &output).await;
		let process = RemoteProcess { output, trusted };
		Ok(Some(process))
	}

	/// Cache the permissions from a region or remote, even if the process is then found locally.
	async fn cache_remote_process_permissions(
		session: &Session,
		output: &tg::process::get::Output,
	) {
		let permissions = output
			.permissions
			.iter()
			.map(tg::authorization::Permission::Process);
		session
			.cache_permissions(cache::Arg::new(output.data.id.clone(), permissions))
			.await;
	}

	pub(crate) async fn try_get_process_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		id: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Parse the process id.
		let id = id
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the process id"))?;

		// Get the arg.
		let (arg, _) = request
			.arg::<tg::process::get::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Get the process.
		let Some(output) = self.try_get_process(session, &id, arg).boxed().await? else {
			return Ok(http::Response::builder()
				.status(http::StatusCode::NOT_FOUND)
				.empty()
				.unwrap()
				.boxed_body());
		};

		// Create the response.
		let (content_type, body) = match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::JSON)) => {
				let content_type = mime::APPLICATION_JSON;
				let body = BoxBody::with_json(&output).unwrap();
				(Some(content_type), body)
			},
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		};

		let mut response = http::Response::builder();
		if let Some(content_type) = content_type {
			response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		}
		if let Some(metadata) = &output.metadata {
			response = response.header(
				tg::process::get::METADATA_HEADER,
				deser_json::to_string(metadata).unwrap(),
			);
		}
		if let Some(availability) = &output.availability {
			response = response.header(
				tg::process::get::AVAILABILITY_HEADER,
				deser_json::to_string(availability).unwrap(),
			);
		}
		let response = response.body(body).unwrap();

		Ok(response)
	}
}

fn empty_permissions() -> tg::authorization::permission::Set {
	tg::authorization::permission::Set::Process(tg::authorization::permission::process::Set::empty())
}
