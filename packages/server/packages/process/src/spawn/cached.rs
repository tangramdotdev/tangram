use {
	super::lease::LeaseGuard,
	crate::Component,
	futures::{FutureExt as _, Stream, StreamExt as _, stream::FuturesUnordered},
	num::ToPrimitive as _,
	std::pin::pin,
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::{
		Session, authorization::cache, location::await_first_found_of_local_regions_remotes_futures,
	},
};

type Candidate = (tangram_index::process::Process, tg::process::Data);

enum CandidateOutcome {
	Active,
	Failure,
	Success,
}

struct LocalOutput {
	data: tg::process::Data,
	lease: Option<LeaseGuard>,
}

pub(super) struct Output {
	guard: Option<LeaseGuard>,

	inner: tg::process::spawn::Output,

	/// The sandbox of a cached process that is queued, which may borrow the capacity of the sandbox whose process waits for it.
	pub(super) sandbox: Option<tg::sandbox::Id>,
}

struct TryGetCachedProcessWithMismatchedChecksumLocalArg<'a> {
	candidate_indices: &'a [usize],
	candidates: &'a [Candidate],

	cycle: &'a mut Option<tg::process::Id>,
	public: bool,
	spawn_arg: &'a tg::process::spawn::Arg,
}

impl LocalOutput {
	pub fn into_output(self) -> tg::Result<tg::process::spawn::Output> {
		let outcome = self.try_outcome()?;
		let lease = if outcome.is_some() {
			None
		} else {
			self.lease.map(LeaseGuard::into_lease)
		};
		let output = tg::process::spawn::Output {
			cached: true,
			command: None,
			lease,
			location: Some(tg::Location::Local(tg::location::Local::default())),
			outcome,
			process: tg::Either::Right(self.data.id),
		};
		Ok(output)
	}

	fn try_outcome(&self) -> tg::Result<Option<tg::process::outcome::Data>> {
		if !self.data.status.is_finished() {
			return Ok(None);
		}
		let error = self.data.error();
		let exit = self
			.data
			.exit
			.ok_or_else(|| tg::error!(process = ?self.data.id, "expected the exit to be set"))?;
		Ok(Some(tg::process::outcome::Data {
			checksum: self.data.checksum.actual.clone(),
			error,
			exit,
			output: self.data.output.clone(),
		}))
	}
}

impl Output {
	pub fn new(session: &Session, output: tg::process::spawn::Output) -> Self {
		let guard = LeaseGuard::new(session, &output);
		Self {
			guard,
			inner: output,
			sandbox: None,
		}
	}

	pub fn into_output(mut self) -> tg::process::spawn::Output {
		if let Some(mut guard) = self.guard.take() {
			guard.disarm();
		}
		self.inner
	}

	pub fn process(&self) -> Option<&tg::process::Id> {
		self.inner.process.as_ref().right()
	}
}

impl Component {
	async fn try_get_cached_process_local(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		command: &tg::command::Id,
		candidate: Option<&tg::process::Id>,
	) -> tg::Result<Option<LocalOutput>> {
		match self
			.try_get_cached_process_local_inner(session, arg, command, candidate)
			.await
		{
			Ok(output) => Ok(output),
			Err(error) if matches!(error.code(), Some(tg::error::Code::CycleDetection)) => {
				Err(error)
			},
			Err(error) => {
				tracing::error!(error = %error.trace(), "failed to get a cached process");
				Ok(None)
			},
		}
	}

	async fn try_get_cached_process_local_inner(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		command: &tg::command::Id,
		candidate: Option<&tg::process::Id>,
	) -> tg::Result<Option<LocalOutput>> {
		let public = arg.public && arg.cached == Some(true);

		// List the candidates.
		let candidates = session
			.server
			.index
			.try_get_cached_processes(&command.clone().into())
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to query the index for cached processes")
			})?;
		// A running remote candidate cannot acquire a lease through local process control.
		let candidates = candidates
			.into_iter()
			.filter(|(process, data)| {
				!process
					.location
					.as_ref()
					.is_some_and(tg::Location::is_remote)
					|| data.status.is_finished()
			})
			.collect::<Vec<_>>();

		// Two spawns whose processes are queued must not each cancel themselves for the other, so only the older process counts as a cache hit.
		let candidates = candidates
			.into_iter()
			.filter(|(_, data)| {
				!data.status.is_queued() || candidate.is_none_or(|candidate| &data.id < candidate)
			})
			.collect::<Vec<_>>();
		let mut cycle = None;

		// Try the normal candidates.
		let normal_candidate_indices =
			Self::cached_process_normal_candidate_indices(arg, &candidates);
		let output = self
			.try_get_cached_process_normal_local(
				session,
				arg,
				&candidates,
				&normal_candidate_indices,
				&mut cycle,
				public,
			)
			.await?;
		if output.is_some() {
			return Ok(output);
		}

		// Try the mismatched checksum candidates.
		let mismatched_checksum_candidate_indices =
			Self::cached_process_mismatched_checksum_candidate_indices(arg, &candidates);
		let mismatched_arg = TryGetCachedProcessWithMismatchedChecksumLocalArg {
			candidate_indices: &mismatched_checksum_candidate_indices,
			candidates: &candidates,
			cycle: &mut cycle,
			public,
			spawn_arg: arg,
		};
		let output = Box::pin(
			self.try_get_cached_process_with_mismatched_checksum_local(session, mismatched_arg),
		)
		.await?;
		if output.is_some() {
			return Ok(output);
		}

		// Report a cycle if no candidate succeeded.
		if let Some(child) = cycle {
			let parent = arg.parent.as_ref().unwrap();
			return Err(tg::error!(
				code = tg::error::Code::CycleDetection,
				%child,
				%parent,
				"adding this child process creates a cycle"
			));
		}

		Ok(None)
	}

	fn cached_process_normal_candidate_indices(
		arg: &tg::process::spawn::Arg,
		candidates: &[Candidate],
	) -> Vec<usize> {
		let candidate_outcomes = candidates
			.iter()
			.enumerate()
			.filter(|(_, (_, data))| data.cacheable && data.checksum.expected == arg.checksum)
			.map(|(index, (_, data))| (index, Self::cached_process_outcome(data)));

		Self::prioritize_cached_process_candidate_indices(candidate_outcomes, arg.retry)
	}

	async fn try_get_cached_process_normal_local(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		candidates: &[Candidate],
		candidate_indices: &[usize],
		cycle: &mut Option<tg::process::Id>,
		public: bool,
	) -> tg::Result<Option<LocalOutput>> {
		let batch_size = session.server.config.process.spawn.authorization_batch_size;
		for candidate_indices in candidate_indices.chunks(batch_size) {
			let authorizations = self
				.authorize_cached_process_candidates(session, candidates, candidate_indices, public)
				.await?;
			for (index, authorized) in std::iter::zip(candidate_indices, authorizations) {
				let Some(authorization) = authorized else {
					continue;
				};
				let (process, data) = &candidates[*index];
				let id = &data.id;
				if !self
					.touch_cached_process_if_needed(session, id, process, data)
					.await?
				{
					continue;
				}
				if self
					.cached_process_creates_cycle(session, arg.parent.as_ref(), id)
					.await?
				{
					cycle.get_or_insert_with(|| id.clone());
					continue;
				}
				let output = LocalOutput {
					data: data.clone(),
					lease: None,
				};
				if let Some(output) = self
					.acquire_cached_process_lease(session, output)
					.boxed()
					.await?
				{
					if output.lease.is_some() {
						tangram_server_core::checkpoint!(session.server, "process.spawn.cached.lease.acquire", process = %id).await;
					}
					if !self.put_cached_process_account(session, id).await? {
						continue;
					}
					// Give the caller only the permissions verified for this cache hit.
					if public || matches!(session.context.principal, tg::Principal::Process(_)) {
						let permissions =
							tangram_server_process_core::permission::cached_process_permissions()
								.iter()
								.map(tg::authorization::Permission::Process);
						session
							.cache_permissions(
								cache::Arg::new(id.clone(), permissions)
									.expires_at(authorization.expires_at),
							)
							.await;
					}
					return Ok(Some(output));
				}
			}
		}

		Ok(None)
	}

	fn cached_process_mismatched_checksum_candidate_indices(
		arg: &tg::process::spawn::Arg,
		candidates: &[Candidate],
	) -> Vec<usize> {
		let Some(expected_checksum) = &arg.checksum else {
			return Vec::new();
		};
		let candidate_outcomes = candidates
			.iter()
			.enumerate()
			.filter_map(|(index, (_, data))| {
				let actual_checksum = data.checksum.actual.as_ref()?;
				let source_expected_checksum = data.checksum.expected.as_ref()?;
				if !data.cacheable
					|| source_expected_checksum == actual_checksum
					|| !matches!(
						Self::cached_process_error_code(data),
						Some(tg::error::Code::ChecksumMismatch)
					)
					|| actual_checksum.algorithm() != expected_checksum.algorithm()
				{
					return None;
				}
				let outcome = if actual_checksum == expected_checksum {
					CandidateOutcome::Success
				} else {
					CandidateOutcome::Failure
				};

				Some((index, outcome))
			});

		Self::prioritize_cached_process_candidate_indices(candidate_outcomes, arg.retry)
	}

	async fn try_get_cached_process_with_mismatched_checksum_local(
		&self,
		session: &Session,
		arg: TryGetCachedProcessWithMismatchedChecksumLocalArg<'_>,
	) -> tg::Result<Option<LocalOutput>> {
		let TryGetCachedProcessWithMismatchedChecksumLocalArg {
			candidate_indices,
			candidates,
			cycle,
			public,
			spawn_arg,
		} = arg;
		let batch_size = session.server.config.process.spawn.authorization_batch_size;
		for candidate_indices in candidate_indices.chunks(batch_size) {
			let authorizations = self
				.authorize_cached_process_candidates(session, candidates, candidate_indices, public)
				.await?;
			for (index, authorized) in std::iter::zip(candidate_indices, authorizations) {
				if authorized.is_none() {
					continue;
				}
				let (process, data) = &candidates[*index];
				let source = &data.id;
				if !self
					.touch_cached_process_if_needed(session, source, process, data)
					.await?
				{
					continue;
				}
				if self
					.cached_process_creates_cycle(session, spawn_arg.parent.as_ref(), source)
					.await?
				{
					cycle.get_or_insert_with(|| source.clone());
					continue;
				}
				let children = self
					.try_get_process_children_from_index(session, source, process.set.children)
					.await?;
				let host = data.host.clone();
				let output = Box::pin(self.create_mismatched_checksum_process(
					session,
					spawn_arg,
					&host,
					data.clone(),
					children,
				))
				.await?;

				return Ok(Some(output));
			}
		}

		Ok(None)
	}

	async fn authorize_cached_process_candidates(
		&self,
		session: &Session,
		candidates: &[Candidate],
		candidate_indices: &[usize],
		public: bool,
	) -> tg::Result<Vec<Option<tangram_server_core::verify::Output>>> {
		let permissions = tg::authorization::permission::Set::Process(
			tangram_server_process_core::permission::cached_process_permissions(),
		);
		let principal = if public {
			tg::Principal::Anonymous
		} else {
			self.cache_principal(session).await?
		};
		let args = candidate_indices.iter().map(|index| {
			let (_, data) = &candidates[*index];
			let arg = tangram_server_core::verify::Arg::new(data.id.clone()).required(permissions);
			(principal.to_subject(), arg)
		});
		let authorizations = session
			.server
			.verify_batch(session.context.origin, args)
			.await
			.map_err(|error| tg::error!(!error, "failed to authorize the cached processes"))?;
		let authorized = authorizations
			.into_iter()
			.map(|authorization| {
				authorization
					.permissions
					.contains(permissions)
					.then_some(authorization)
			})
			.collect();

		Ok(authorized)
	}

	async fn cache_principal(&self, session: &Session) -> tg::Result<tg::Principal> {
		let tg::Principal::Process(id) = &session.context.principal else {
			return Ok(session.context.principal.clone());
		};
		let owner = session
			.server
			.components
			.authentication
			.try_get_authenticated_process(session, id)
			.await?
			.ok_or_else(|| tg::error!(%id, "failed to find the authenticated process"))?
			.owner;

		Ok(owner)
	}

	fn prioritize_cached_process_candidate_indices(
		candidate_outcomes: impl IntoIterator<Item = (usize, CandidateOutcome)>,
		retry: bool,
	) -> Vec<usize> {
		let mut active = Vec::new();
		let mut failed = Vec::new();
		let mut successful = Vec::new();
		for (index, outcome) in candidate_outcomes {
			match outcome {
				CandidateOutcome::Active => active.push(index),
				CandidateOutcome::Failure if !retry => failed.push(index),
				CandidateOutcome::Failure => (),
				CandidateOutcome::Success => successful.push(index),
			}
		}
		successful.extend(active);
		successful.extend(failed);

		successful
	}

	fn cached_process_outcome(data: &tg::process::Data) -> CandidateOutcome {
		let failed = data.error.is_some() || data.exit.is_some_and(|exit| exit != 0);
		if failed {
			CandidateOutcome::Failure
		} else if data.status.is_finished() {
			CandidateOutcome::Success
		} else {
			CandidateOutcome::Active
		}
	}

	async fn acquire_cached_process_lease(
		&self,
		session: &Session,
		output: LocalOutput,
	) -> tg::Result<Option<LocalOutput>> {
		if output.data.status.is_finished() {
			return Ok(Some(output));
		}

		// Finish an outstanding acquisition even if another location wins, so the guard can release the lease.
		let component = self.clone();
		let session = session.clone();
		let task = tokio::spawn(async move {
			component
				.acquire_cached_process_lease_task(&session, output)
				.await
		});
		let output = task
			.await
			.map_err(|error| tg::error!(!error, "the lease acquisition task failed"))??;

		Ok(output)
	}

	async fn acquire_cached_process_lease_task(
		&self,
		session: &Session,
		mut output: LocalOutput,
	) -> tg::Result<Option<LocalOutput>> {
		let id = output.data.id.clone();

		let request = tg::process::control::ServerRequestArg::AcquireLease(
			tg::process::control::AcquireLeaseServerRequestArg {
				lease: tg::process::Lease::new(),
			},
		);
		let retry = session.server.config.control.request_retry.clone().into();
		let timeout = session.server.config.control.request_timeout;
		let options = tangram_server_core::control::Options { retry, timeout };
		let location = tg::Location::Local(tg::location::Local::default()).into();
		let runner = Self::try_get_process_runner_inner(session, &id, Some(&location));
		let control = runner.as_ref().and_then(|runner| {
			let process = runner.processes.get(&id)?;
			let data = process
				.data
				.status
				.is_finished()
				.then(|| process.data.clone());
			Some((process.control_sender.clone(), data))
		});
		let response = if let Some((control_sender, data)) = control {
			if let Some(data) = data {
				output.data = data;
				return Ok(output.data.cacheable.then_some(output));
			}
			// Treat a response that this server's runner no longer holds the process as a failure, which reads the finished process.
			match control_sender.send_request(request).await {
				Err(error) => Err(error),
				Ok(response) => response.await.map(|result| {
					result.and_then(|response| match response {
						std::ops::ControlFlow::Break(output) => Ok(output),
						std::ops::ControlFlow::Continue(_) => {
							Err(tg::error!("the runner does not hold the process"))
						},
					})
				}),
			}
		} else {
			// Send the request to the process's holder, which is its scheduler while the process is queued.
			let mut wakeups = self
				.create_process_status_wakeup_stream(
					session,
					&id,
					session.context.stopper.clone(),
					None,
				)
				.await?;
			let arg = crate::holder::Arg {
				checkpoint: None,
				deadline: session.server.control_read_deadline(),
				exhaustive: true,
				id: tangram_server_core::control::id(),
				mode: tangram_server_core::holder::Mode::Write,
				options,
				request,
				wakeups: &mut wakeups,
			};
			let response = self
				.request_process_holder(session, &id, arg, |_| false)
				.boxed()
				.await?
				.ok_or_else(|| tg::error!("the process status wakeup stream ended"))?
				.response;
			match response {
				Some(response) => response.map(Ok),
				None => Err(tg::error!("the process's holder did not respond")),
			}
		};
		let response = match response {
			Err(error) => {
				if let Some(data) = runner.as_ref().and_then(|runner| {
					let process = runner.processes.get(&id)?;
					process
						.data
						.status
						.is_finished()
						.then(|| process.data.clone())
				}) {
					output.data = data;
					return Ok(output.data.cacheable.then_some(output));
				}
				if let Some(process) = self
					.try_get_process_local_inner(
						session,
						&id,
						tangram_server_core::control::id(),
						false,
						true,
					)
					.await?
					&& process.data.status.is_finished()
				{
					output.data = process.data;
					return Ok(output.data.cacheable.then_some(output));
				}
				return Err(tg::error!(!error, process = %id, "failed to acquire a process lease"));
			},
			Ok(response) => response,
		}
		.map_err(
			|error| tg::error!(!error, process = %id, "the acquire process lease request failed"),
		)?;
		let response = response
			.try_unwrap_acquire_lease()
			.map_err(|_| tg::error!("expected an acquire process lease response"))?;
		response.data.validate_id(&id)?;
		output.data = response.data;
		output.lease = response
			.lease
			.map(|lease| LeaseGuard::with_lease(session, id.clone(), lease, Some(location)));
		if !output.data.cacheable || (!output.data.status.is_finished() && output.lease.is_none()) {
			return Ok(None);
		}
		Ok(Some(output))
	}

	async fn cached_process_creates_cycle(
		&self,
		session: &Session,
		parent: Option<&tg::process::Id>,
		child: &tg::process::Id,
	) -> tg::Result<bool> {
		let Some(parent) = parent else {
			return Ok(false);
		};
		let cycle = session
			.server
			.index
			.process_has_ancestor(parent, child)
			.await
			.map_err(
				|error| tg::error!(!error, %parent, %child, "failed to check for a process cycle"),
			)?;

		Ok(cycle)
	}

	fn cached_process_error_code(data: &tg::process::Data) -> Option<tg::error::Code> {
		let Some(error) = &data.error else {
			return None;
		};
		match error {
			tg::Either::Left(data) => data.code,
			tg::Either::Right(_) => None,
		}
	}

	async fn touch_cached_process_if_needed(
		&self,
		session: &Session,
		id: &tg::process::Id,
		process: &tangram_index::process::Process,
		data: &tg::process::Data,
	) -> tg::Result<bool> {
		if !data.status.is_finished() {
			return Ok(true);
		}
		let now = session.server.clock.unix_timestamp();
		let time_to_touch = session.server.config.process.time_to_touch;
		if process.touched_at > now - time_to_touch.as_secs().to_i64().unwrap() {
			return Ok(true);
		}
		let process = session
			.server
			.index
			.touch_process(id, now, time_to_touch)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to touch the process"))?;
		Ok(process.is_some())
	}

	async fn put_cached_process_account(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<bool> {
		let Some(account) = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?
		else {
			return Ok(true);
		};
		let touched_at = session.server.clock.unix_timestamp();
		let process = session
			.server
			.index
			.touch_process_and_put_account(
				id,
				&account,
				touched_at,
				session.server.config.process.time_to_touch,
			)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to own the cached process"))?;

		Ok(process.is_some())
	}

	async fn create_mismatched_checksum_process(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		host: &str,
		source: tg::process::Data,
		children: Option<Vec<tg::process::data::Child>>,
	) -> tg::Result<LocalOutput> {
		let expected_checksum = arg.checksum.clone().unwrap();
		let actual_checksum = source.checksum.actual.clone().unwrap();
		let (exit, error) = if expected_checksum == actual_checksum {
			(0, None)
		} else {
			let error = tg::error::Data {
				code: Some(tg::error::Code::ChecksumMismatch),
				message: Some("checksum mismatch".into()),
				values: [
					("expected".into(), expected_checksum.to_string()),
					("actual".into(), actual_checksum.to_string()),
				]
				.into(),
				..Default::default()
			};
			(1, Some(error))
		};
		let tty = arg
			.tty
			.as_ref()
			.map(|tty| {
				tty.as_ref()
					.right()
					.copied()
					.ok_or_else(|| tg::error!("invalid tty"))
			})
			.transpose()?;
		let now = session.server.clock.unix_timestamp();
		let id = tg::process::Id::new();
		let checksum = tg::process::Checksum {
			actual: Some(actual_checksum),
			expected: Some(expected_checksum),
		};
		let creator = session.context.principal.clone();
		let owner = self.cache_principal(session).await?;
		let data = tg::process::Data {
			cacheable: true,
			checksum,
			command: source.command,
			created_at: now,
			creator,
			debug: arg.debug.clone(),
			error: error.clone().map(|error| tg::Either::Left(Box::new(error))),
			exit: Some(exit),
			finished_at: Some(now),
			host: host.to_owned(),
			id: id.clone(),
			log: None,
			output: source.output,
			owner,
			retry: arg.retry,
			sandbox: None,
			started_at: None,
			status: tg::process::Status::Finished,
			stderr: arg.stderr.clone(),
			stdin: arg.stdin.clone(),
			stdout: arg.stdout.clone(),
			tty,
		};
		let entry = tg::process::put::Arg {
			children,
			data: data.clone(),
			location: None,
			public: false,
		};
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let options = tangram_server_process_core::put::Options {
			defer_index: true,
			location: Some(location),
			outcome_sync: None,
			sequence: 0,
			store_data: true,
		};
		self.put_process_local(session, entry, options)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to store the process"))?;
		Ok(LocalOutput { data, lease: None })
	}

	/// Search the other locations alongside the local cache for a cache-only spawn, or after the local miss for a spawn that may create a process.
	pub(super) async fn try_get_cached_process(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		command: Option<&tg::command::Id>,
	) -> tg::Result<Option<Output>> {
		let local_future = async {
			let Some(command) = command else {
				return Ok(None);
			};
			tangram_server_core::checkpoint!(session.server, "process.spawn.cached.local", command = %command).await;
			self.try_get_cached_process_local_with_lease(session, arg, command, None, None)
				.await
		};
		if !Self::spawn_process_is_cacheable(arg) {
			return local_future.await;
		}
		let locations = session
			.locations(arg.cache_location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the cache locations"))?;
		let regions = locations.local.map_or_else(Vec::new, |local| local.regions);
		let regions_future = async {
			self.try_get_cached_process_regions(session, arg, &regions)
				.await
				.map_err(|error| {
					tg::error!(!error, "failed to get a cached process from another region")
				})
		};
		let remotes_future = async {
			self.try_get_cached_process_remotes(session, arg, &locations.remotes)
				.await
				.map_err(|error| tg::error!(!error, "failed to get a cached process from a remote"))
		};
		let output = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.await?;

		Ok(output)
	}

	pub(super) async fn try_get_cached_process_local_with_lease(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		command: &tg::command::Id,
		location: Option<&tg::Location>,
		exclude: Option<&tg::process::Id>,
	) -> tg::Result<Option<Output>> {
		let output = self
			.try_get_cached_process_local(session, arg, command, exclude)
			.boxed()
			.await
			.map_err(|error| tg::error!(!error, "failed to get a cached process"))?
			.map(|output| -> tg::Result<_> {
				let sandbox = output
					.data
					.sandbox
					.clone()
					.filter(|_| output.data.status.is_queued());
				let mut output = output.into_output()?;
				if let Some(location) = location {
					output.location = Some(location.clone());
				}
				let mut output = Output::new(session, output);
				output.sandbox = sandbox;
				Ok(output)
			})
			.transpose()?;

		Ok(output)
	}

	pub(super) async fn try_get_cached_process_regions(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		regions: &[String],
	) -> tg::Result<Option<Output>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_get_cached_process_region(session, arg, region))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(error) => result = Err(error),
			}
		}
		result
	}

	pub(super) async fn try_get_cached_process_region(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		region: &str,
	) -> tg::Result<Option<Output>> {
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the region client"))?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let mut arg = tg::process::spawn::Arg {
			cached: Some(true),
			cache_location: Some(tg::location::Arg::default()),
			location: Some(location.clone().into()),
			..arg.clone()
		};
		Self::update_spawn_process_arg_for_location(&mut arg);
		let stream = client
			.try_spawn_process(arg)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the cached process"))?;
		Self::try_get_cached_process_from_stream(session, stream, location).await
	}

	pub(super) async fn try_get_cached_process_remotes(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<Option<Output>> {
		let mut futures = FuturesUnordered::new();
		for remote in remotes {
			if let Some(regions) = &remote.regions {
				for region in regions {
					futures.push(self.try_get_cached_process_remote(
						session,
						arg,
						&remote.name,
						Some(region),
					));
				}
			} else {
				futures.push(self.try_get_cached_process_remote(session, arg, &remote.name, None));
			}
		}
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(error) => result = Err(error),
			}
		}
		result
	}

	pub(super) async fn try_get_cached_process_remote(
		&self,
		session: &Session,
		arg: &tg::process::spawn::Arg,
		remote: &str,
		region: Option<&str>,
	) -> tg::Result<Option<Output>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, remote)
			.await
			.map_err(|error| tg::error!(!error, %remote, "failed to get the remote client"))?;

		// Let an unrestricted remote check its own regions without forwarding to its remotes.
		let cache_location = if region.is_none() {
			tg::Location::Local(tg::location::Local::default()).into()
		} else {
			tg::location::Arg::default()
		};
		let mut arg = tg::process::spawn::Arg {
			cached: Some(true),
			cache_location: Some(cache_location),
			location: Some(
				tg::Location::Local(tg::location::Local {
					region: region.map(ToOwned::to_owned),
				})
				.into(),
			),
			parent: None,
			..arg.clone()
		};
		Self::update_spawn_process_arg_for_location(&mut arg);
		let stream = client
			.try_spawn_process(arg)
			.await
			.map_err(|error| tg::error!(!error, %remote, "failed to get the cached process"))?;
		let location = tg::Location::Remote(tg::location::Remote {
			name: remote.to_owned(),
			region: region.map(ToOwned::to_owned),
		});
		Self::try_get_cached_process_from_stream(session, stream, location).await
	}

	async fn try_get_cached_process_from_stream(
		session: &Session,
		stream: impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::process::spawn::Output>>>>
		+ Send
		+ 'static,
		location: tg::Location,
	) -> tg::Result<Option<Output>> {
		// Drain an opened lookup even if it loses, so a lease in the response is released.
		let session = session.clone();
		let task = tokio::spawn(async move {
			let mut stream = pin!(stream);
			while let Some(event) = stream.next().await {
				let Some(mut output) = event?.try_unwrap_output().ok().flatten() else {
					continue;
				};
				Self::update_spawn_process_output_location(&mut output, &location);
				return Ok::<_, tg::Error>(Some(Output::new(&session, output)));
			}
			Ok(None)
		});
		let output = task
			.await
			.map_err(|error| tg::error!(!error, "the cache lookup task failed"))??;

		Ok(output)
	}
}
