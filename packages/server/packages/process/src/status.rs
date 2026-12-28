use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _,
		future::{self, BoxFuture},
		stream::{self, BoxStream, FuturesUnordered},
	},
	std::{ops::ControlFlow, sync::Mutex, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::{
		stream::Ext as _,
		task::{Stopper, Task},
	},
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_messenger::prelude::*,
	tangram_server_core::{
		Session,
		location::{await_first_found_of_local_regions_remotes_futures, combine_results},
	},
	tokio_stream::wrappers::{IntervalStream, ReceiverStream},
};

/// A process's data and the permissions of the principal that observes it.
pub(super) struct Observation {
	pub data: tg::process::Data,

	pub permissions: tg::authorization::permission::process::Set,

	/// Whether the process's status changed during the read, so that a stream that follows the process reads it again.
	pub woken: bool,
}

/// A process's data from its holder or the index.
struct DataOutput {
	data: Option<tg::process::Data>,

	/// Whether the process's status changed during the read, so that a stream that follows the process reads it again.
	woken: bool,
}

impl Component {
	pub async fn try_get_process_status_stream(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::status::Arg,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
	> {
		let timeout = arg.timeout;
		let output = self
			.try_get_process_status_stream_inner(session, process, arg)
			.await?
			.map(|stream| {
				tangram_server_core::stream::end_after_timeout(
					stream,
					timeout,
					ControlFlow::Break(tg::process::status::Event::End),
					|event| matches!(event, ControlFlow::Break(tg::process::status::Event::End)),
				)
			});

		// Let tests observe that the request reached the server before it changes what the request observes.
		if output.is_some() {
			let process = match process {
				tg::Either::Left(nonce) => nonce.to_string(),
				tg::Either::Right(id) => id.to_string(),
			};
			tangram_server_core::checkpoint!(session.server, "process.status.subscribed", process = %process).await;
		}

		Ok(output)
	}

	async fn try_get_process_status_stream_inner(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		mut arg: tg::process::status::Arg,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
	> {
		let mut process = process.clone();
		if self
			.try_resolve_process(session, &mut process, &mut arg.location, &[])
			.await?
			.is_none()
		{
			return Ok(None);
		}
		let id = process.clone().right();
		let process = &process;
		let runner = match &id {
			Some(id) => {
				self.try_get_process_status_stream_runner(session, id, &arg)
					.await
			},
			None => Ok(None),
		};
		if matches!(runner, Ok(Some(_))) {
			return runner;
		}
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Read the local status without a search.
		let local = match &id {
			Some(id) if current => {
				self.try_get_process_status_stream_local(session, id, &arg, false)
					.await
			},
			_ => Ok(None),
		};
		if matches!(local, Ok(Some(_))) {
			return local;
		}

		// Search locally while trying the regions and then the remotes.
		let local_future = async {
			let (true, Some(id)) = (current, &id) else {
				return Ok(None);
			};
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			self.try_get_process_status_stream_local(session, id, &arg, true)
				.await
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			self.try_get_process_status_stream_regions(
				session,
				process,
				&local.regions,
				arg.timeout,
			)
			.await
			.map_err(
				|error| tg::error!(!error, %process, "failed to get the process status from another region"),
			)
		};
		let remotes_future = async {
			self.try_get_process_status_stream_remotes(
				session,
				process,
				&locations.remotes,
				arg.timeout,
			)
			.await
			.map_err(
				|error| tg::error!(!error, %process, "failed to get the process status from a remote"),
			)
		};
		let stream = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.boxed()
		.await;
		let stream = combine_results(runner, stream)?;

		Ok(stream)
	}

	async fn try_get_process_status_stream_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::status::Arg,
		exhaustive: bool,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
	> {
		let stopper = session.context.stopper.clone();
		let mut wakeups = if arg.timeout == Some(Duration::ZERO) {
			None
		} else {
			Some(
				self.create_process_status_wakeup_stream(session, id, stopper, arg.timeout)
					.await?,
			)
		};
		let deadline = session.server.control_read_deadline();
		let Some(observation) = self
			.try_get_process_observation_local(session, id, deadline, exhaustive, wakeups.as_mut())
			.await?
		else {
			return Ok(None);
		};

		// Read the process again in the stream if its status changed during the read and the stream follows the process.
		let initial = (!(observation.woken && wakeups.is_some())).then_some(observation.data);
		let stream =
			self.create_process_status_stream_local_with_wakeups(session, id, initial, wakeups);

		Ok(Some(stream))
	}

	async fn try_get_process_status_stream_runner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::status::Arg,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
	> {
		let Some(runner) = Self::try_get_process_runner_inner(session, id, arg.location.as_ref())
		else {
			return Ok(None);
		};
		if self
			.authorize_process_runner(
				session,
				id,
				tg::authorization::permission::process::Set::NODE,
			)
			.await?
			.is_none()
		{
			return Ok(None);
		}
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let stopper = session.context.stopper.clone();
		let component = self.clone();
		let session = session.clone();
		let id = id.clone();
		let arg_ = arg.clone();
		let task = Task::spawn(|_| async move {
			let result = component
				.try_get_process_status_stream_runner_task(
					&session,
					&id,
					arg_,
					runner,
					sender.clone(),
				)
				.await;
			if let Err(error) = result {
				sender.send(Err(error)).await.ok();
			}
		});
		let stream = ReceiverStream::new(receiver).attach(task).boxed();
		let stream = match arg.timeout.filter(|timeout| !timeout.is_zero()) {
			Some(timeout) => stream.take_until(tokio::time::sleep(timeout)).boxed(),
			None => stream,
		};
		let stream = stream.with_stopper(stopper);
		Ok(Some(stream))
	}

	fn try_get_process_status_stream_runner_task<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		mut arg: tg::process::status::Arg,
		mut runner: crate::Runner,
		sender: tokio::sync::mpsc::Sender<
			tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>,
		>,
	) -> BoxFuture<'a, tg::Result<()>> {
		async move {
			let mut previous = None;
			loop {
				let status = runner.processes.get(id).map(|process| process.data.status);
				let Some(status) = status else {
					// Resume at the owning location when the runner releases its state.
					arg.location = Some(runner.location_arg);
					let mut stream = self
						.try_get_process_status_stream(session, &tg::Either::Right(id.clone()), arg)
						.boxed()
						.await?
						.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;
					while let Some(event) = stream.next().await {
						let event = event?;
						if let ControlFlow::Break(tg::process::status::Event::Status(status)) =
							&event
						{
							if previous == Some(*status) {
								continue;
							}
							previous = Some(*status);
						}
						if sender.send(Ok(event)).await.is_err() {
							break;
						}
					}
					return Ok(());
				};
				if previous != Some(status) {
					if sender
						.send(Ok(ControlFlow::Break(tg::process::status::Event::Status(
							status,
						))))
						.await
						.is_err()
					{
						return Ok(());
					}
					previous = Some(status);
				}
				if status.is_finished() || arg.timeout == Some(Duration::ZERO) {
					sender
						.send(Ok(ControlFlow::Break(tg::process::status::Event::End)))
						.await
						.ok();
					return Ok(());
				}
				runner.changed.changed().await.ok();
			}
		}
		.boxed()
	}

	pub(super) async fn try_get_process_observation_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		deadline: tokio::time::Instant,
		exhaustive: bool,
		wakeups: Option<&mut BoxStream<'static, ()>>,
	) -> tg::Result<Option<Observation>> {
		let requested = tg::authorization::permission::process::Set::NODE;
		let permissions = Mutex::new(tg::authorization::permission::process::Set::empty());
		self.try_get_process_observation_local_with_permissions(
			session,
			id,
			deadline,
			requested,
			exhaustive,
			wakeups,
			&permissions,
		)
		.await
	}

	/// Observe the process locally, verifying the permissions only if the caller has not already proven that it can read the process.
	#[expect(clippy::too_many_arguments)]
	pub(super) async fn try_get_process_observation_local_with_permissions(
		&self,
		session: &Session,
		id: &tg::process::Id,
		deadline: tokio::time::Instant,
		requested: tg::authorization::permission::process::Set,
		exhaustive: bool,
		wakeups: Option<&mut BoxStream<'static, ()>>,
		permissions: &Mutex<tg::authorization::permission::process::Set>,
	) -> tg::Result<Option<Observation>> {
		let resource = id.clone();
		let required = tg::authorization::permission::Set::Process(
			tg::authorization::permission::process::Set::NODE,
		);
		let requested = tg::authorization::permission::Set::Process(requested);
		let node = tg::authorization::permission::process::Set::NODE;
		let verify_future = async {
			if permissions.lock().unwrap().contains(node) {
				return Ok(());
			}
			let output = session
				.verify(
					tangram_server_core::verify::Arg::new(resource)
						.required(required)
						.optional(requested)
						.search(exhaustive)
						.resolve_syncs(exhaustive),
				)
				.await?;
			if let tg::authorization::permission::Set::Process(set) = output.permissions {
				*permissions.lock().unwrap() = set;
			}
			Ok(())
		};
		let get_future =
			self.try_get_process_data_local(session, id, deadline, exhaustive, wakeups);
		let ((), output) = future::try_join(verify_future, get_future).await?;
		let permissions = *permissions.lock().unwrap();
		if !permissions.contains(node) {
			return Ok(None);
		}

		// Return nothing if the wakeups ended or the process was not found.
		let Some(DataOutput {
			data: Some(data),
			woken,
		}) = output
		else {
			return Ok(None);
		};
		let observation = Observation {
			data,
			permissions,
			woken,
		};

		Ok(Some(observation))
	}

	fn create_process_status_stream_local_with_wakeups(
		&self,
		session: &Session,
		id: &tg::process::Id,
		initial: Option<tg::process::Data>,
		wakeups: Option<BoxStream<'static, ()>>,
	) -> BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>> {
		let once = wakeups.is_none();
		let mut previous = None;
		self.create_process_data_stream_local(session, id, initial, wakeups)
			.flat_map(move |result| {
				let mut events = Vec::new();
				match result {
					Err(error) => events.push(Err(error)),
					Ok(data) => {
						let status = data.status;
						if previous != Some(status) {
							previous = Some(status);
							events.push(Ok(ControlFlow::Break(
								tg::process::status::Event::Status(status),
							)));
						}
						if once || status.is_finished() {
							events.push(Ok(ControlFlow::Break(tg::process::status::Event::End)));
						}
					},
				}
				stream::iter(events)
			})
			.boxed()
	}

	pub(super) fn create_process_data_stream_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		initial: Option<tg::process::Data>,
		wakeups: Option<BoxStream<'static, ()>>,
	) -> BoxStream<'static, tg::Result<tg::process::Data>> {
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let component = self.clone();
		let session = session.clone();
		let id = id.clone();
		let task = Task::spawn(|_| async move {
			let result = component
				.create_process_data_stream_local_task(
					&session,
					&id,
					sender.clone(),
					initial,
					wakeups,
				)
				.await;
			if let Err(error) = result {
				sender.send(Err(error)).await.ok();
			}
		});
		ReceiverStream::new(receiver).attach(task).boxed()
	}

	pub(super) async fn create_process_status_wakeup_stream(
		&self,
		session: &Session,
		id: &tg::process::Id,
		stopper: Option<Stopper>,
		timeout: Option<Duration>,
	) -> tg::Result<BoxStream<'static, ()>> {
		let subject = format!("processes.{id}.status");
		let notifications = session
			.server
			.messenger
			.subscribe::<()>(subject)
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to subscribe to the process status stream")
			})?
			.map(|_| ());
		let interval = IntervalStream::new(tokio::time::interval(
			session.server.config.process.status_wakeup_interval,
		))
		.skip(1)
		.map(|_| ());
		let wakeups = stream::select(notifications, interval);
		let wakeups = match timeout {
			Some(timeout) => wakeups.take_until(tokio::time::sleep(timeout)).boxed(),
			None => wakeups.boxed(),
		};
		let wakeups = wakeups.with_stopper(stopper);

		Ok(wakeups)
	}

	async fn create_process_data_stream_local_task(
		&self,
		session: &Session,
		id: &tg::process::Id,
		sender: tokio::sync::mpsc::Sender<tg::Result<tg::process::Data>>,
		mut initial: Option<tg::process::Data>,
		mut wakeups: Option<BoxStream<'static, ()>>,
	) -> tg::Result<()> {
		loop {
			// Read the process, and stop if the wakeups ended during the read.
			let deadline = session.server.control_read_deadline();
			let (data, woken) = if let Some(initial) = initial.take() {
				(Some(initial), false)
			} else {
				let Some(output) = self
					.try_get_process_data_local(session, id, deadline, true, wakeups.as_mut())
					.await?
				else {
					return Ok(());
				};
				(output.data, output.woken)
			};
			let data = data.ok_or_else(
				|| tg::error!(%id, "failed to find the process while observing its status"),
			)?;

			// Send the data, and stop if the process finished or the stream does not follow the process.
			let finished = data.status.is_finished();
			if sender.send(Ok(data)).await.is_err() || finished {
				return Ok(());
			}
			let Some(wakeups) = &mut wakeups else {
				return Ok(());
			};

			// Wait for the next wakeup, unless the process's status changed during the read.
			if !woken && wakeups.next().await.is_none() {
				return Ok(());
			}
		}
	}

	/// Get a process's data from its holder or the index, sending the request to the holder again on each of the given wakeups, or on the process's status wakeups if none are given. Returns `None` if the wakeups end.
	async fn try_get_process_data_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		deadline: tokio::time::Instant,
		exhaustive: bool,
		wakeups: Option<&mut BoxStream<'static, ()>>,
	) -> tg::Result<Option<DataOutput>> {
		// Subscribe to the process's status if the caller does not follow the process, so that the request is sent again to a holder that starts the process during the read.
		let mut subscription = None;
		let wakeups = if let Some(wakeups) = wakeups {
			wakeups
		} else {
			let wakeups = self
				.create_process_status_wakeup_stream(session, id, None, None)
				.await?;
			subscription.insert(wakeups)
		};

		// Get the process from its holder or the index.
		let arg = Self::get_process_holder_arg(
			session,
			deadline,
			tangram_server_core::control::id(),
			exhaustive,
			wakeups,
		);
		let Some(output) = self
			.request_process_holder(session, id, arg, |_| false)
			.boxed()
			.await?
		else {
			return Ok(None);
		};
		let woken = output.woken;
		let control = match output.reply.and_then(Result::ok) {
			Some(reply) => Self::try_get_process_data_from_holder_reply(session, id, reply).await?,
			None => None,
		};
		let data = match (control, output.indexed) {
			(Some(data), _) => Some(data),
			(None, Some((process, Some(data)))) => {
				let remote = process
					.location
					.as_ref()
					.is_some_and(tg::Location::is_remote);
				(data.status.is_finished() || !remote).then_some(data)
			},
			(None, _) => None,
		};
		let output = DataOutput { data, woken };

		Ok(Some(output))
	}

	async fn try_get_process_status_stream_regions(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		regions: &[String],
		timeout: Option<Duration>,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
	> {
		let mut futures = regions
			.iter()
			.map(|region| {
				self.try_get_process_status_stream_region(session, process, region, timeout)
			})
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(stream)) => {
					result = Ok(Some(stream));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(stream) = result? else {
			return Ok(None);
		};
		Ok(Some(stream))
	}

	async fn try_get_process_status_stream_region(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		region: &str,
		timeout: Option<Duration>,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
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
		let arg = tg::process::status::Arg {
			location: Some(location.clone().into()),
			timeout,
		};
		let Some(stream) = client.try_get_process_status(process, arg).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the process status"),
		)?
		else {
			return Ok(None);
		};
		let stream = tangram_server_core::stream::forward(
			stream,
			tg::process::status::Event::Status,
			tg::process::status::Event::End,
		);

		Ok(Some(stream))
	}

	async fn try_get_process_status_stream_remotes(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		remotes: &[tangram_server_core::location::Remote],
		timeout: Option<Duration>,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
	> {
		let mut futures = remotes
			.iter()
			.map(|remote| {
				self.try_get_process_status_stream_remote(session, process, remote, timeout)
			})
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(stream)) => {
					result = Ok(Some(stream));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(stream) = result? else {
			return Ok(None);
		};
		Ok(Some(stream))
	}

	async fn try_get_process_status_stream_remote(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		remote: &tangram_server_core::location::Remote,
		timeout: Option<Duration>,
	) -> tg::Result<
		Option<BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>>,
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

		let arg = tg::process::status::Arg {
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
			timeout,
		};
		let Some(stream) = client.try_get_process_status(process, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to get the process status"),
		)?
		else {
			return Ok(None);
		};
		let stream = tangram_server_core::stream::forward(
			stream,
			tg::process::status::Event::Status,
			tg::process::status::Event::End,
		);

		Ok(Some(stream))
	}

	pub(crate) async fn try_get_process_status_stream_request(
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
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Get the accept header.
		let accept: Option<mime::Mime> = request
			.parse_header(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Get the stream.
		let Some(stream) = self
			.try_get_process_status_stream(session, &process, arg)
			.await?
		else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};

		// Create the response.
		session.stream_response(
			accept.as_ref(),
			tg::process::status::TANGRAM_CONTENT_TYPE,
			tangram_server_core::http::until_closed(stream),
		)
	}
}
