use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		future::BoxFuture,
		stream::{self, BoxStream, FuturesUnordered},
	},
	num::ToPrimitive as _,
	std::{ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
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

/// The processes of a sandbox from its holder and from the index.
struct Output {
	control: Option<tg::sandbox::control::GetProcessesClientResponseOutput>,

	indexed: Option<tangram_index::sandbox::Sandbox>,

	/// Whether the sandbox's status or processes changed during the read, so that a stream that follows the sandbox reads them again.
	woken: bool,
}

struct GetSandboxProcessesLocalArg<'a> {
	deadline: tokio::time::Instant,
	id: &'a tg::sandbox::Id,
	initial: Option<Output>,
	length: u64,
	position: u64,
	wakeups: Option<&'a mut BoxStream<'static, ()>>,
}

struct LocalProcesses {
	processes: Vec<tg::process::Id>,

	status: tg::sandbox::Status,

	/// Whether the sandbox's status or processes changed during the read, so that a stream that follows the sandbox reads them again.
	woken: bool,
}

impl Component {
	pub async fn try_get_sandbox_processes_stream(
		&self,
		session: &Session,
		sandbox: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
	> {
		let timeout = arg.timeout;
		let output = self
			.try_get_sandbox_processes_stream_inner(session, sandbox, arg)
			.await?
			.map(|stream| {
				tangram_server_core::stream::end_after_timeout(
					stream,
					timeout,
					ControlFlow::Break(tg::sandbox::processes::get::Event::End),
					|event| {
						matches!(
							event,
							ControlFlow::Break(tg::sandbox::processes::get::Event::End)
						)
					},
				)
			});

		// Let tests observe that the request reached the server before it changes what the request observes.
		if output.is_some() {
			let sandbox = sandbox.clone();
			tangram_server_core::checkpoint!(session.server, "sandbox.processes.subscribed", sandbox = %sandbox)
				.await;
		}

		Ok(output)
	}

	async fn try_get_sandbox_processes_stream_inner(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
	> {
		let runner = self
			.try_get_sandbox_processes_runner(session, id, &arg)
			.await;
		if matches!(runner, Ok(Some(_))) {
			return runner;
		}
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Read the local processes without a search.
		let local = if current {
			self.try_get_sandbox_processes_local(session, id, arg.clone(), false)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the sandbox processes"))
		} else {
			Ok(None)
		};
		if matches!(local, Ok(Some(_))) {
			return local;
		}

		// Search locally while trying the regions and then the remotes.
		let local_future = async {
			if !current {
				return Ok(None);
			}
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			self.try_get_sandbox_processes_local(session, id, arg.clone(), true)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the sandbox processes"))
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			self.try_get_sandbox_processes_regions(session, id, arg.clone(), &local.regions)
				.await
				.map_err(|error| {
					tg::error!(
						!error,
						"failed to get the sandbox processes from another region"
					)
				})
		};
		let remotes_future = async {
			self.try_get_sandbox_processes_remotes(session, id, arg.clone(), &locations.remotes)
				.await
				.map_err(|error| {
					tg::error!(!error, "failed to get the sandbox processes from a remote")
				})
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

	async fn try_get_sandbox_processes_runner(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::processes::get::Arg,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
	> {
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
				tg::authorization::permission::sandbox::Permission::Node,
			)
			.await?
		{
			return Ok(None);
		}
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let id = id.clone();
		let arg_ = arg.clone();
		let task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			move |_| async move {
				let result = component
					.try_get_sandbox_processes_runner_task(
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
			}
		});
		let stream = ReceiverStream::new(receiver).attach(task).boxed();
		let stream = match arg.timeout.filter(|timeout| !timeout.is_zero()) {
			Some(timeout) => stream.take_until(tokio::time::sleep(timeout)).boxed(),
			None => stream,
		};
		let stream = stream.with_stopper(session.context.stopper.clone());
		Ok(Some(stream))
	}

	fn try_get_sandbox_processes_runner_task<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		mut arg: tg::sandbox::processes::get::Arg,
		mut runner: crate::Runner,
		sender: tokio::sync::mpsc::Sender<
			tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
		>,
	) -> BoxFuture<'a, tg::Result<()>> {
		async move {
			let mut position = arg.position.unwrap_or(std::io::SeekFrom::Start(0));
			let default_size = session.server.config.sandbox.processes.default_page_size;
			let mut read = 0;
			loop {
				let size = arg
					.size
					.unwrap_or(default_size)
					.min(arg.length.map_or(u64::MAX, |length| length - read));
				let output = session
					.server
					.components
					.runner
					.state()
					.sandboxes()
					.get(runner.index)
					.map(|sandbox| -> tg::Result<_> {
						let length = u64::try_from(sandbox.process_ids.len()).unwrap();
						let position = match position {
							std::io::SeekFrom::Current(seek) | std::io::SeekFrom::End(seek) => {
								length
									.checked_add_signed(seek)
									.ok_or_else(|| tg::error!("invalid position"))?
							},
							std::io::SeekFrom::Start(position) => position,
						};
						let output = sandbox.processes(position, size);
						Ok((position, output.processes, output.status))
					})
					.transpose()?;
				let Some((start, processes, status)) = output else {
					// Resume from the next unread process at the owning location.
					arg.location = Some(runner.location_arg);
					arg.position = Some(position);
					arg.length = arg.length.map(|length| length - read);
					let mut stream = self
						.try_get_sandbox_processes_stream(session, id, arg)
						.boxed()
						.await?
						.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
					while let Some(event) = stream.next().await {
						if sender.send(event).await.is_err() {
							break;
						}
					}
					return Ok(());
				};
				let length = u64::try_from(processes.len()).unwrap();
				position = std::io::SeekFrom::Start(
					start
						.checked_add(length)
						.ok_or_else(|| tg::error!("invalid position"))?,
				);
				read += length;
				if !processes.is_empty() {
					let chunk = tg::sandbox::processes::get::Chunk {
						data: processes,
						position: start,
					};
					if sender
						.send(Ok(ControlFlow::Break(
							tg::sandbox::processes::get::Event::Chunk(chunk),
						)))
						.await
						.is_err()
					{
						return Ok(());
					}
					continue;
				}
				if status.is_destroyed()
					|| arg.length.is_some_and(|length| read >= length)
					|| arg.timeout == Some(Duration::ZERO)
				{
					sender
						.send(Ok(ControlFlow::Break(
							tg::sandbox::processes::get::Event::End,
						)))
						.await
						.ok();
					return Ok(());
				}
				runner.changed.changed().await.ok();
			}
		}
		.boxed()
	}

	async fn try_get_sandbox_processes_local(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
		exhaustive: bool,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
	> {
		let resource = id.clone();
		let permission = tg::authorization::Permission::Sandbox(
			tg::authorization::permission::sandbox::Permission::Node,
		);
		let permissions = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permission)
					.search(exhaustive)
					.resolve_syncs(exhaustive),
			)
			.await?;
		if !permissions.permissions.contains(permission) {
			return Ok(None);
		}

		// Create the wakeups stream.
		let mut wakeups = if arg.timeout == Some(Duration::ZERO) {
			None
		} else {
			let subject = format!("sandboxes.{id}.processes");
			let processes_wakeups = session
				.server
				.messenger
				.subscribe::<()>(subject)
				.await
				.map_err(|error| tg::error!(!error, "failed to subscribe"))?
				.map(|_| ());
			let subject = format!("sandboxes.{id}.status");
			let status_wakeups = session
				.server
				.messenger
				.subscribe::<()>(subject)
				.await
				.map_err(|error| tg::error!(!error, "failed to subscribe"))?
				.map(|_| ());
			let wakeups = stream::select(processes_wakeups, status_wakeups);
			let interval = IntervalStream::new(tokio::time::interval(
				session.server.config.sandbox.processes.wakeup_interval,
			))
			.skip(1)
			.map(|_| ());
			let wakeups = stream::select(wakeups, interval);
			let wakeups = match arg.timeout {
				Some(timeout) => wakeups.take_until(tokio::time::sleep(timeout)).boxed(),
				None => wakeups.boxed(),
			};
			Some(wakeups.with_stopper(session.context.stopper.clone()))
		};

		let position = arg.position.unwrap_or(std::io::SeekFrom::Start(0));
		let default_size = session.server.config.sandbox.processes.default_page_size;
		let size = arg
			.size
			.unwrap_or(default_size)
			.min(arg.length.unwrap_or(u64::MAX));
		let (start, length) = match position {
			std::io::SeekFrom::Start(position) => (position, size),
			std::io::SeekFrom::Current(_) | std::io::SeekFrom::End(_) => (0, 0),
		};
		let deadline = session.server.control_read_deadline();
		let Some(output) = self
			.get_sandbox_processes_local_inner(
				session,
				id,
				start,
				length,
				deadline,
				exhaustive,
				wakeups.as_mut(),
			)
			.await?
		else {
			return Ok(None);
		};
		if output.control.is_none() && output.indexed.is_none() {
			return Ok(None);
		}

		// Read the processes again in the stream if they changed during the read and the stream follows the sandbox.
		let mut arg = arg;
		let initial = match position {
			std::io::SeekFrom::Start(_) => (!(output.woken && wakeups.is_some())).then_some(output),
			std::io::SeekFrom::Current(seek) | std::io::SeekFrom::End(seek) => {
				let length = if let Some(control) = &output.control {
					control.length
				} else {
					session
						.server
						.index
						.try_get_sandbox_processes_count(id)
						.await?
						.ok_or_else(|| tg::error!("missing the sandbox processes"))?
				};
				let position = length
					.checked_add_signed(seek)
					.ok_or_else(|| tg::error!("invalid position"))?;
				arg.position = Some(std::io::SeekFrom::Start(position));
				None
			},
		};

		// Create the channel.
		let (sender, receiver) = tokio::sync::mpsc::channel(1);

		// Spawn the task.
		let component = self.clone();
		let session = session.clone();
		let id = id.clone();
		let task = Task::spawn(|_| async move {
			let result = component
				.try_get_sandbox_processes_local_task(
					&session,
					&id,
					arg,
					sender.clone(),
					wakeups,
					initial,
				)
				.await;
			if let Err(error) = result {
				sender.send(Err(error)).await.ok();
			}
		});

		let stream = ReceiverStream::new(receiver)
			.attach(task)
			.map_ok(ControlFlow::Break)
			.boxed();

		Ok(Some(stream))
	}

	#[expect(clippy::too_many_arguments)]
	async fn get_sandbox_processes_local_inner(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		position: u64,
		length: u64,
		deadline: tokio::time::Instant,
		exhaustive: bool,
		wakeups: Option<&mut BoxStream<'static, ()>>,
	) -> tg::Result<Option<Output>> {
		// Subscribe to the sandbox's status if the caller does not follow the sandbox, so that the request is sent again to a holder that starts the sandbox during the read.
		let mut subscription = None;
		let wakeups = if let Some(wakeups) = wakeups {
			wakeups
		} else {
			let wakeups = self
				.create_sandbox_status_wakeup_stream(session, id, None, None)
				.await?;
			subscription.insert(wakeups)
		};

		// Get the processes from the sandbox's holder or the index.
		let request = tg::sandbox::control::ServerRequestArg::GetProcesses(
			tg::sandbox::control::GetProcessesServerRequestArg { length, position },
		);
		let retry = session.server.config.control.request_retry.clone().into();
		let timeout = session.server.config.control.read_timeout;
		let options = tangram_server_core::control::Options { retry, timeout };
		let arg = crate::holder::Arg {
			checkpoint: None,
			deadline,
			exhaustive,
			id: tangram_server_core::control::id(),
			mode: tangram_server_core::holder::Mode::Read,
			options,
			request,
			wakeups,
		};
		let Some(output) = self
			.request_sandbox_holder(session, id, arg, |_| false)
			.boxed()
			.await?
		else {
			return Ok(None);
		};
		let woken = output.woken;
		let control = output
			.reply
			.and_then(Result::ok)
			.and_then(|reply| reply.try_unwrap_get_processes().ok());
		let output = Output {
			control,
			indexed: output.indexed,
			woken,
		};

		Ok(Some(output))
	}

	async fn try_get_sandbox_processes_local_task(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
		sender: tokio::sync::mpsc::Sender<tg::Result<tg::sandbox::processes::get::Event>>,
		mut wakeups: Option<BoxStream<'static, ()>>,
		mut initial: Option<Output>,
	) -> tg::Result<()> {
		let std::io::SeekFrom::Start(mut position) =
			arg.position.unwrap_or(std::io::SeekFrom::Start(0))
		else {
			return Err(tg::error!(%id, "invalid position"));
		};
		let default_size = session.server.config.sandbox.processes.default_page_size;
		let size = arg.size.unwrap_or(default_size);
		let mut read = 0;

		// Send the events.
		loop {
			// Send as many data events as possible.
			let mut woken = false;
			let status = loop {
				// Determine the size.
				let size = match arg.length {
					None => size,
					Some(length) => size.min(length - read),
				};

				// Read the chunk.
				let deadline = session.server.control_read_deadline();
				let local_arg = GetSandboxProcessesLocalArg {
					deadline,
					id,
					initial: initial.take(),
					length: size,
					position,
					wakeups: wakeups.as_mut(),
				};
				let Some(output) = self.get_sandbox_processes_local(session, local_arg).await?
				else {
					return Ok(());
				};
				woken |= output.woken;

				// If the chunk is empty, then break.
				if output.processes.is_empty() {
					break output.status;
				}
				let chunk = tg::sandbox::processes::get::Chunk {
					data: output.processes,
					position,
				};

				// Update the state.
				let length = chunk.data.len().to_u64().unwrap();
				position = position
					.checked_add(length)
					.ok_or_else(|| tg::error!("invalid position"))?;
				read += length;

				// Send the data.
				let result = sender
					.send(Ok(tg::sandbox::processes::get::Event::Chunk(chunk)))
					.await;
				if result.is_err() {
					return Ok(());
				}
			};

			// If the sandbox is destroyed or the length is reached, then send the end event and break.
			let end = arg.length.is_some_and(|length| read >= length);
			if end || status.is_destroyed() {
				let result = sender
					.send(Ok(tg::sandbox::processes::get::Event::End))
					.await;
				if result.is_err() {
					return Ok(());
				}
				break;
			}

			// Wait for an event before returning to the top of the loop, unless the sandbox's status or processes changed during a read.
			let Some(wakeups) = &mut wakeups else {
				sender
					.send(Ok(tg::sandbox::processes::get::Event::End))
					.await
					.ok();
				break;
			};
			if !woken && wakeups.next().await.is_none() {
				break;
			}
		}

		Ok(())
	}

	async fn get_sandbox_processes_local(
		&self,
		session: &Session,
		arg: GetSandboxProcessesLocalArg<'_>,
	) -> tg::Result<Option<LocalProcesses>> {
		let GetSandboxProcessesLocalArg {
			deadline,
			id,
			initial,
			length,
			position,
			wakeups,
		} = arg;
		let output = if let Some(output) = initial {
			output
		} else {
			let Some(output) = self
				.get_sandbox_processes_local_inner(
					session, id, position, length, deadline, true, wakeups,
				)
				.await?
			else {
				return Ok(None);
			};
			output
		};
		let woken = output.woken;
		if let Some(output) = output.control {
			let output = LocalProcesses {
				processes: output.processes,
				status: output.status,
				woken,
			};
			return Ok(Some(output));
		}
		let sandbox = output
			.indexed
			.ok_or_else(|| tg::error!(%id, "failed to find the sandbox"))?;
		let status = sandbox
			.data
			.ok_or_else(|| tg::error!(%id, "missing the sandbox data"))?
			.data
			.status;
		let processes = session
			.server
			.index
			.try_get_sandbox_processes(id, std::io::SeekFrom::Start(position), length)
			.await?
			.ok_or_else(|| tg::error!("missing the sandbox processes"))?;
		let output = LocalProcesses {
			processes,
			status,
			woken,
		};

		Ok(Some(output))
	}

	async fn try_get_sandbox_processes_regions(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
		regions: &[String],
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
	> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_get_sandbox_processes_region(session, id, arg.clone(), region))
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

	async fn try_get_sandbox_processes_region(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
		region: &str,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
	> {
		let client = session.get_region_session(region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});

		let arg = tg::sandbox::processes::get::Arg {
			location: Some(location.clone().into()),
			..arg
		};
		let Some(stream) = client.try_get_sandbox_processes(id, arg).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the sandbox processes"),
		)?
		else {
			return Ok(None);
		};
		let stream = tangram_server_core::stream::forward(
			stream,
			tg::sandbox::processes::get::Event::Chunk,
			tg::sandbox::processes::get::Event::End,
		);

		Ok(Some(stream))
	}

	async fn try_get_sandbox_processes_remotes(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
	> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_get_sandbox_processes_remote(session, id, arg.clone(), remote))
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

	async fn try_get_sandbox_processes_remote(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
			>,
		>,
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

		let arg = tg::sandbox::processes::get::Arg {
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
			..arg
		};
		let Some(stream) = client.try_get_sandbox_processes(id, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to get the sandbox processes"),
		)?
		else {
			return Ok(None);
		};
		let stream = tangram_server_core::stream::forward(
			stream,
			tg::sandbox::processes::get::Event::Chunk,
			tg::sandbox::processes::get::Event::End,
		);

		Ok(Some(stream))
	}

	pub(crate) async fn try_get_sandbox_processes_stream_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		id: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		// Parse the ID.
		let id = id
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the process id"))?;

		// Get the query.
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
			.try_get_sandbox_processes_stream(session, &id, arg)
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
			tg::sandbox::processes::get::TANGRAM_CONTENT_TYPE,
			tangram_server_core::http::until_closed(stream),
		)
	}
}
