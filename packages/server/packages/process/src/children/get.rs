use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		future::BoxFuture,
		stream::{self, BoxStream, FuturesUnordered},
	},
	num::ToPrimitive as _,
	std::{ops::ControlFlow, time::Duration},
	tangram_client::{authorization::permission::process::Permission, prelude::*},
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_messenger::prelude::*,
	tangram_server_core::{
		Session,
		location::{await_first_found_of_local_regions_remotes_futures, combine_results},
		verify,
	},
	tokio_stream::wrappers::{IntervalStream, ReceiverStream},
};

struct Output {
	control: Option<tg::process::control::GetChildrenClientResponseOutput>,

	indexed: Option<tangram_index::process::Process>,

	/// Whether the process's status or children changed during the read, so that a stream that follows the process reads them again.
	woken: bool,
}

struct LocalChildren {
	children: Vec<tg::process::data::Child>,

	status: tg::process::Status,

	/// Whether the process's status or children changed during the read, so that a stream that follows the process reads them again.
	woken: bool,
}

struct GetProcessChildrenLocalArg<'a> {
	deadline: tokio::time::Instant,
	id: &'a tg::process::Id,
	initial: Option<Output>,
	length: u64,
	position: u64,
	wakeups: Option<&'a mut BoxStream<'static, ()>>,
}

impl Component {
	pub async fn try_get_process_children_stream(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
			>,
		>,
	> {
		let timeout = arg.timeout;
		let output = self
			.try_get_process_children_stream_inner(session, process, arg)
			.await?
			.map(|stream| {
				tangram_server_core::stream::end_after_timeout(
					stream,
					timeout,
					ControlFlow::Break(tg::process::children::get::Event::End),
					|event| {
						matches!(
							event,
							ControlFlow::Break(tg::process::children::get::Event::End)
						)
					},
				)
			});

		Ok(output)
	}

	async fn try_get_process_children_stream_inner(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		mut arg: tg::process::children::get::Arg,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
			>,
		>,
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
				self.try_get_process_children_runner(session, id, &arg)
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

		// Read the local children without a search.
		let try_get_local = async |id, exhaustive| {
			let Some(stream) = self
				.try_get_process_children_local(session, id, arg.clone(), exhaustive)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the process children"))?
			else {
				return Ok(None);
			};
			let location = tg::Location::Local(tg::location::Local::default());
			let stream = Self::update_process_children_stream_locations(session, stream, location);
			Ok(Some(stream))
		};
		let local = match &id {
			Some(id) if current => try_get_local(id, false).await,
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
			try_get_local(id, true).await
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			self.try_get_process_children_regions(session, process, arg.clone(), &local.regions)
				.await
				.map_err(|error| {
					tg::error!(
						!error,
						"failed to get the process children from another region"
					)
				})
		};
		let remotes_future = async {
			self.try_get_process_children_remotes(session, process, arg.clone(), &locations.remotes)
				.await
				.map_err(|error| {
					tg::error!(!error, "failed to get the process children from a remote")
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

	async fn try_get_process_children_runner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::children::get::Arg,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
			>,
		>,
	> {
		let Some(runner) = Self::try_get_process_runner_inner(session, id, arg.location.as_ref())
		else {
			return Ok(None);
		};
		let Some(permissions) = self
			.authorize_process_runner(session, id, Self::process_read_permissions(session))
			.await?
		else {
			return Ok(None);
		};
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let stopper = session.context.stopper.clone();
		let component = self.clone();
		let cache_session = session.clone();
		let session = session.clone();
		let id = id.clone();
		let arg_ = arg.clone();
		let task = Task::spawn(|_| async move {
			let result = component
				.try_get_process_children_runner_task(&session, &id, arg_, runner, sender.clone())
				.await;
			if let Err(error) = result {
				sender.send(Err(error)).await.ok();
			}
		});
		let stream = ReceiverStream::new(receiver).attach(task).boxed();
		let stream = Self::cache_process_children_stream(cache_session, permissions, stream);
		let stream = match arg.timeout.filter(|timeout| !timeout.is_zero()) {
			Some(timeout) => stream.take_until(tokio::time::sleep(timeout)).boxed(),
			None => stream,
		};
		let stream = stream.with_stopper(stopper);
		Ok(Some(stream))
	}

	fn try_get_process_children_runner_task<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		mut arg: tg::process::children::get::Arg,
		mut runner: crate::Runner,
		sender: tokio::sync::mpsc::Sender<
			tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
		>,
	) -> BoxFuture<'a, tg::Result<()>> {
		async move {
			let mut position = arg.position.unwrap_or(std::io::SeekFrom::Start(0));
			let default_size = session.server.config.process.children.default_page_size;
			let mut read = 0;
			loop {
				let size = arg
					.size
					.unwrap_or(default_size)
					.min(arg.length.map_or(u64::MAX, |length| length - read));
				let output = runner
					.processes
					.get(id)
					.map(|process| -> tg::Result<_> {
						let length = u64::try_from(process.children.len()).unwrap();
						let position = match position {
							std::io::SeekFrom::Current(seek) | std::io::SeekFrom::End(seek) => {
								length
									.checked_add_signed(seek)
									.ok_or_else(|| tg::error!("invalid position"))?
							},
							std::io::SeekFrom::Start(position) => position,
						};
						let start = usize::try_from(position.min(length)).unwrap();
						let end =
							usize::try_from(position.saturating_add(size).min(length)).unwrap();
						let children = process
							.children
							.get_range(start..end)
							.unwrap()
							.values()
							.map(|child| child.data.clone())
							.collect::<Vec<_>>();
						Ok((position, children, process.data.status))
					})
					.transpose()?;
				let Some((start, children, status)) = output else {
					// Resume from the next unread child at the owning location.
					arg.location = Some(runner.location_arg);
					arg.position = Some(position);
					arg.length = arg.length.map(|length| length - read);
					let mut stream = self
						.try_get_process_children_stream(
							session,
							&tg::Either::Right(id.clone()),
							arg,
						)
						.boxed()
						.await?
						.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;
					while let Some(event) = stream.next().await {
						if sender.send(event).await.is_err() {
							break;
						}
					}
					return Ok(());
				};

				let length = u64::try_from(children.len()).unwrap();
				position = std::io::SeekFrom::Start(
					start
						.checked_add(length)
						.ok_or_else(|| tg::error!("invalid position"))?,
				);
				read += length;
				if !children.is_empty() {
					let chunk = tg::process::children::get::Chunk {
						data: children,
						position: start,
					};
					if sender
						.send(Ok(ControlFlow::Break(
							tg::process::children::get::Event::Chunk(chunk),
						)))
						.await
						.is_err()
					{
						return Ok(());
					}
					continue;
				}
				if status.is_finished()
					|| arg.length.is_some_and(|length| read >= length)
					|| arg.timeout == Some(Duration::ZERO)
				{
					sender
						.send(Ok(ControlFlow::Break(
							tg::process::children::get::Event::End,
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

	async fn try_get_process_children_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::children::get::Arg,
		exhaustive: bool,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
			>,
		>,
	> {
		let permissions = self
			.authorize_process_get(session, id, true, exhaustive)
			.await?;
		let permission = tg::authorization::Permission::Process(Permission::Node);
		if !permissions.permissions.contains(permission) {
			return Ok(None);
		}

		// Create the wakeups stream.
		let mut wakeups = if arg.timeout == Some(Duration::ZERO) {
			None
		} else {
			let subject = format!("processes.{id}.children");
			let children_wakeups = session
				.server
				.messenger
				.subscribe::<()>(subject)
				.await
				.map_err(|error| tg::error!(!error, "failed to subscribe"))?
				.map(|_| ());
			let subject = format!("processes.{id}.status");
			let status_wakeups = session
				.server
				.messenger
				.subscribe::<()>(subject)
				.await
				.map_err(|error| tg::error!(!error, "failed to subscribe"))?
				.map(|_| ());
			let wakeups = stream::select(children_wakeups, status_wakeups);
			let interval = IntervalStream::new(tokio::time::interval(
				session.server.config.process.children.wakeup_interval,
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
		let default_size = session.server.config.process.children.default_page_size;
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
			.get_process_children_local_inner(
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

		// Read the children again in the stream if they changed during the read and the stream follows the process.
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
						.try_get_process_children_count(id)
						.await?
						.ok_or_else(|| tg::error!("missing the process children"))?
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
		let cache_session = session.clone();
		let session = session.clone();
		let id = id.clone();
		let task = Task::spawn(|_| async move {
			let result = component
				.try_get_process_children_local_task(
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
		let stream =
			Self::cache_process_children_stream(cache_session, permissions.permissions, stream);

		Ok(Some(stream))
	}

	fn cache_process_children_stream(
		session: Session,
		permissions: tg::authorization::permission::Set,
		stream: BoxStream<
			'static,
			tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
		>,
	) -> BoxStream<'static, tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>>
	{
		let tg::authorization::permission::Set::Process(permissions) = permissions else {
			unreachable!()
		};
		stream
			.then(move |event| {
				let session = session.clone();
				async move {
					if let Ok(ControlFlow::Break(tg::process::children::get::Event::Chunk(chunk))) =
						&event
					{
						Self::cache_process_children(&session, &chunk.data, permissions).await;
					}
					event
				}
			})
			.boxed()
	}

	async fn cache_process_children(
		session: &Session,
		children: &[tg::process::data::Child],
		permissions: tg::authorization::permission::process::Set,
	) {
		if !session.server.config.verification.permissions.unnamed {
			return;
		}
		let permissions = permissions
			.iter()
			.filter(|permission| {
				*permission != Permission::Parent && *permission == permission.to_subtree()
			})
			.collect::<Vec<_>>();
		if permissions.is_empty() {
			return;
		}
		let verified = verify::Output::with_permissions(
			tg::authorization::permission::Set::Process(permissions.into()),
		);
		for child in children {
			session
				.server
				.cache_verified_permissions(
					&session.context.principal,
					child.process.node.clone(),
					&verified,
				)
				.await;
		}
	}

	pub async fn try_get_process_children_from_index(
		&self,
		session: &Session,
		id: &tg::process::Id,
		children_set: bool,
	) -> tg::Result<Option<Vec<tg::process::data::Child>>> {
		if !children_set {
			return Ok(None);
		}
		let mut children = Vec::new();
		let mut position = 0;
		let length = 256;
		loop {
			let output = session
				.server
				.index
				.try_get_process_children(id, std::io::SeekFrom::Start(position), length)
				.await?
				.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;
			let output_length = u64::try_from(output.len()).unwrap();
			children.extend(output);
			if output_length < length {
				break;
			}
			position += output_length;
		}
		Ok(Some(children))
	}

	#[expect(clippy::too_many_arguments)]
	async fn get_process_children_local_inner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		position: u64,
		length: u64,
		deadline: tokio::time::Instant,
		exhaustive: bool,
		wakeups: Option<&mut BoxStream<'static, ()>>,
	) -> tg::Result<Option<Output>> {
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

		// Get the children from the process's holder or the index, which answers for a process that has its children or that is queued.
		let request = tg::process::control::ServerRequestArg::GetChildren(
			tg::process::control::GetChildrenServerRequestArg { length, position },
		);
		let retry = session.server.config.control.request_retry.clone().into();
		let timeout = session.server.config.control.read_timeout;
		let options = tangram_server_core::control::Options { retry, timeout };
		let arg = crate::holder::Arg {
			checkpoint: Some("process.get"),
			deadline,
			exhaustive,
			id: tangram_server_core::control::id(),
			mode: tangram_server_core::holder::Mode::Read,
			options,
			request,
			wakeups,
		};
		let Some(output) = self
			.request_process_holder(session, id, arg, |_| false)
			.boxed()
			.await?
		else {
			return Ok(None);
		};
		let woken = output.woken;
		let control = output
			.reply
			.and_then(Result::ok)
			.and_then(|reply| reply.try_unwrap_get_children().ok());
		let indexed = if control.is_some() {
			None
		} else {
			output.indexed.map(|(process, _)| process)
		};
		let output = Output {
			control,
			indexed,
			woken,
		};

		Ok(Some(output))
	}

	async fn try_get_process_children_local_task(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::children::get::Arg,
		sender: tokio::sync::mpsc::Sender<tg::Result<tg::process::children::get::Event>>,
		mut wakeups: Option<BoxStream<'static, ()>>,
		mut initial: Option<Output>,
	) -> tg::Result<()> {
		let std::io::SeekFrom::Start(mut position) =
			arg.position.unwrap_or(std::io::SeekFrom::Start(0))
		else {
			return Err(tg::error!(%id, "invalid position"));
		};
		let default_size = session.server.config.process.children.default_page_size;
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
				let children_arg = GetProcessChildrenLocalArg {
					deadline,
					id,
					initial: initial.take(),
					length: size,
					position,
					wakeups: wakeups.as_mut(),
				};
				let Some(output) = self
					.get_process_children_local(session, children_arg)
					.await?
				else {
					return Ok(());
				};
				woken |= output.woken;

				// If the chunk is empty, then break.
				if output.children.is_empty() {
					break output.status;
				}
				let children = output.children;

				let chunk = tg::process::children::get::Chunk {
					data: children,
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
					.send(Ok(tg::process::children::get::Event::Chunk(chunk)))
					.await;
				if result.is_err() {
					return Ok(());
				}
			};

			// If the process is finished or the length is reached, then send the end event and break.
			let end = arg.length.is_some_and(|length| read >= length);
			if end || status.is_finished() {
				let result = sender
					.send(Ok(tg::process::children::get::Event::End))
					.await;
				if result.is_err() {
					return Ok(());
				}
				break;
			}

			// Wait for an event before returning to the top of the loop, unless the process's status or children changed during a read.
			let Some(wakeups) = &mut wakeups else {
				sender
					.send(Ok(tg::process::children::get::Event::End))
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

	async fn get_process_children_local(
		&self,
		session: &Session,
		arg: GetProcessChildrenLocalArg<'_>,
	) -> tg::Result<Option<LocalChildren>> {
		let GetProcessChildrenLocalArg {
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
				.get_process_children_local_inner(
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
			let children = output.children;
			let status = output.status;
			let output = LocalChildren {
				children,
				status,
				woken,
			};
			return Ok(Some(output));
		}
		let process = output
			.indexed
			.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;

		let status = process
			.status
			.ok_or_else(|| tg::error!(%id, "missing the process data"))?;
		let children = session
			.server
			.index
			.try_get_process_children(id, std::io::SeekFrom::Start(position), length)
			.await?
			.ok_or_else(|| tg::error!(%id, "failed to find the process"))?;
		let output = LocalChildren {
			children,
			status,
			woken,
		};

		Ok(Some(output))
	}

	async fn try_get_process_children_regions(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
		regions: &[String],
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
			>,
		>,
	> {
		let mut futures = regions
			.iter()
			.map(|region| {
				self.try_get_process_children_region(session, process, arg.clone(), region)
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

	async fn try_get_process_children_region(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
		region: &str,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
			>,
		>,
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

		let arg = tg::process::children::get::Arg {
			location: Some(location.clone().into()),
			..arg
		};
		let Some(stream) = client
			.try_get_process_children(process, arg)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the process children"),
			)?
		else {
			return Ok(None);
		};
		let stream = tangram_server_core::stream::forward(
			stream,
			tg::process::children::get::Event::Chunk,
			tg::process::children::get::Event::End,
		);
		let stream = Self::update_process_children_stream_locations(session, stream, location);
		Ok(Some(stream))
	}

	async fn try_get_process_children_remotes(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
			>,
		>,
	> {
		let mut futures = remotes
			.iter()
			.map(|remote| {
				self.try_get_process_children_remote(session, process, arg.clone(), remote)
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

	async fn try_get_process_children_remote(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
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

		let location = tg::Location::Remote(tg::location::Remote {
			name: remote.name.clone(),
			region: None,
		});

		let arg = tg::process::children::get::Arg {
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
			..arg
		};
		let Some(stream) = client
			.try_get_process_children(process, arg)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the process children"),
			)?
		else {
			return Ok(None);
		};
		let stream = tangram_server_core::stream::forward(
			stream,
			tg::process::children::get::Event::Chunk,
			tg::process::children::get::Event::End,
		);
		let stream = Self::update_process_children_stream_locations(session, stream, location);
		Ok(Some(stream))
	}

	fn update_process_children_stream_locations(
		session: &Session,
		stream: BoxStream<
			'static,
			tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
		>,
		location: tg::Location,
	) -> BoxStream<'static, tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>>
	{
		let session = session.clone();
		stream
			.map(move |event| {
				let mut event = event?;
				if let ControlFlow::Break(tg::process::children::get::Event::Chunk(chunk)) =
					&mut event
				{
					for child in &mut chunk.data {
						session
							.server
							.components
							.authorization
							.update_process_child_location(child, &location);
					}
				}

				Ok(event)
			})
			.boxed()
	}

	pub(crate) async fn try_get_process_children_stream_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		process: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		// Parse the process.
		let process = process
			.parse::<tg::Either<tg::Nonce, tg::process::Id>>()
			.map_err(|_| tg::error!(argument, "failed to parse the process"))?;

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
			.try_get_process_children_stream(session, &process, arg)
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
			tg::process::children::get::TANGRAM_CONTENT_TYPE,
			tangram_server_core::http::until_closed(stream),
		)
	}
}
