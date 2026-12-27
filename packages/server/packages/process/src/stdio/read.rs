use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _, future,
		stream::{self, BoxStream, FuturesUnordered},
	},
	num::ToPrimitive as _,
	std::{collections::BTreeSet, io::SeekFrom, ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{
		body::Boxed as BoxBody,
		request::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tangram_messenger::prelude::*,
	tangram_server_core::{
		Session,
		location::{await_first_found_of_local_regions_remotes_attempts, combine_attempts},
	},
	tokio_stream::wrappers::{IntervalStream, ReceiverStream},
	tokio_util::task::AbortOnDropHandle,
};

mod relay;

type Acks = tokio::sync::watch::Receiver<u64>;

type Attempt = tg::Result<
	ControlFlow<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
			>,
		>,
		tg::Error,
	>,
>;

/// A future that waits for a queued process to leave the queued status, and resolves to whether it started.
pub(crate) type Start = future::Shared<future::BoxFuture<'static, tg::Result<bool>>>;

enum Source {
	Log(BTreeSet<tg::process::stdio::Stream>),
	Null,
	Pipe(BTreeSet<tg::process::stdio::Stream>),
}

/// A read of a process's stdio that the process's holder relays, which tracks the read's delivered position, so a failed relay can be replaced by one that resumes without delivering a byte twice.
struct ReadProcessStdioRelay<'a> {
	acks: Acks,
	arg: tg::process::stdio::read::Arg,
	combined: bool,
	length: Option<i64>,
	position: u64,
	sender: &'a tokio::sync::mpsc::Sender<tg::Result<tg::process::stdio::read::ServerMessage>>,
}

impl Component {
	pub async fn try_read_process_stdio(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		mut arg: tg::process::stdio::read::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
				>,
			>,
			tg::Error,
		>,
	> {
		// Resolve the process, claiming the attach's open for a read that starts from the beginning.
		let streams = if arg.position.is_none() && arg.length.is_none() {
			arg.streams.clone()
		} else {
			Vec::new()
		};
		let mut process = process.clone();
		let Some(output) = self
			.try_resolve_process(session, &mut process, &mut arg.location, &streams)
			.await?
		else {
			return Ok(ControlFlow::Break(None));
		};
		let open = output.open;
		let id = process.clone().right();
		let process = &process;
		if arg.streams.is_empty() {
			return Err(tg::error!("expected at least one stdio stream"));
		}
		if arg.id.is_some() {
			let Some(id) = &id else {
				return Err(tg::error!(argument, "expected a process for a relay read"));
			};
			return self
				.try_read_process_stdio_relay(session, id, arg, input)
				.await;
		}

		// Track the position through which the reader acknowledges the read's bytes, so any route to the runner can forward it.
		let start = match arg.position {
			Some(SeekFrom::Start(position)) => position,
			_ => 0,
		};
		let (ack_sender, acks) = tokio::sync::watch::channel(start);
		let ack_task = Task::spawn({
			let server = session.server.clone();
			let id = id.clone();
			move |_| async move {
				let mut input = input;
				while let Some(Ok(tg::process::stdio::read::ClientMessage::Ack {
					position, ..
				})) = input.next().await
				{
					let modified = ack_sender.send_if_modified(|acked| {
						let modified = position > *acked;
						*acked = (*acked).max(position);
						modified
					});
					if modified {
						tangram_server_core::checkpoint!(server, "process.stdio.read.ack", process = ?id, position).await;
					}
				}
			}
		});

		let source = match self
			.try_read_process_stdio_source(session, id.as_ref(), process, arg.clone(), &acks, open)
			.boxed()
			.await?
		{
			ControlFlow::Break(Some(source)) => source,
			ControlFlow::Break(None) => return Ok(ControlFlow::Break(None)),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let stream = Self::read_process_stdio_protocol(session, source)
			.attach(ack_task)
			.boxed();

		Ok(ControlFlow::Break(Some(stream)))
	}

	async fn try_read_process_stdio_source(
		&self,
		session: &Session,
		id: Option<&tg::process::Id>,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		acks: &Acks,
		open: Option<String>,
	) -> Attempt {
		let runner = match id {
			Some(id) => {
				self.try_read_process_stdio_runner(session, id, &arg, acks)
					.await
			},
			None => Ok(None),
		};
		let runner = match runner {
			Ok(Some(stream)) => return Ok(ControlFlow::Break(Some(stream))),
			runner => runner.map(ControlFlow::Break),
		};
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;
		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Read the local stdio without a search.
		let local = match id {
			Some(id) if current => self
				.try_read_process_stdio_local(session, id, arg.clone(), acks, open.clone(), false)
				.await
				.map_err(|error| tg::error!(!error, "failed to read local process stdio")),
			_ => Ok(None),
		};
		let local = match local {
			Ok(Some(stream)) => return Ok(ControlFlow::Break(Some(stream))),
			local => local.map(|_| ()),
		};

		// Search locally while trying the regions and then the remotes.
		let local_attempt = async {
			let (true, Some(id)) = (current, id) else {
				return Ok(ControlFlow::Break(None));
			};
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			let stream = self
				.try_read_process_stdio_local(session, id, arg.clone(), acks, open, true)
				.await
				.map_err(|error| tg::error!(!error, "failed to read local process stdio"))?;
			Ok(ControlFlow::Break(stream))
		};
		let regions_attempt = async {
			let Some(local) = &locations.local else {
				return Ok(ControlFlow::Break(None));
			};
			self.try_read_process_stdio_regions(session, process, arg.clone(), &local.regions, acks)
				.await
				.map_err(|error| {
					tg::error!(!error, "failed to read process stdio from another region")
				})
		};
		let remotes_attempt = async {
			let result = self
				.try_read_process_stdio_remotes(
					session,
					process,
					arg.clone(),
					&locations.remotes,
					acks,
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to read process stdio from a remote"));
			tangram_server_core::checkpoint!(session.server, "process.stdio.read.remotes", process = %process).await;
			result
		};
		let result = await_first_found_of_local_regions_remotes_attempts(
			local_attempt,
			regions_attempt,
			remotes_attempt,
		)
		.boxed()
		.await;

		combine_attempts(runner, result)
	}

	async fn try_read_process_stdio_runner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::stdio::read::Arg,
		acks: &Acks,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
			>,
		>,
	> {
		let Some(control) = self
			.try_get_process_control_runner(
				session,
				id,
				arg.location.as_ref(),
				tg::authorization::permission::process::Set::NODE,
			)
			.await?
		else {
			return Ok(None);
		};
		let source = Self::get_process_stdio_source(&control.data, arg)?;
		let Source::Pipe(streams) = &source else {
			return Ok(None);
		};
		if !self
			.authorize_process_stdio_read(session, id, &source, true)
			.await?
		{
			return Ok(None);
		}
		let mut arg = arg.clone();
		arg.streams = streams.iter().copied().collect();
		let server = session.server.clone();
		let id = id.clone();
		let input = read_process_stdio_acks(acks);
		let stream = stream::once(async move {
			for stream in &arg.streams {
				tangram_server_core::checkpoint!(server, "process.stdio.read.request", process = %id, stream = %stream).await;
			}
			Ok::<_, tg::Error>(control.control_sender.read(arg, input))
		})
		.try_flatten()
		.map_ok(ControlFlow::Break)
		.boxed();

		Ok(Some(stream))
	}

	fn read_process_stdio_protocol(
		session: &Session,
		output: BoxStream<
			'static,
			tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
		>,
	) -> BoxStream<
		'static,
		tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
	> {
		match session.context.stopper.clone() {
			Some(stopper) => output
				.take_until(async move { stopper.wait().await })
				.boxed(),
			None => output,
		}
	}

	async fn try_read_process_stdio_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::stdio::read::Arg,
		acks: &Acks,
		open: Option<String>,
		exhaustive: bool,
	) -> tg::Result<
		Option<
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
			>,
		>,
	> {
		let output = self
			.try_get_process_local(
				session,
				id,
				tangram_server_core::control::id(),
				false,
				false,
				None,
				exhaustive,
			)
			.boxed()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the process"))?;
		let Some(output) = output else {
			return Ok(None);
		};
		let source = Self::get_process_stdio_source(&output.data, &arg)?;
		if matches!(source, Source::Pipe(_))
			&& output
				.location
				.as_ref()
				.is_some_and(tg::Location::is_remote)
		{
			return Ok(None);
		}
		if !self
			.authorize_process_stdio_read(session, id, &source, exhaustive)
			.await?
		{
			if !exhaustive {
				return Ok(None);
			}
			return Err(tg::error!(unauthorized, "unauthorized"));
		}
		if !self
			.can_read_process_stdio(session, id, &output.data, &source, exhaustive)
			.await?
		{
			return Ok(None);
		}
		let mut arg = arg;
		if arg.size == Some(0) {
			return Err(tg::error!("expected a nonzero stdio chunk size"));
		}
		let max = tg::process::stdio::MAX_CHUNK_SIZE as u64;
		arg.size = Some(arg.size.unwrap_or(max).min(max));
		let stream = match source {
			Source::Log(streams) => {
				let mut stream = self
					.try_read_process_stdio_log_local(session, id, arg, streams)
					.await?;

				// Wait for the log index to open before accepting a finished log, then replay the initial position.
				if output.data.status.is_finished() && output.data.log.is_some() {
					let position = stream
						.try_next()
						.await?
						.ok_or_else(|| tg::error!("expected the initial log position"))?;
					stream = stream::once(future::ok(position)).chain(stream).boxed();
				}

				stream
			},
			Source::Null => stream::once(futures::future::ok(ControlFlow::Break(
				tg::process::stdio::read::ServerMessage::Response(
					tg::process::stdio::read::Output::End(tg::process::stdio::End {
						combined_position: 0,
						stream_positions: arg.streams.iter().map(|stream| (*stream, 0)).collect(),
					}),
				),
			)))
			.boxed(),
			Source::Pipe(streams) => {
				// Wait for the start of a process that has not started, so that the read of a process that finishes without starting ends, because no runner will write to it.
				let status = output.data.status;
				let unstarted = status.is_queued()
					|| (status.is_finished() && output.data.started_at.is_none());
				let start = unstarted.then(|| self.create_wait_process_start_future(session, id));
				self.try_read_process_stdio_pipe_local(
					session, id, &arg, streams, acks, open, start,
				)
			},
		};

		Ok(Some(stream))
	}

	/// Check whether a finished process has a readable log or pipe on this server.
	async fn can_read_process_stdio(
		&self,
		session: &Session,
		id: &tg::process::Id,
		data: &tg::process::Data,
		source: &Source,
		exhaustive: bool,
	) -> tg::Result<bool> {
		if !data.status.is_finished() {
			return Ok(true);
		}
		match source {
			Source::Log(_) => {
				let Some(log) = &data.log else {
					return Ok(true);
				};
				let id = tg::object::Id::from(log.clone());
				let object = &session.server.components.object;
				if exhaustive {
					let output = object
						.try_get_object(session, &id, tg::object::get::Arg::default())
						.await?;
					return Ok(output.is_some());
				}

				// Check the local bytes and permission without searching.
				if object
					.try_get_object_local_with_server(&session.server, &id, false)
					.await?
					.is_none()
				{
					return Ok(false);
				}
				let permission = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Node,
				);
				let arg = tangram_server_core::verify::Arg::object_read(id)
					.search(false)
					.syncs(false);
				let authorized = session.verify(arg).await?;

				Ok(authorized.permissions.contains(permission))
			},
			Source::Null => Ok(true),
			Source::Pipe(_) => {
				if data.started_at.is_none() {
					return Ok(true);
				}

				// Skip a copy of the process because only the holder records its boot.
				let (process, _) = self.get_process_with_data_from_index(session, id).await?;
				Ok(process.boot.is_some())
			},
		}
	}

	async fn authorize_process_stdio_read(
		&self,
		session: &Session,
		id: &tg::process::Id,
		source: &Source,
		exhaustive: bool,
	) -> tg::Result<bool> {
		let Source::Pipe(streams) = source else {
			return Ok(true);
		};
		let stdin = streams.contains(&tg::process::stdio::Stream::Stdin);
		let output = streams
			.iter()
			.any(|stream| !matches!(stream, tg::process::stdio::Stream::Stdin));
		match (stdin, output) {
			(true, false) => Ok(matches!(
					&session.context.principal,
					tg::Principal::Process(process) if process == id
			)),
			(false, _) => {
				let permission = tg::authorization::Permission::Process(
					tg::authorization::permission::process::Permission::Parent,
				);
				let resource = id.clone();
				let authorized = session
					.verify(
						tangram_server_core::verify::Arg::new(resource)
							.required(permission)
							.search(exhaustive)
							.syncs(exhaustive),
					)
					.await?;
				Ok(authorized.permissions.contains(permission))
			},
			(true, true) => Err(tg::error!(
				"cannot read stdin and stdout or stderr in a single request"
			)),
		}
	}

	async fn try_read_process_stdio_log_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::stdio::read::Arg,
		streams: BTreeSet<tg::process::stdio::Stream>,
	) -> tg::Result<
		BoxStream<
			'static,
			tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
		>,
	> {
		let (sender, receiver) = async_channel::bounded(1);
		let component = self.clone();
		let session = session.clone();
		let id = id.clone();
		let task = Task::spawn(move |_| async move {
			let result = component
				.try_read_process_stdio_log_local_task(&session, &id, arg, streams, sender.clone())
				.boxed()
				.await;
			if let Err(error) = result {
				sender.send(Err(error)).await.ok();
			}
		});

		// Resume a log read from the acknowledged position if the cache becomes unavailable.
		let stream = receiver
			.attach(task)
			.map(|item| {
				item.map(ControlFlow::Break)
					.or_else(tangram_server_core::http::retry_unavailable)
			})
			.boxed();

		Ok(stream)
	}

	async fn try_read_process_stdio_log_local_task(
		&self,
		session: &Session,
		id: &tg::process::Id,
		mut arg: tg::process::stdio::read::Arg,
		streams: BTreeSet<tg::process::stdio::Stream>,
		sender: async_channel::Sender<tg::Result<tg::process::stdio::read::ServerMessage>>,
	) -> tg::Result<()> {
		let mut wakeups = if arg.timeout == Some(Duration::ZERO) {
			None
		} else {
			let mut wakeups: Vec<BoxStream<'static, ()>> = Vec::new();
			let subject = format!("processes.{id}.log");
			let log_wakeups = session
				.server
				.messenger
				.subscribe::<()>(subject)
				.await
				.map_err(|error| tg::error!(!error, "failed to subscribe"))?
				.map(|_| ())
				.boxed();
			wakeups.push(log_wakeups);
			let subject = format!("processes.{id}.status");
			let status_wakeups = session
				.server
				.messenger
				.subscribe::<()>(subject)
				.await
				.map_err(|error| tg::error!(!error, "failed to subscribe"))?
				.map(|_| ())
				.boxed();
			wakeups.push(status_wakeups);
			for &stream in &streams {
				let subject = format!("processes.{id}.{stream}.close");
				let close_wakeups = session
					.server
					.messenger
					.subscribe::<()>(subject)
					.await
					.map_err(|error| tg::error!(!error, "failed to subscribe"))?
					.map(|_| ())
					.boxed();
				wakeups.push(close_wakeups);
			}
			let interval = IntervalStream::new(tokio::time::interval(
				session.server.config.process.stdio.wakeup_interval,
			))
			.skip(1)
			.map(|_| ())
			.boxed();
			wakeups.push(interval);
			let wakeups = stream::select_all(wakeups);
			let wakeups = match arg.timeout {
				Some(timeout) => wakeups.take_until(tokio::time::sleep(timeout)).boxed(),
				None => wakeups.boxed(),
			};

			Some(wakeups)
		};
		let mut delivered = false;
		let mut positioned = false;
		let mut outcome = None;
		'outer: loop {
			let (_, data) = self
				.get_process_with_data_from_index(session, id)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the process"))?;
			let data = data.ok_or_else(|| tg::error!(%id, "missing the process data"))?;
			// Read the completion marker before draining so every committed chunk is visible.
			let end =
				if data.log.is_some() {
					None
				} else if data.status.is_finished() && data.started_at.is_none() {
					Some(tg::process::stdio::End {
						combined_position: 0,
						stream_positions: [
							(tg::process::stdio::Stream::Stderr, 0),
							(tg::process::stdio::Stream::Stdout, 0),
						]
						.into(),
					})
				} else if data.status.is_finished() {
					let streams = BTreeSet::from([
						tg::process::stdio::Stream::Stderr,
						tg::process::stdio::Stream::Stdout,
					]);
					let arg = tangram_cache::log::length::Arg {
						process: id.clone(),
						streams,
					};
					let (end, length) = tokio::try_join!(
						session.server.cache.try_get_log_end(id),
						session.server.cache.try_get_log_length(arg),
					)
					.map_err(|error| tg::error!(!error, "failed to get the log state"))?;
					if let Some(end) = end {
						Some(tg::process::stdio::End {
							combined_position: end.position,
							stream_positions: [
								(tg::process::stdio::Stream::Stderr, end.stderr_position),
								(tg::process::stdio::Stream::Stdout, end.stdout_position),
							]
							.into(),
						})
					} else if length.unwrap_or_default() == 0 {
						if delivered {
							return Err(tg::error!("the process log expired"));
						}
						Some(tg::process::stdio::End {
							combined_position: 0,
							stream_positions: [
								(tg::process::stdio::Stream::Stderr, 0),
								(tg::process::stdio::Stream::Stdout, 0),
							]
							.into(),
						})
					} else {
						None
					}
				} else {
					session.server.cache.try_get_log_end(id).await?.map(|end| {
						tg::process::stdio::End {
							combined_position: end.position,
							stream_positions: [
								(tg::process::stdio::Stream::Stderr, end.stderr_position),
								(tg::process::stdio::Stream::Stdout, end.stdout_position),
							]
							.into(),
						}
					})
				};
			let previous = (arg.position, arg.length);
			let (end, mut stream) = session
				.server
				.components
				.log
				.process_log_stream(session, id, &mut arg, end, streams.clone())
				.await
				.map_err(|error| tg::error!(!error, "failed to create the log stream"))?;
			// Report the resolved window before its chunks so reconnecting readers do not infer it from a changing EOF.
			if !positioned || previous != (arg.position, arg.length) {
				let Some(SeekFrom::Start(position)) = arg.position else {
					unreachable!()
				};
				let notification = tg::process::stdio::read::Event::Position {
					length: arg.length,
					position,
				};
				if sender
					.send(Ok(tg::process::stdio::read::ServerMessage::Notification(
						notification,
					)))
					.await
					.is_err()
				{
					break;
				}
				positioned = true;
			}
			while let Some(chunk) = stream.try_next().await? {
				let position = if streams.len() > 1 {
					chunk.combined_position
				} else {
					chunk.stream_position
				};
				let forward = arg.length.is_none_or(|length| length >= 0);
				arg.position.replace(SeekFrom::Start(if forward {
					position + chunk.bytes.len().to_u64().unwrap()
				} else {
					position
				}));
				if let Some(length) = &mut arg.length {
					if *length >= 0 {
						*length -= chunk.bytes.len().to_i64().unwrap().min(*length);
					} else {
						*length = length
							.saturating_add_unsigned(chunk.bytes.len().to_u64().unwrap())
							.min(0);
					}
				}
				let notification = tg::process::stdio::read::Event::Chunk(chunk);
				if sender
					.send(Ok(tg::process::stdio::read::ServerMessage::Notification(
						notification,
					)))
					.await
					.is_err()
				{
					break 'outer;
				}
				delivered = true;
				if arg.length.is_some_and(|length| length == 0) {
					break;
				}
			}
			let reached_start = arg.length.is_some_and(|length| length < 0)
				&& matches!(arg.position, Some(SeekFrom::Start(0)));
			if arg.length == Some(0) || reached_start {
				outcome = Some(tg::process::stdio::read::Output::Limit {
					position: match arg.position {
						Some(SeekFrom::Start(position)) => position,
						_ => unreachable!(),
					},
				});
				break;
			}
			if let Some(end) = end {
				// A reverse read must reach its limit or the start before completing.
				if arg.length.is_some_and(|length| length < 0) {
					return Err(tg::error!("encountered a gap in the process log"));
				}
				outcome = Some(tg::process::stdio::read::Output::End(end));
				break;
			}
			let Some(wakeups) = &mut wakeups else {
				break;
			};
			tangram_server_core::checkpoint!(session.server, "process.stdio.log.read.wait", process = %id).await;
			let Some(()) = wakeups.next().await else {
				break;
			};
		}

		let outcome = outcome.unwrap_or(tg::process::stdio::read::Output::Timeout {
			position: match arg.position {
				Some(SeekFrom::Start(position)) => position,
				_ => 0,
			},
		});
		let message = tg::process::stdio::read::ServerMessage::Response(outcome);
		sender.send(Ok(message)).await.ok();

		Ok(())
	}

	#[expect(clippy::too_many_arguments)]
	fn try_read_process_stdio_pipe_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::stdio::read::Arg,
		streams: BTreeSet<tg::process::stdio::Stream>,
		acks: &Acks,
		open: Option<String>,
		start: Option<Start>,
	) -> BoxStream<
		'static,
		tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
	> {
		let arg = tg::process::stdio::read::Arg {
			streams: streams.into_iter().collect(),
			..arg.clone()
		};
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			let id = id.clone();
			let acks = acks.clone();
			move |_| async move {
				let result = component
					.read_process_stdio_relay(&session, &id, arg, &sender, acks, open, start)
					.boxed()
					.await;
				if let Err(error) = result {
					sender.send(Err(error)).await.ok();
				}
			}
		});
		ReceiverStream::new(receiver)
			.attach(task)
			.map_ok(ControlFlow::Break)
			.boxed()
	}

	#[expect(clippy::too_many_arguments)]
	async fn read_process_stdio_relay(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::stdio::read::Arg,
		sender: &tokio::sync::mpsc::Sender<tg::Result<tg::process::stdio::read::ServerMessage>>,
		acks: Acks,
		open: Option<String>,
		process_start: Option<Start>,
	) -> tg::Result<()> {
		for stream in &arg.streams {
			tangram_server_core::checkpoint!(session.server, "process.stdio.read.request", process = %id, stream = %stream).await;
		}

		// Read the relay through the process's holder, reopening it from the reader's acknowledged position after a handoff or a failure.
		let combined = arg.streams.len() > 1;
		let position = match arg.position {
			None => 0,
			Some(SeekFrom::Start(position)) => position,
			Some(_) => return Err(tg::error!("piped stdio only supports an absolute position")),
		};
		let length = arg.length;
		let method = ReadProcessStdioRelay {
			acks,
			arg,
			combined,
			length,
			position,
			sender,
		};
		let arg = crate::holder::StreamArg {
			id,
			method,
			open,
			start: process_start,
		};
		self.stream_process_holder(session, arg).await?;

		Ok(())
	}

	async fn read_process_stdio_relay_attempt(
		&self,
		session: &Session,
		relay: &mut ReadProcessStdioRelay<'_>,
		opened: crate::holder::Opened<super::relay::Ack, super::relay::Data>,
	) -> tg::Result<ControlFlow<(), tg::Error>> {
		let ReadProcessStdioRelay {
			acks,
			arg: stdio_arg,
			combined,
			length,
			position,
			sender,
		} = relay;
		let combined = *combined;
		let crate::holder::Opened {
			claimed,
			mut response,
			receiver,
			sender: relay_sender,
			mut start,
		} = opened;
		let timeout = stdio_arg.timeout;
		let options = session.server.config.process.stdio.relay.clone();
		let streams = stdio_arg.streams.clone();
		let mut items = receiver;

		// Send the reader's acknowledgments back to the runner.
		let (end_sender, end) = tokio::sync::watch::channel(None);
		let ack_items = relay_process_stdio_acks(acks.clone(), end);
		let mut ack_task = AbortOnDropHandle::new(tokio::spawn(relay_sender.send_all(ack_items)));

		// Forward the relayed chunks until the relay ends.
		let mut opened = claimed;
		loop {
			let item = tokio::select! {
				item = items.next() => item,
				result = &mut ack_task => {
					let result = result
						.map_err(|error| tg::error!(!error, "the stdio acknowledgment task panicked"))?;
					super::relay::attempt!(result);
					let error = tg::error!("the stdio acknowledgments ended");
					return Ok(ControlFlow::Continue(error));
				},
				result = &mut response, if !opened => {
					result?;
					opened = true;
					continue;
				},
				result = async { start.as_mut().unwrap().await }, if start.is_some() => {
					start = None;
					if result? {
						continue;
					}

					// End the read of a process that finished without starting, because no runner will write to it.
					let end = tg::process::stdio::End {
						combined_position: *position,
						stream_positions: streams.iter().map(|stream| (*stream, *position)).collect(),
					};
					let output = tg::process::stdio::read::Output::End(end);
					let message = tg::process::stdio::read::ServerMessage::Response(output);
					sender.send(Ok(message)).await.ok();
					return Ok(ControlFlow::Break(()));
				},
				() = sender.closed() => return Ok(ControlFlow::Break(())),
			};
			let message = match item {
				Some(Ok(super::relay::Data(tg::process::stdio::write::Data::Chunk(mut chunk)))) => {
					// Skip the bytes that were already delivered.
					let start = if combined {
						chunk.combined_position
					} else {
						chunk.stream_position
					};
					let size = chunk.bytes.len().to_u64().unwrap();
					if start + size <= *position {
						continue;
					}
					if start > *position {
						return Err(
							tg::error!(expected = %*position, actual = %start, "encountered a gap in the process stdio stream"),
						);
					}
					let offset = *position - start;
					chunk.bytes = chunk.bytes.slice(offset.to_usize().unwrap()..);
					chunk.combined_position += offset;
					chunk.stream_position += offset;
					let size = size - offset;
					*position += size;
					if let Some(length) = length {
						*length -= size.to_i64().unwrap();
					}
					tg::process::stdio::read::ServerMessage::Notification(
						tg::process::stdio::read::Event::Chunk(chunk),
					)
				},
				Some(Ok(super::relay::Data(tg::process::stdio::write::Data::End(end)))) => {
					let end_position = if combined {
						end.combined_position
					} else {
						end.stream_positions
							.values()
							.copied()
							.next()
							.unwrap_or_default()
					};
					let output = tg::process::stdio::read::Output::End(end);
					sender
						.send(Ok(tg::process::stdio::read::ServerMessage::Response(
							output,
						)))
						.await
						.ok();

					// Read the relay to its end while the acknowledgments finish, so that the relay acknowledges its end to the runner.
					let drain = items.for_each(|_| future::ready(()));
					let finish = finish_process_stdio_acks(
						end_position,
						&end_sender,
						ack_task,
						options.peer_timeout(),
					);
					future::join(drain, finish).await;
					return Ok(ControlFlow::Break(()));
				},
				Some(Err(error)) if super::relay::is_retry(&error) => {
					return Ok(ControlFlow::Continue(super::relay::error(error)));
				},
				Some(Err(error)) => return Err(super::relay::error(error)),
				None => {
					// Respond with the read's limit or timeout when the relay ends without EOF, and otherwise fail the attempt, so that the relay is reopened.
					let output = if length.is_some_and(|length| length <= 0) {
						tg::process::stdio::read::Output::Limit {
							position: *position,
						}
					} else if timeout.is_some() {
						tg::process::stdio::read::Output::Timeout {
							position: *position,
						}
					} else {
						let error = tg::error!("the stdio relay ended before EOF");
						return Ok(ControlFlow::Continue(error));
					};
					sender
						.send(Ok(tg::process::stdio::read::ServerMessage::Response(
							output,
						)))
						.await
						.ok();
					finish_process_stdio_acks(
						*position,
						&end_sender,
						ack_task,
						options.peer_timeout(),
					)
					.await;
					return Ok(ControlFlow::Break(()));
				},
			};
			if sender.send(Ok(message)).await.is_err() {
				return Ok(ControlFlow::Break(()));
			}
		}
	}

	pub(crate) async fn send_process_control_open(
		&self,
		session: &Session,
		id: &tg::process::Id,
		request: tg::process::control::ServerRequest,
		resend: futures::stream::BoxStream<'static, ()>,
	) -> tg::Result<futures::future::BoxFuture<'static, tg::Result<()>>> {
		let request_id = request.id.clone();
		let request =
			crate::control::ServerMessage(tg::process::control::ServerMessage::Request(request));
		let options = tangram_server_core::control::Options {
			retry: session
				.server
				.config
				.process
				.stdio
				.open_retry
				.clone()
				.into(),
			timeout: session.server.config.process.stdio.open_timeout,
		};
		let arg = tangram_server_core::control::SendControlRequestArg {
			ack: |id| {
				crate::control::ServerMessage(tg::process::control::ServerMessage::Ack(
					tg::process::control::ServerAck { id },
				))
			},
			client_subject: format!("processes.{id}.control.client.{request_id}"),
			is_ack: |message: &crate::control::ClientMessage| {
				matches!(message.0, tg::process::control::ClientMessage::Ack(_))
			},
			marker: std::marker::PhantomData,
			options,
			request,
			resend: Some(resend),
			response: |message: crate::control::ClientMessage| match message.0 {
				tg::process::control::ClientMessage::Response(response) => {
					let id = response.id.clone();
					let response = match response.into_result() {
						Ok(ControlFlow::Break(_)) => ControlFlow::Break(Ok(())),
						Ok(ControlFlow::Continue(retry)) => ControlFlow::Continue(retry),
						Err(error) => ControlFlow::Break(Err(error)),
					};
					Ok(Some((id, response)))
				},
				_ => Ok(None),
			},
			server_subject: format!("processes.{id}.control.server"),
		};
		let response = session.server.send_control_request(arg).await?;
		let response = async move { response.await? }.boxed();

		Ok(response)
	}

	async fn try_read_process_stdio_regions(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		regions: &[String],
		acks: &Acks,
	) -> Attempt {
		let mut futures = regions
			.iter()
			.map(|region| {
				self.try_read_process_stdio_region(session, process, arg.clone(), region, acks)
			})
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(ControlFlow::Break(None));
		while let Some(next) = futures.next().await {
			result = combine_attempts(result, next);
			if matches!(result, Ok(ControlFlow::Break(Some(_)))) {
				break;
			}
		}

		result
	}

	async fn try_read_process_stdio_region(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		region: &str,
		acks: &Acks,
	) -> Attempt {
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});

		let arg = tg::process::stdio::read::Arg {
			location: Some(location.into()),
			..arg
		};
		let acks = read_process_stdio_acks(acks);
		let output = client
			.try_read_process_stdio_all_inner(process, arg, Some(acks))
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to read the process stdio"),
			)?;

		let output = output.map(|stream| stream.map_ok(ControlFlow::Break).boxed());

		Ok(ControlFlow::Break(output))
	}

	async fn try_read_process_stdio_remotes(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		remotes: &[tangram_server_core::location::Remote],
		acks: &Acks,
	) -> Attempt {
		let mut futures = remotes
			.iter()
			.map(|remote| {
				self.try_read_process_stdio_remote(session, process, arg.clone(), remote, acks)
			})
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(ControlFlow::Break(None));
		while let Some(next) = futures.next().await {
			result = combine_attempts(result, next);
			if matches!(result, Ok(ControlFlow::Break(Some(_)))) {
				break;
			}
		}

		result
	}

	async fn try_read_process_stdio_remote(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		remote: &tangram_server_core::location::Remote,
		acks: &Acks,
	) -> Attempt {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		let arg = tg::process::stdio::read::Arg {
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
			..arg
		};
		let acks = read_process_stdio_acks(acks);
		let output = client
			.try_read_process_stdio_all_inner(process, arg, Some(acks))
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to read the process stdio"),
			)?;

		let output = output.map(|stream| stream.map_ok(ControlFlow::Break).boxed());

		Ok(ControlFlow::Break(output))
	}

	fn get_process_stdio_source(
		data: &tg::process::Data,
		arg: &tg::process::stdio::read::Arg,
	) -> tg::Result<Source> {
		let mut log_streams = BTreeSet::new();
		let mut pipe_streams = BTreeSet::new();
		for stream in &arg.streams {
			let stdio = match stream {
				tg::process::stdio::Stream::Stderr => &data.stderr,
				tg::process::stdio::Stream::Stdin => &data.stdin,
				tg::process::stdio::Stream::Stdout => &data.stdout,
			};
			match stdio {
				tg::process::Stdio::Log => {
					if matches!(stream, tg::process::stdio::Stream::Stdin) {
						return Err(tg::error!("invalid stdio stream"));
					}
					log_streams.insert(*stream);
				},
				tg::process::Stdio::Null => (),
				tg::process::Stdio::Pipe | tg::process::Stdio::Tty => {
					pipe_streams.insert(*stream);
				},
				tg::process::Stdio::Blob(_) | tg::process::Stdio::Inherit => {
					return Err(tg::error!("invalid stdio"));
				},
			}
		}
		if !log_streams.is_empty() && !pipe_streams.is_empty() {
			return Err(tg::error!(
				"cannot read logged and piped stdio in a single request"
			));
		}
		if !pipe_streams.is_empty() {
			if arg.length.is_some_and(|length| length < 0) {
				return Err(tg::error!("piped stdio only supports forward reads"));
			}
			if matches!(arg.position, Some(SeekFrom::Current(_) | SeekFrom::End(_))) {
				return Err(tg::error!("piped stdio only supports an absolute position"));
			}
			if pipe_streams.contains(&tg::process::stdio::Stream::Stdout)
				&& pipe_streams.contains(&tg::process::stdio::Stream::Stderr)
				&& matches!(data.stdout, tg::process::Stdio::Tty)
				&& matches!(data.stderr, tg::process::Stdio::Tty)
			{
				pipe_streams.remove(&tg::process::stdio::Stream::Stderr);
			}

			return Ok(Source::Pipe(pipe_streams));
		}
		if log_streams.is_empty() {
			return Ok(Source::Null);
		}

		Ok(Source::Log(log_streams))
	}

	pub(crate) async fn try_read_process_stdio_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		process: &str,
	) -> tg::Result<http::Response<BoxBody>> {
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
		let tangram_content_type = tg::process::stdio::TANGRAM_CONTENT_TYPE;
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
		let process = process
			.parse::<tg::Either<tg::Nonce, tg::process::Id>>()
			.map_err(|_| tg::error!(argument, "failed to parse the process"))?;
		let (arg, request) = request
			.arg_with_tangram::<tg::process::stdio::read::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let max_frame_size = session.server.config.sync.max_frame_size;
		let input = input_encoding.decode(request, max_frame_size);
		let output = match self
			.try_read_process_stdio(session, &process, arg, input)
			.await?
		{
			ControlFlow::Break(Some(output)) => output,
			ControlFlow::Break(None) => {
				return Ok(http::Response::builder()
					.not_found()
					.empty()
					.unwrap()
					.boxed_body());
			},
			ControlFlow::Continue(error) => {
				return Err(tg::error!(unavailable, !error, "failed to read stdio"));
			},
		};
		let content_type = output_encoding.content_type(tangram_content_type);
		let body = output_encoding.encode(
			tangram_server_core::http::until_closed(output),
			max_frame_size,
		);
		let response = http::Response::builder()
			.header(http::header::CONTENT_TYPE, content_type.to_string())
			.body(body)
			.unwrap();

		Ok(response)
	}
}

impl crate::holder::StreamMethod for ReadProcessStdioRelay<'_> {
	type Receive = super::relay::Data;

	type Send = super::relay::Ack;

	const SIDE: crate::holder::StreamSide = crate::holder::StreamSide::Read;

	fn attempt<'a>(
		&'a mut self,
		component: &'a Component,
		session: &'a Session,
		opened: crate::holder::Opened<Self::Send, Self::Receive>,
	) -> future::BoxFuture<'a, tg::Result<ControlFlow<(), tg::Error>>> {
		component
			.read_process_stdio_relay_attempt(session, self, opened)
			.boxed()
	}

	fn is_closed(&self) -> bool {
		self.sender.is_closed()
	}

	/// Open the read at the reader's acknowledged position, because the bytes delivered after it may not have reached the reader.
	fn open_arg(&self) -> tg::process::stdio::read::Arg {
		let acked = (*self.acks.borrow()).min(self.position);
		let mut arg = self.arg.clone();
		arg.position = Some(SeekFrom::Start(acked));
		arg.length = self
			.length
			.map(|length| length.saturating_add((self.position - acked).to_i64().unwrap()));
		arg
	}

	fn position(&self) -> u64 {
		self.position
	}
}

fn read_process_stdio_acks(
	acks: &Acks,
) -> BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>> {
	tokio_stream::wrappers::WatchStream::new(acks.clone())
		.map(|position| {
			Ok(tg::process::stdio::read::ClientMessage::Ack {
				closed: false,
				position,
			})
		})
		.boxed()
}

/// Relay the reader's acknowledgments, ending once one at or past the end position has been sent.
fn relay_process_stdio_acks(
	acks: Acks,
	end: tokio::sync::watch::Receiver<Option<u64>>,
) -> BoxStream<'static, Result<super::relay::Ack, bytes::Bytes>> {
	struct State {
		acks: Option<Acks>,
		end: tokio::sync::watch::Receiver<Option<u64>>,
		sent: Option<u64>,
	}
	let state = State {
		acks: Some(acks),
		end,
		sent: None,
	};
	futures::stream::unfold(state, |mut state| async move {
		loop {
			if let Some(acks) = &mut state.acks {
				let acked = *acks.borrow_and_update();
				if state.sent.is_none_or(|sent| acked > sent) {
					state.sent = Some(acked);
					let message = tg::process::stdio::read::ClientMessage::Ack {
						closed: false,
						position: acked,
					};
					return Some((Ok(super::relay::Ack(message)), state));
				}
			}
			let end = *state.end.borrow_and_update();
			if end.is_some_and(|end| state.sent.is_none_or(|sent| sent >= end)) {
				return None;
			}
			tokio::select! {
				result = async { state.acks.as_mut().unwrap().changed().await }, if state.acks.is_some() => {
					if result.is_err() {
						state.acks = None;
					}
				},
				result = state.end.changed() => {
					if result.is_err() {
						return None;
					}
				},
			}
		}
	})
	.boxed()
}

/// Give the reader time to acknowledge the read's bytes after its final response, then finish sending acknowledgments, so the runner can release the bytes and complete its write.
async fn finish_process_stdio_acks(
	position: u64,
	end: &tokio::sync::watch::Sender<Option<u64>>,
	mut ack_task: AbortOnDropHandle<Result<(), tangram_messenger::relay::Error>>,
	timeout: Duration,
) {
	// Finish sending acknowledgments once the reader acknowledges the end position.
	end.send_replace(Some(position));
	if tokio::time::timeout(timeout, &mut ack_task).await.is_ok() {
		return;
	}

	// Stop waiting for a reader that does not acknowledge, and let the relay deliver what was sent.
	end.send_replace(Some(0));
	tokio::time::timeout(timeout, &mut ack_task).await.ok();
}
