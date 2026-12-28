use {
	crate::{Component, spawn},
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		future::BoxFuture,
		stream::{BoxStream, FuturesUnordered},
	},
	std::{
		collections::{BTreeSet, VecDeque},
		ops::ControlFlow,
		sync::{
			Arc,
			atomic::{AtomicBool, Ordering},
		},
	},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{
		body::Boxed as BoxBody,
		request::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tangram_server_core::{
		Session,
		location::{await_first_found_of_local_regions_remotes_attempts, combine_attempts},
	},
	tokio::sync::{mpsc, oneshot},
	tokio_stream::wrappers::ReceiverStream,
};

mod connection;

pub mod service;

type Attempt = tg::Result<ControlFlow<Option<Pending>, tg::Error>>;
type Input = BoxStream<'static, tg::Result<tg::process::attach::ClientMessage>>;
type Operation = BoxFuture<'static, (u64, tg::Result<()>)>;
type Output =
	BoxStream<'static, tg::Result<ControlFlow<tg::process::attach::ServerMessage, tg::Error>>>;
type Sender = mpsc::Sender<tg::Result<ControlFlow<tg::process::attach::ServerMessage, tg::Error>>>;
type WaitFuture = BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>;

enum Pending {
	Forward(Forward),
	Local(WaitFuture, tg::Location),
}

struct Forward {
	header: tg::process::attach::Header,
	output: Output,
	sender: oneshot::Sender<Input>,
}

struct Options {
	arg: tg::process::attach::Arg,
	prepare_output: Option<spawn::PrepareOutput>,
	wait_future: Option<(WaitFuture, tg::Location)>,
}

struct AttachProcessSpawnTaskArg<'a> {
	notify: Option<BoxFuture<'static, ()>>,
	output: Output,
	push: Option<oneshot::Receiver<tg::Result<()>>>,
	spawn_arg: &'a tg::process::spawn::Arg,
	spawned: &'a AtomicBool,
}

impl Forward {
	fn start(self, input: Input) -> tg::Result<(tg::process::attach::Header, Output)> {
		self.sender
			.send(input)
			.map_err(|_| tg::error!("the process connection closed"))?;
		Ok((self.header, self.output))
	}
}

impl Component {
	pub fn try_get_process_attach_stream<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::process::attach::Arg,
		input: Input,
	) -> BoxFuture<
		'a,
		tg::Result<ControlFlow<Option<(tg::process::attach::Header, Output)>, tg::Error>>,
	> {
		async move {
			// Start answering the requests that locate the process by the attach's nonce.
			let sender = match &arg.nonce {
				Some(nonce) => Some(self.spawn_process_attach_service_task(session, nonce)?),
				None => None,
			};
			if let (Some(sender), tg::Either::Right(id)) = (&sender, &arg.process) {
				sender.set_process(id.clone(), None);
			}

			// Attach.
			tangram_server_core::checkpoint!(session.server, "process.attach.start").await;
			let (header, output) = match self
				.try_get_process_attach_stream_destination(session, arg, input, sender.as_ref())
				.await?
			{
				ControlFlow::Break(Some(output)) => output,
				ControlFlow::Break(None) => return Ok(ControlFlow::Break(None)),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};

			// Tell the attach service the process it selects, and finish it when the connection ends.
			let output = match sender {
				Some(sender) => output
					.inspect_ok(move |message| {
						if let ControlFlow::Break(tg::process::attach::ServerMessage::Notification(
							tg::process::attach::ServerNotification::Progress(
								tg::progress::Event::Output(output),
							),
						)) = message
							&& let tg::Either::Right(id) = &output.process
						{
							sender.set_process(id.clone(), output.location.clone());
						}
					})
					.boxed(),
				None => output,
			};

			Ok(ControlFlow::Break(Some((header, output))))
		}
		.boxed()
	}

	async fn try_get_process_attach_stream_destination(
		&self,
		session: &Session,
		mut arg: tg::process::attach::Arg,
		input: Input,
		sender: Option<&crate::attach::service::Sender>,
	) -> tg::Result<ControlFlow<Option<(tg::process::attach::Header, Output)>, tg::Error>> {
		// Resolve the destination.
		if let tg::Either::Right(id) = &arg.process {
			let pending = match self
				.try_get_process_attach_stream_inner(session, id, &arg)
				.await?
			{
				ControlFlow::Break(Some(pending)) => pending,
				ControlFlow::Break(None) => return Ok(ControlFlow::Break(None)),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};

			// Give only the selected connection the input and the responsibility for the lease.
			let output = match pending {
				Pending::Forward(forward) => {
					let input = if arg.lease.is_some() && !arg.pending {
						let selected = tg::process::attach::ClientMessage::Notification(
							tg::process::attach::ClientNotification::Selected,
						);
						futures::stream::once(futures::future::ok(selected))
							.chain(input)
							.boxed()
					} else {
						input
					};
					forward.start(input)?
				},
				Pending::Local(future, location) => {
					let options = Options {
						arg,
						prepare_output: None,
						wait_future: Some((future, location)),
					};
					self.get_process_attach_stream_local(session, options, input)
						.await?
				},
			};
			return Ok(ControlFlow::Break(Some(output)));
		}

		// A spawn selects one destination, using the same preparation and routing as spawn.
		let tg::Either::Left(spawn) = &mut arg.process else {
			unreachable!()
		};
		spawn.location = arg.location.take().or_else(|| spawn.location.take());
		let mut prepare_output = self.spawn_process_prepare(session, spawn).await?;
		arg.location = spawn.location.clone();
		let location = session.local_location(arg.location.as_ref())?;
		if matches!(
			&location,
			tg::Location::Local(tg::location::Local { region })
			if region.as_deref().is_none_or(|region| Some(region) == session.server.config.region.as_deref())
		) || Self::spawn_process_runner_matches_location(session, &location)
		{
			// Give the spawn the attach's open, so that a scheduled process's runner opens the declared streams when the process starts.
			if let (Some(sender), Some(nonce)) = (sender, arg.nonce.as_ref())
				&& !arg.open.is_empty()
			{
				prepare_output.open = Some(sender.open(nonce, &arg.open));
			}
			let options = Options {
				arg,
				prepare_output: Some(prepare_output),
				wait_future: None,
			};
			let output = self
				.get_process_attach_stream_local(session, options, input)
				.await?;
			return Ok(ControlFlow::Break(Some(output)));
		}
		// Tell the attach service the location of the server that the attach goes to, whose attach service answers for the nonce in its place.
		if let Some(sender) = sender {
			sender.set_location(location.clone());
		}
		let output = self
			.attach_process_spawn(session, arg, input, prepare_output)
			.boxed()
			.await?;

		Ok(ControlFlow::Break(Some(output)))
	}

	async fn attach_process_spawn(
		&self,
		session: &Session,
		mut arg: tg::process::attach::Arg,
		input: Input,
		prepare_output: spawn::PrepareOutput,
	) -> tg::Result<(tg::process::attach::Header, Output)> {
		let tg::Either::Left(spawn_arg) = &mut arg.process else {
			unreachable!()
		};
		let spawn::PrepareOutput { parent_sandbox, .. } = prepare_output;
		let location = session.local_location(arg.location.as_ref())?;
		let notify = self
			.try_prepare_spawn_process_for_location(
				session,
				spawn_arg,
				&location,
				parent_sandbox.as_ref(),
			)
			.await;
		let spawn_arg = spawn_arg.clone();

		let spawned = Arc::new(AtomicBool::new(false));

		// A spawn-only client can disconnect after receiving the selected process.
		let input = if arg.mode == tg::process::attach::Mode::Spawn {
			let spawned = spawned.clone();
			futures::stream::unfold(
				(input, false, spawned),
				move |(mut input, finished, spawned)| async move {
					if finished {
						return None;
					}
					let message = input.next().await?;
					if message.is_err() && spawned.load(Ordering::SeqCst) {
						return None;
					}
					let finished = matches!(
						&message,
						Ok(tg::process::attach::ClientMessage::Notification(
							tg::process::attach::ClientNotification::Ready
						))
					);
					Some((message, (input, finished, spawned)))
				},
			)
			.boxed()
		} else {
			input
		};

		// The first routing hop pushes the command objects, so later hops and the destination do not.
		let push = !arg.push;
		arg.push = true;

		// Push the command objects concurrently with the attach, using the same nonce.
		let push = push.then(|| {
			let nonce = *arg.nonce.get_or_insert_with(tg::Nonce::new);
			self.push_process_attach_command(session, &spawn_arg.command, &location, nonce)
		});

		// Attach to the destination.
		let forward = match location.clone() {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) => {
				let result = self
					.try_get_process_attach_stream_region(session, arg, &region)
					.await;
				tangram_futures::retry::once(result)?
			},
			tg::Location::Local(tg::location::Local { region: None }) => unreachable!(),
			tg::Location::Remote(remote) => {
				let remote = tangram_server_core::location::Remote {
					name: remote.name,
					regions: remote.region.map(|region| vec![region]),
				};
				let result = self
					.try_get_process_attach_stream_remote(session, arg, &remote)
					.await;
				tangram_futures::retry::once(result)?
			},
		}
		.ok_or_else(|| tg::error!("failed to find the process"))?;

		let (header, output) = forward.start(input)?;

		// Register the child and return the connection messages, failing the connection if the push fails.
		let capacity = session.server.config.process.attach.spawn_channel_capacity;
		let (sender, receiver) = mpsc::channel(capacity);
		let component = self.clone();
		let session = session.clone();
		let task = Task::spawn(move |_| async move {
			let arg = AttachProcessSpawnTaskArg {
				notify,
				output,
				push,
				spawn_arg: &spawn_arg,
				spawned: &spawned,
			};
			let result = component
				.attach_process_spawn_task(&session, arg, &sender)
				.boxed()
				.await;
			if let Err(error) = result {
				sender.send(Err(error)).await.ok();
			}
		});
		let output = ReceiverStream::new(receiver).attach(task).boxed();

		Ok((header, output))
	}

	fn push_process_attach_command(
		&self,
		session: &Session,
		command: &tg::Either<tg::process::spawn::CommandArg, tg::node::Arg<tg::command::Id>>,
		location: &tg::Location,
		nonce: tg::Nonce,
	) -> oneshot::Receiver<tg::Result<()>> {
		if session
			.server
			.components
			.runner
			.local_runner_id(&session.server)
			.is_some()
		{
			let objects = match tg::process::spawn::command_objects(command) {
				Ok(objects) => objects,
				Err(error) => {
					let (sender, receiver) = oneshot::channel();
					sender.send(Err(error)).ok();
					return receiver;
				},
			};
			if objects.is_empty() {
				let (sender, receiver) = oneshot::channel();
				sender.send(Ok(())).ok();
				return receiver;
			}
			return session.server.components.runner.push_attach_command(
				session,
				location.clone(),
				nonce,
				objects,
			);
		}

		// Keep transferring after the connection has been dropped.
		let (sender, receiver) = oneshot::channel();
		let component = self.clone();
		let session = session.clone();
		let command = command.clone();
		let location = location.clone();
		let mut task = Task::spawn(move |_| async move {
			let result = component
				.push_process_attach_command_task(&session, &command, &location, nonce)
				.await;
			if let Err(error) = &result {
				tracing::error!(error = %error.trace(), "failed to push the process command");
			}
			sender.send(result).ok();
		});
		task.detach();
		receiver
	}

	async fn push_process_attach_command_task(
		&self,
		session: &Session,
		command: &tg::Either<tg::process::spawn::CommandArg, tg::node::Arg<tg::command::Id>>,
		location: &tg::Location,
		nonce: tg::Nonce,
	) -> tg::Result<()> {
		let objects = tg::process::spawn::command_objects(command)?;
		if objects.is_empty() {
			return Ok(());
		}
		tangram_server_core::checkpoint!(session.server, "process.attach.command.push.started")
			.await;
		let nodes = objects
			.into_iter()
			.map(|object| object.map(Into::into))
			.collect();
		let arg = crate::PushProcessObjectsArg {
			eager: false,
			location: location.clone(),
			nodes,
			nonce,
			retry: None,
		};
		let output = self.push_process_objects(session, arg).await?;
		let result = output
			.task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the command push task panicked"))
			.and_then(|result| result);
		if result.is_ok() {
			tangram_server_core::checkpoint!(
				session.server,
				"process.attach.command.push.finished"
			)
			.await;
		}
		if let tg::Location::Remote(remote) = location {
			session
				.server
				.components
				.remote
				.invalidate_remote_cache(session, &remote.name)
				.await;
		}
		result
	}

	async fn attach_process_spawn_task(
		&self,
		session: &Session,
		arg: AttachProcessSpawnTaskArg<'_>,
		sender: &Sender,
	) -> tg::Result<()> {
		let AttachProcessSpawnTaskArg {
			mut notify,
			mut output,
			mut push,
			spawn_arg,
			spawned,
		} = arg;
		loop {
			let message = tokio::select! {
				message = output.try_next() => message?,
				() = async { notify.as_mut().unwrap().await }, if notify.is_some() => {
					notify = None;
					continue;
				},
				result = async { push.as_mut().unwrap().await }, if push.is_some() => {
					push = None;
					result.map_err(|_| tg::error!("the command push task panicked"))??;
					continue;
				},
			};
			let Some(message) = message else {
				break;
			};
			if let ControlFlow::Break(tg::process::attach::ServerMessage::Notification(
				tg::process::attach::ServerNotification::Progress(tg::progress::Event::Output(
					output,
				)),
			)) = &message
			{
				notify = None;
				self.spawn_process_add_child(session, spawn_arg, output, false)
					.await?;
				spawned.store(true, Ordering::SeqCst);
			}
			sender
				.send(Ok(message))
				.await
				.map_err(|_| tg::error!("the process connection closed"))?;
		}

		// Wait for the command push after the output ends, so that its failure fails the stream.
		if let Some(push) = push {
			push.await
				.map_err(|_| tg::error!("the command push task panicked"))??;
		}

		Ok(())
	}

	async fn try_get_process_attach_stream_inner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::attach::Arg,
	) -> Attempt {
		// Try the runner first.
		let wait_arg = tg::process::wait::Arg {
			lease: None,
			location: arg.location.clone(),
		};
		let runner = match self.try_wait_process_runner(session, id, &wait_arg).await {
			Ok(Some((future, location))) => {
				return Ok(ControlFlow::Break(Some(Pending::Local(future, location))));
			},
			Ok(None) => Ok(ControlFlow::Break(None)),
			Err(error) => Err(error),
		};
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;
		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Try the local process without a search.
		let local = if current {
			self.try_get_process_attach_stream_local(session, id, false)
				.await
		} else {
			Ok(None)
		};
		let local = match local {
			Ok(Some(pending)) => return Ok(ControlFlow::Break(Some(pending))),
			Ok(None) => Ok(()),
			Err(error) => Err(error),
		};

		// Search locally while trying the regions and then the remotes.
		let local = async {
			if !current {
				return Ok(ControlFlow::Break(None));
			}
			local?;
			self.try_get_process_attach_stream_local(session, id, true)
				.await
				.map(ControlFlow::Break)
		};
		let regions = async {
			let Some(local) = &locations.local else {
				return Ok(ControlFlow::Break(None));
			};
			self.try_get_process_attach_stream_regions(session, arg, &local.regions)
				.await
				.map_err(|error| {
					tg::error!(!error, "failed to attach to the process in another region")
				})
		};
		let remotes = async {
			self.try_get_process_attach_stream_remotes(session, arg, &locations.remotes)
				.await
				.map_err(|error| tg::error!(!error, "failed to attach to the process on a remote"))
		};
		let result =
			await_first_found_of_local_regions_remotes_attempts(local, regions, remotes).await;

		combine_attempts(runner, result)
	}

	async fn try_get_process_attach_stream_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		exhaustive: bool,
	) -> tg::Result<Option<Pending>> {
		let future = self
			.try_wait_process_local(session, id, exhaustive)
			.await
			.map_err(|error| tg::error!(!error, "failed to attach to the local process"))?;
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		Ok(future.map(|future| Pending::Local(future, location)))
	}

	async fn try_get_process_attach_stream_regions(
		&self,
		session: &Session,
		arg: &tg::process::attach::Arg,
		regions: &[String],
	) -> Attempt {
		first_attach(
			regions.iter().map(|region| {
				self.try_get_process_attach_stream_region(session, arg.clone(), region)
			}),
		)
		.await
	}

	async fn try_get_process_attach_stream_region(
		&self,
		session: &Session,
		arg: tg::process::attach::Arg,
		region: &str,
	) -> tg::Result<ControlFlow<Option<Forward>, tg::Error>> {
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let (arg, stream, sender) = Self::attach_process_input(arg, location.clone().into());
		let (header, output) = match client
			.try_get_process_attach_stream(arg, stream)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to attach to the process"),
			)? {
			ControlFlow::Break(Some(output)) => output,
			ControlFlow::Break(None) => return Ok(ControlFlow::Break(None)),
			ControlFlow::Continue(error) => {
				let error = tg::error!(!error, region = %region, "failed to attach to the process");
				return Ok(ControlFlow::Continue(error));
			},
		};

		let mut process = None;
		let cache_session = session.clone();
		let stopper = session.context.stopper.clone();
		let session = session.clone();
		let output = output
			.map(move |message| {
				let mut message = match message? {
					ControlFlow::Break(message) => message,
					ControlFlow::Continue(error) => {
						return Ok((ControlFlow::Continue(error), None));
					},
				};
				if let tg::process::attach::ServerMessage::Notification(
					tg::process::attach::ServerNotification::Progress(tg::progress::Event::Output(
						output,
					)),
				) = &mut message
				{
					output.location = Some(location.clone());
					process = output.process.as_ref().right().cloned();
				}
				let outcome = match &message {
					tg::process::attach::ServerMessage::Notification(
						tg::process::attach::ServerNotification::Outcome(outcome),
					) => process.clone().map(|process| (process, outcome.clone())),
					_ => None,
				};
				if let Some((process, _)) = &outcome {
					Self::remove_finished_process_child_lease(&session, process);
				}
				Ok((ControlFlow::Break(message), outcome))
			})
			.and_then(move |(message, outcome)| {
				let session = cache_session.clone();
				async move {
					if let Some((process, outcome)) = outcome {
						Self::cache_attach_outcome_permissions(&session, &process, &outcome)
							.await?;
					}
					Ok(message)
				}
			})
			.with_stopper(stopper)
			.boxed();

		let forward = Forward {
			header,
			output,
			sender,
		};
		Ok(ControlFlow::Break(Some(forward)))
	}

	async fn try_get_process_attach_stream_remotes(
		&self,
		session: &Session,
		arg: &tg::process::attach::Arg,
		remotes: &[tangram_server_core::location::Remote],
	) -> Attempt {
		first_attach(
			remotes.iter().map(|remote| {
				self.try_get_process_attach_stream_remote(session, arg.clone(), remote)
			}),
		)
		.await
	}

	async fn try_get_process_attach_stream_remote(
		&self,
		session: &Session,
		arg: tg::process::attach::Arg,
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<ControlFlow<Option<Forward>, tg::Error>> {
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
		let mut location = tg::Location::Remote(tg::location::Remote {
			name: remote.name.clone(),
			region: None,
		});
		let arg_location = tg::location::Arg(vec![tg::location::arg::Component::Local(
			tg::location::arg::LocalComponent {
				regions: remote.regions.clone(),
			},
		)]);
		let (arg, stream, sender) = Self::attach_process_input(arg, arg_location);
		let (header, output) = match client
			.try_get_process_attach_stream(arg, stream)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to attach to the process"),
			)? {
			ControlFlow::Break(Some(output)) => output,
			ControlFlow::Break(None) => return Ok(ControlFlow::Break(None)),
			ControlFlow::Continue(error) => {
				let error =
					tg::error!(!error, remote = %remote.name, "failed to attach to the process");
				return Ok(ControlFlow::Continue(error));
			},
		};

		let mut process = None;
		let cache_session = session.clone();
		let stopper = session.context.stopper.clone();
		let session = session.clone();
		let output = output
			.map(move |message| {
				let mut message = match message? {
					ControlFlow::Break(message) => message,
					ControlFlow::Continue(error) => {
						return Ok((ControlFlow::Continue(error), None));
					},
				};
				if let tg::process::attach::ServerMessage::Notification(
					tg::process::attach::ServerNotification::Progress(tg::progress::Event::Output(
						output,
					)),
				) = &mut message
				{
					if let tg::Location::Remote(remote) = &mut location {
						remote.region = output
							.location
							.as_ref()
							.and_then(|location| match location {
								tg::Location::Local(local) => local.region.clone(),
								tg::Location::Remote(remote) => remote.region.clone(),
							})
							.or_else(|| remote.region.clone());
					}
					output.location = Some(location.clone());
					process = output.process.as_ref().right().cloned();
				}
				let outcome = match &message {
					tg::process::attach::ServerMessage::Notification(
						tg::process::attach::ServerNotification::Outcome(outcome),
					) => process.clone().map(|process| (process, outcome.clone())),
					_ => None,
				};
				if let Some((process, _)) = &outcome {
					Self::remove_finished_process_child_lease(&session, process);
				}
				Ok((ControlFlow::Break(message), outcome.filter(|_| trusted)))
			})
			.and_then(move |(message, outcome)| {
				let session = cache_session.clone();
				async move {
					if let Some((process, outcome)) = outcome {
						Self::cache_attach_outcome_permissions(&session, &process, &outcome)
							.await?;
					}
					Ok(message)
				}
			})
			.with_stopper(stopper)
			.boxed();

		let forward = Forward {
			header,
			output,
			sender,
		};
		Ok(ControlFlow::Break(Some(forward)))
	}

	/// Cache the permissions on the objects of an outcome from a region or a trusted remote, limited to the fields that the caller's permissions on the process cover.
	async fn cache_attach_outcome_permissions(
		session: &Session,
		id: &tg::process::Id,
		outcome: &tg::process::outcome::Data,
	) -> tg::Result<()> {
		let permissions = tg::authorization::permission::Set::Process(
			tangram_server_process_core::permission::cached_process_permissions(),
		);
		let arg = tangram_server_core::verify::Arg::new(id.clone())
			.optional(permissions)
			.search(false)
			.resolve_syncs(false);
		let output = session.verify(arg).await?;
		let tg::authorization::permission::Set::Process(permissions) = output.permissions else {
			unreachable!()
		};

		Self::cache_process_outcome_permissions(session, id, permissions, outcome).await
	}

	fn attach_process_input(
		arg: tg::process::attach::Arg,
		location: tg::location::Arg,
	) -> (tg::process::attach::Arg, Input, oneshot::Sender<Input>) {
		// Keep the operation stream until the endpoint confirms that it found the process.
		let (sender, receiver) = oneshot::channel::<Input>();
		let input = futures::stream::once(async move {
			receiver
				.await
				.map_err(|_| tg::error!("the process connection was not selected"))
		})
		.try_flatten();
		let mut arg = arg;
		if arg.process.is_right() && arg.lease.is_some() {
			arg.pending = true;
		}
		Self::update_attach_process_arg_for_location(&mut arg, &location);
		let input = input
			.map_ok(move |mut message| {
				Self::update_attach_process_request_for_location(&mut message, &location);
				message
			})
			.boxed();
		(arg, input, sender)
	}

	fn update_attach_process_arg_for_location(
		arg: &mut tg::process::attach::Arg,
		location: &tg::location::Arg,
	) {
		let location = Some(location.clone());

		arg.location = location.clone();
		if let tg::Either::Left(spawn) = &mut arg.process {
			spawn.location = location;
			Self::update_spawn_process_arg_for_location(spawn);
		}
	}

	fn update_attach_process_request_for_location(
		message: &mut tg::process::attach::ClientMessage,
		location: &tg::location::Arg,
	) {
		let tg::process::attach::ClientMessage::Request(request) = message else {
			return;
		};
		let location = Some(location.clone());
		match &mut request.arg {
			tg::process::attach::ClientRequestArg::Cancel(arg) => arg.location = location,
			tg::process::attach::ClientRequestArg::Detach => (),
			tg::process::attach::ClientRequestArg::Signal(arg) => {
				arg.location = location;
			},
			tg::process::attach::ClientRequestArg::Tty(arg) => {
				arg.location = location;
			},
		}
	}

	pub(crate) async fn try_get_process_attach_stream_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Parse the headers.
		let content_type = request
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()
			.map_err(|error| {
				tg::error!(argument, !error, "failed to parse the content type header")
			})?;
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let input_encoding = tangram_http::frame::Encoding::from_content_type(
			content_type
				.as_ref()
				.ok_or_else(|| tg::error!(argument, "missing the content type"))?,
			tg::process::attach::TANGRAM_CONTENT_TYPE,
		)
		.map_err(|error| tg::error!(argument, !error, "invalid content type"))?;
		let output_encoding = tangram_http::frame::Encoding::from_accept(
			accept.as_ref(),
			tg::process::attach::TANGRAM_CONTENT_TYPE,
		)
		.map_err(|error| tg::error!(argument, !error, "invalid accept type"))?;

		// Attach to the process.
		let (arg, request) = request
			.arg_with_tangram::<tg::process::attach::Arg>()
			.await
			.map_err(|error| tg::error!(argument, !error, "failed to deserialize the arg"))?;
		let arg = arg.ok_or_else(|| tg::error!(argument, "missing the arg"))?;
		let max_frame_size = session.server.config.sync.max_frame_size;
		let input = input_encoding.decode(request, max_frame_size);
		let (header, output) = match self
			.try_get_process_attach_stream(session, arg, input)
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
				return Err(tg::error!(
					unavailable,
					!error,
					"failed to attach to the process"
				));
			},
		};

		// Create the response.
		let body = output_encoding.encode(
			tangram_server_core::http::until_closed(output),
			max_frame_size,
		);
		let body = tangram_http::body::header::set(body, &header, output_encoding.serialization())
			.map_err(|error| tg::error!(!error, "failed to serialize the header"))?;
		let response = http::Response::builder()
			.header(
				http::header::CONTENT_TYPE,
				output_encoding
					.content_type(tg::process::attach::TANGRAM_CONTENT_TYPE)
					.to_string(),
			)
			.body(body)
			.unwrap();

		Ok(response)
	}
}

async fn first_attach(
	attempts: impl IntoIterator<
		Item = impl Future<Output = tg::Result<ControlFlow<Option<Forward>, tg::Error>>>,
	>,
) -> Attempt {
	let mut attempts = attempts.into_iter().collect::<FuturesUnordered<_>>();
	let mut result = Ok(ControlFlow::Break(None));
	while let Some(next) = attempts.next().await {
		result = combine_attempts(result, next);
		if matches!(result, Ok(ControlFlow::Break(Some(_)))) {
			break;
		}
	}

	Ok(result?.map_break(|output| output.map(Pending::Forward)))
}
