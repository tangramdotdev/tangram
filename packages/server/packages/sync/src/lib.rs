use {
	dashmap::DashMap,
	futures::{FutureExt as _, future::BoxFuture, prelude::*, stream::BoxStream},
	std::{
		collections::BTreeMap,
		ops::ControlFlow,
		panic::AssertUnwindSafe,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_server_core::{
		Session,
		messenger::Messenger,
		sync::{Direction, InnerArg, Roots},
	},
	tangram_server_sync_graph as graph,
	tokio_stream::wrappers::ReceiverStream,
	tracing::Instrument,
};

mod get;
mod priority;
mod progress;
mod put;
mod queue;
mod root;

type Submissions = (
	tg::Location,
	tokio::sync::mpsc::Receiver<tangram_server_core::sync::Submission>,
);
type Key = (tg::object::Id, tg::authorization::Subject);
type Order = (tg::sync::Priority, Option<tg::sync::PushKind>);

pub(crate) mod service;

pub(crate) use self::graph::Graph;

/// The component.
#[derive(Clone)]
pub struct Component(Arc<State>);

pub struct State {
	pub(crate) client: tangram_server_service::Client<
		tg::sync::Id,
		self::service::Request,
		self::service::Response,
		Messenger,
	>,
	pub(crate) index_tasks: tangram_futures::task::Set<tg::Result<()>>,
	pub(crate) servers: DashMap<
		tg::sync::Id,
		tangram_server_service::Server<self::service::Request, self::service::Response>,
		fnv::FnvBuildHasher,
	>,
	pub(crate) service_tasks: tangram_futures::task::Set<tg::Result<()>>,
}

impl Component {
	pub fn new(arg: &tangram_server_core::component::Arg<'_>) -> tg::Result<Self> {
		// Create the sync client, which observes its events as checkpoints.
		let observer = Arc::new(self::service::observer(arg.checkpoints.cloned()));
		let client = tangram_server_service::Client::new(
			arg.messenger.clone(),
			self::service::SUBJECT,
			arg.config.sync.service.clone(),
			observer,
		)
		.map_err(|source| tg::error!(!source, "failed to create the sync client"))?;

		// Create the state.
		let state = State {
			client,
			index_tasks: tangram_futures::task::Set::default(),
			servers: DashMap::default(),
			service_tasks: tangram_futures::task::Set::default(),
		};
		let component = Self(Arc::new(state));

		Ok(component)
	}
}

impl Component {
	#[tracing::instrument(fields(get_count = arg.get.len(), put_count = arg.put.len()), level = "trace", name = "sync", skip_all)]
	pub(crate) async fn sync(
		&self,
		session: &Session,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sync::Header,
				BoxStream<'static, tg::Result<tg::sync::Message>>,
			),
			tg::Error,
		>,
	> {
		let arg = InnerArg {
			arg,
			..Default::default()
		};
		self.sync_inner(session, arg, stream).await
	}

	pub async fn sync_inner(
		&self,
		session: &Session,
		arg: InnerArg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sync::Header,
				BoxStream<'static, tg::Result<tg::sync::Message>>,
			),
			tg::Error,
		>,
	> {
		let InnerArg {
			arg,
			authenticated_region,
			process,
			trust,
		} = arg;
		let location = session.local_location(arg.location.as_ref())?;

		let output = match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.sync_region(session, arg, process, stream, region)
					.await?
			},
			tg::Location::Local(_) => {
				let (header, stream) = self
					.sync_local(session, arg, stream, trust, authenticated_region)
					.await?;
				let stream = stream.with_stopper(session.context.stopper.clone()).boxed();
				ControlFlow::Break((header, stream))
			},
			tg::Location::Remote(tg::location::Remote {
				name: remote,
				region,
			}) => {
				self.sync_remote(session, arg, process, stream, remote, region)
					.await?
			},
		};

		Ok(output)
	}

	async fn sync_local(
		&self,
		session: &Session,
		mut arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
		trust: bool,
		authenticated_region: bool,
	) -> tg::Result<(
		tg::sync::Header,
		BoxStream<'static, tg::Result<tg::sync::Message>>,
	)> {
		// Validate the goals before registering the roots.
		for root in &arg.get {
			let object = matches!(&root.node.node, tg::Selector::Id(id) if id.kind().is_object());
			if object != matches!(root.availability, tg::Availability::Object(_)) {
				return Err(tg::error!("the availability does not match the get root"));
			}
		}
		for root in &arg.put {
			if root.node.kind().is_object()
				!= matches!(root.availability, tg::Availability::Object(_))
			{
				return Err(tg::error!("the availability does not match the put root"));
			}
		}

		// Treat an explicit session principal the same as the default.
		for root in &mut arg.get {
			if root.principal.as_ref() == Some(&session.context.principal) {
				root.principal = None;
			}
		}

		// Only object requests can carry a subject or be added after the transfer starts.
		if individual(&arg) && !accepts_roots(&arg) {
			return Err(tg::error!("expected lazy object roots"));
		}

		// Check the put principals before starting any transfers.
		for root in &arg.put {
			let other = root
				.principal
				.as_ref()
				.is_some_and(|principal| *principal != session.context.principal);
			if other && !session.context.principal.is_root() {
				return Err(tg::error!(unauthorized, "invalid put principal"));
			}
			if !root.node.kind().is_object() && other {
				return Err(tg::error!("expected an object root"));
			}
			if arg.eager && other {
				return Err(tg::error!("expected a lazy object root"));
			}
		}

		// Join the command sync of the attach that a nonce names, or the process sync.
		let retry = matches!(arg.sync, Some(tg::sync::Join::Sync(_)));
		let sync = match arg.sync.take() {
			Some(tg::sync::Join::Runner(runner)) => {
				if !session.context.principal.is_root()
					&& session.context.principal != tg::Principal::Runner(runner.clone())
				{
					return Err(tg::error!(unauthorized, "unauthorized runner"));
				}
				arg.sync = Some(tg::sync::Join::Runner(runner));
				None
			},
			Some(tg::sync::Join::Attach(nonce)) => {
				let sync = session
					.server
					.components
					.process
					.try_resolve_process_command_sync(session, &nonce)
					.await?
					.ok_or_else(|| tg::error!("failed to find the command sync of the attach"))?;
				Some(sync)
			},
			Some(tg::sync::Join::Process(process)) => {
				let sync = session
					.server
					.components
					.process
					.try_resolve_process_control_sync(session, &process.id, process.kind)
					.await?
					.ok_or_else(
						|| tg::error!(process = %process.id, "failed to find the sync of the process"),
					)?;
				Some(sync)
			},
			Some(tg::sync::Join::Sync(sync)) => Some(sync),
			None => None,
		};

		// Verify or create the sync before starting the transfer.
		let sync = if let Some(tg::sync::Join::Runner(runner)) = &arg.sync {
			tg::Referent::with_node(tg::sync::Id::with_runner(runner))
		} else {
			let sync = Self::prepare_sync(session, sync).await?;
			if !retry {
				let join = tg::authorization::Permission::Sync(
					tg::authorization::permission::sync::Permission::Join,
				);
				session
					.cache_permissions(sync.node.clone().into(), vec![join], None, None)
					.await;
			}
			arg.sync = Some(tg::sync::Join::Sync(sync.clone()));
			sync
		};

		// Issue one token per ID for the union of the session principal's requests.
		let mut goals = BTreeMap::<tg::Id, tg::authorization::permission::Set>::new();
		for root in &arg.get {
			if root.principal.is_some() || matches!(arg.sync, Some(tg::sync::Join::Runner(_))) {
				continue;
			}
			let referent = &root.node;
			let tg::Selector::Id(id) = &referent.node else {
				continue;
			};
			let permissions = match &root.availability {
				tg::Availability::Object(goal) => tg::authorization::permission::Set::Object(
					Graph::object_permissions(goal.subtree),
				),
				tg::Availability::Process(goal) if id.kind() == tg::id::Kind::Process => {
					Graph::process_goal_permissions(goal)
				},
				tg::Availability::Process(_) => continue,
			};
			goals
				.entry(id.clone())
				.and_modify(|set| set.insert(permissions))
				.or_insert(permissions);
		}
		let mut tokens = BTreeMap::new();
		for (id, permissions) in goals {
			let permissions = permissions
				.iter()
				.filter(|permission| {
					!permissions
						.iter()
						.any(|other| other != *permission && other.implies(*permission))
				})
				.collect::<Vec<_>>();
			let proof = tangram_server_core::authorization::cache::Sync {
				id: sync.node.clone(),
				root: None,
				subject: session.context.principal.to_subject(),
			};
			session
				.cache_permissions(id.clone(), permissions.clone(), Some(proof), None)
				.await;
			if let Some(token) = session
				.server
				.components
				.authorization
				.create_token_with_subject(
					session,
					id.clone(),
					permissions,
					session.context.principal.clone(),
					sync.node.clone(),
				)? {
				tokens.insert(id, token);
			}
		}
		let header = tg::sync::Header {
			sync: Some(sync),
			tokens,
		};

		// Start the transfer.
		let capacity = session.server.config.sync.channel_capacity;
		let (sender, receiver) = tokio::sync::mpsc::channel(capacity);
		let task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			|_| {
				async move {
					let arg = InnerArg {
						arg,
						authenticated_region,
						trust,
						..Default::default()
					};
					let future = AssertUnwindSafe(component.sync_task(
						&session,
						arg,
						stream,
						sender.clone(),
						None,
					))
					.catch_unwind()
					.instrument(tracing::Span::current());
					let result = future.boxed().await;
					match result {
						Ok(Ok(())) => (),
						Ok(Err(error)) => {
							sender
								.send(Err(error))
								.await
								.inspect_err(|error| {
									tracing::error!(?error, "failed to send the error");
								})
								.ok();
						},
						Err(payload) => {
							let message = payload
								.downcast_ref::<String>()
								.map(String::as_str)
								.or(payload.downcast_ref::<&str>().copied());
							sender
								.send(Err(tg::error!(?message, "the task panicked")))
								.await
								.inspect_err(|error| {
									tracing::error!(?error, "failed to send the panic");
								})
								.ok();
						},
					}
				}
				.instrument(tracing::Span::current())
			}
		});

		let stream = ReceiverStream::new(receiver);
		let stream = stream
			.take_while_inclusive(|message| {
				future::ready(!matches!(message, Err(_) | Ok(tg::sync::Message::End)))
			})
			.attach(task);

		Ok((header, stream.boxed()))
	}

	pub(crate) async fn prepare_sync(
		session: &Session,
		sync: Option<tg::Referent<tg::sync::Id>>,
	) -> tg::Result<tg::Referent<tg::sync::Id>> {
		// Verify an existing sync, or create a new one.
		let id = if let Some(sync) = sync {
			let authorized = sync
				.options
				.tokens
				.local_authorization()
				.iter()
				.any(|token| {
					session
						.server
						.components
						.authorization
						.try_get_sync_join_id_from_token(session, token)
						.as_ref()
						== Some(&sync.node)
				});
			if !authorized && !Self::can_join_sync(session, &sync.node).await? {
				return Err(tg::error!("invalid sync authorization"));
			}
			sync.node
		} else {
			tg::sync::Id::new()
		};

		// Issue a fresh join token for the sync, so that a new attempt of the sync holds an unexpired token.
		let sync = Self::refresh_sync(session, id)?;

		Ok(sync)
	}

	async fn can_join_sync(session: &Session, id: &tg::sync::Id) -> tg::Result<bool> {
		let key = tangram_server_core::authorization::cache::Key {
			principal: session.context.principal.clone(),
			resource: id.clone().into(),
		};
		let join = tg::authorization::Permission::Sync(
			tg::authorization::permission::sync::Permission::Join,
		);
		let server = &session.server;
		let cache = &server.authorization_cache;
		let authorized = |entries: Vec<tangram_server_core::authorization::cache::Entry>| {
			entries.iter().any(|entry| {
				entry.expires_at > server.clock.unix_timestamp()
					&& entry.sync.is_none()
					&& entry.permissions.contains(&join)
			})
		};
		if authorized(cache.get(&key, server.clock.unix_timestamp()).await) {
			return Ok(true);
		}
		if !cache.shared() {
			return Ok(false);
		}

		// Allow the server that created the sync to publish the join permission.
		let deadline = tokio::time::Instant::now() + server.config.verification.permissions.delay;
		let mut delay = std::time::Duration::from_millis(1);
		loop {
			let mut entries = cache.get_shared_batch(server, vec![key.clone()]).await?;
			if authorized(entries.pop().unwrap()) {
				return Ok(true);
			}
			let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
			if remaining.is_zero() {
				return Ok(false);
			}
			tokio::time::sleep(delay.min(remaining)).await;
			delay = delay.saturating_mul(2);
		}
	}

	pub(crate) fn refresh_sync(
		session: &Session,
		id: tg::sync::Id,
	) -> tg::Result<tg::Referent<tg::sync::Id>> {
		let token = session
			.server
			.components
			.authorization
			.create_sync_join_token(session, &id)?;
		let sync = tg::Referent::with_node_and_local_tokens(id, token);
		Ok(sync)
	}

	async fn sync_region(
		&self,
		session: &Session,
		arg: tg::sync::Arg,
		process: bool,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
		region: String,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sync::Header,
				BoxStream<'static, tg::Result<tg::sync::Message>>,
			),
			tg::Error,
		>,
	> {
		let client = if process {
			session.get_region_session_for_process(&region).await
		} else {
			session.get_region_session(&region).await
		}
		.map_err(|error| tg::error!(!error, region = %region, "failed to get the region client"))?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.clone()),
		});

		// Name this server's region in the peer, so that the peer keeps its meaning in the other region.
		let peer = match arg.peer.clone() {
			Some(tg::Location::Local(tg::location::Local { region: None })) => {
				let region = session.server.config.region.clone();
				Some(tg::Location::Local(tg::location::Local { region }))
			},
			peer => peer,
		};
		let arg = tg::sync::Arg {
			location: Some(location.into()),
			peer,
			..arg
		};
		let output = client
			.sync(arg, stream)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to sync"))?
			.map_break(|(header, stream)| (header, stream.boxed()))
			.map_continue(|error| tg::error!(!error, region = %region, "failed to sync"));
		Ok(output)
	}

	async fn sync_remote(
		&self,
		session: &Session,
		arg: tg::sync::Arg,
		process: bool,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
		remote: String,
		region: Option<String>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sync::Header,
				BoxStream<'static, tg::Result<tg::sync::Message>>,
			),
			tg::Error,
		>,
	> {
		let client = if process {
			session
				.server
				.components
				.remote
				.get_remote_session_for_process(session, &remote)
				.await
		} else {
			session
				.server
				.components
				.remote
				.get_remote_session(session, &remote)
				.await
		}
		.map_err(|error| tg::error!(!error, remote = %remote, "failed to get the remote client"))?;
		let location = tg::location::Remote {
			name: remote.clone(),
			region,
		};
		let arg = arg.for_remote(&location);
		let output = client
			.sync(arg, stream)
			.await
			.map_err(|error| tg::error!(!error, remote = %remote, "failed to sync"))?
			.map_break(|(header, stream)| (header, stream.boxed()))
			.map_continue(|error| tg::error!(!error, remote = %remote, "failed to sync"));
		Ok(output)
	}

	async fn sync_roots(&self, session: &Session, roots: Roots) -> tg::Result<()> {
		let Roots {
			direction,
			location,
			submissions,
		} = roots;
		let (sender, receiver) =
			tokio::sync::mpsc::channel(session.server.config.sync.push_channel_capacity.max(1));
		let sync = match &direction {
			Direction::Push(id) => Some(tg::sync::Join::Runner(id.clone())),
			Direction::Pull => None,
		};
		let arg = tg::sync::Arg {
			eager: false,
			location: Some(location.clone().into()),
			peer: Some(tg::Location::Local(tg::location::Local::default())),
			sync,
			..Default::default()
		};
		let inner = InnerArg {
			arg: arg.clone(),
			authenticated_region: false,
			process: matches!(direction, Direction::Push(_)),
			trust: false,
		};
		let stream = ReceiverStream::new(receiver).boxed();
		let (header, input) = match self.sync_inner(session, inner, stream).await? {
			ControlFlow::Break(result) => result,
			ControlFlow::Continue(error) => return Err(error),
		};
		if let Direction::Push(runner) = &direction
			&& header.sync.as_ref().map(|s| &s.node) != Some(&tg::sync::Id::with_runner(runner))
		{
			return Err(tg::error!("unexpected runner sync id"));
		}
		let roots = Roots {
			direction,
			location,
			submissions,
		};
		let arg = InnerArg {
			arg,
			..Default::default()
		};
		self.sync_task(session, arg, input, sender, Some(roots))
			.await?;
		Ok(())
	}

	async fn sync_task(
		&self,
		session: &Session,
		arg: InnerArg,
		mut stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
		sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::Message>>,
		roots: Option<Roots>,
	) -> tg::Result<()> {
		let InnerArg {
			arg,
			authenticated_region,
			trust,
			..
		} = arg;

		// Route local submissions to the side responsible for announcing the roots.
		let (get_roots, put_roots) = match roots {
			Some(Roots {
				direction: Direction::Pull,
				location,
				submissions,
			}) => (Some((location, submissions)), None),
			Some(Roots {
				direction: Direction::Push(_),
				location,
				submissions,
			}) => (None, Some((location, submissions))),
			None => (None, None),
		};
		let sending = put_roots.is_some();
		let receiving = !sending && matches!(arg.sync, Some(tg::sync::Join::Runner(_)));

		// Create the graph.
		// Checkout pointers require the completed graph when the checkout input ends.
		let checkout_pointers = !individual(&arg)
			&& get_roots.is_none()
			&& Self::sync_get_checkout_pointers_enabled(session);
		let mut graph = Graph::new(&arg, checkout_pointers);
		graph.set_get_open(true);
		let graph = Arc::new(Mutex::new(graph));

		// Spawn the input task to receive the input.
		let capacity = session.server.config.sync.message_channel_capacity;
		let (get_input_sender, get_input_receiver) =
			tokio::sync::mpsc::channel::<tg::sync::PutMessage>(capacity);
		let (put_input_sender, put_input_receiver) =
			tokio::sync::mpsc::channel::<tg::sync::GetMessage>(capacity);
		let mut input_task = Task::spawn(|_| async move {
			while let Some(message) = stream.try_next().await? {
				match message {
					tg::sync::Message::Get(message) => {
						if receiving {
							return Err(tg::error!("unexpected get message on a runner push"));
						}
						let end = sending && matches!(message, tg::sync::GetMessage::End);
						put_input_sender.send(message).await.ok();
						if end {
							break;
						}
					},
					tg::sync::Message::Put(message) => {
						if !authenticated_region
							&& let tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Tag(tag)) =
								&message
							&& tag.permissions.is_some()
						{
							return Err(tg::error!(
								unauthorized,
								"only a region can forward tag target permissions"
							));
						}
						if sending {
							return Err(tg::error!("unexpected put message on a runner push"));
						}
						let end = receiving && matches!(message, tg::sync::PutMessage::End);
						get_input_sender.send(message).await.ok();
						if end {
							break;
						}
					},
					tg::sync::Message::End => {
						tracing::trace!("received end");
						return Ok(());
					},
				}
			}
			Ok::<_, tg::Error>(())
		});
		input_task.detach();

		// Create the output future to send the output.
		let (get_output_sender, get_output_receiver) =
			tokio::sync::mpsc::channel::<tg::Result<tg::sync::GetMessage>>(capacity);
		let (put_output_sender, put_output_receiver) =
			tokio::sync::mpsc::channel::<tg::Result<tg::sync::PutMessage>>(capacity);
		let output_future = async move {
			let mut stream = stream::select(
				ReceiverStream::new(get_output_receiver).map_ok(tg::sync::Message::Get),
				ReceiverStream::new(put_output_receiver).map_ok(tg::sync::Message::Put),
			)
			.chain(stream::once(future::ok(tg::sync::Message::End)))
			.take_while_inclusive(|result| future::ready(result.is_ok()));
			while let Some(result) = stream.next().await {
				sender
					.send(result)
					.await
					.map_err(|_| tg::error!("failed to send the message"))?;
			}
			Ok::<_, tg::Error>(())
		};

		// Create the get future.
		let get_future = {
			let component = self.clone();
			let session = session.clone();
			let arg = arg.clone();
			let graph = graph.clone();
			let stream = ReceiverStream::new(get_input_receiver).boxed();
			let sender = get_output_sender.clone();
			async move {
				if sending {
					return Ok(());
				}
				let arg = self::get::SyncGetArg {
					roots: get_roots,
					graph,
					sender: get_output_sender,
					stream,
					sync_arg: arg,
					trust,
				};
				let future = component
					.sync_get(&session, arg)
					.instrument(tracing::debug_span!("get"));
				match future.boxed().await {
					Ok(()) => Ok(()),
					Err(error) => {
						sender.send(Err(error.clone())).await.ok();
						Err(error)
					},
				}
			}
		};

		// Create the put future.
		let put_future = {
			let component = self.clone();
			let session = session.clone();
			let arg = arg.clone();
			let graph = graph.clone();
			let stream = ReceiverStream::new(put_input_receiver).boxed();
			let sender = put_output_sender.clone();
			async move {
				if receiving {
					return Ok(());
				}
				let result = Box::pin(
					component
						.sync_put(&session, arg, graph, stream, put_output_sender, put_roots)
						.instrument(tracing::debug_span!("put")),
				)
				.await;
				match result {
					Ok(()) => Ok(()),
					Err(error) => {
						sender.send(Err(error.clone())).await.ok();
						Err(error)
					},
				}
			}
		};

		// Await the futures.
		let future = future::try_join4(
			input_task
				.wait()
				.map_err(|error| tg::error!(!error, "the input task panicked"))
				.and_then(future::ready),
			output_future,
			get_future,
			put_future,
		);
		future.boxed().await?;

		Ok(())
	}

	fn authenticate_region(headers: &http::HeaderMap, secret: Option<&str>) -> tg::Result<bool> {
		let mut values = headers.get_all(tg::sync::REGION_SECRET_HEADER).iter();
		let Some(value) = values.next() else {
			return Ok(false);
		};
		let valid = secret.is_some_and(|secret| {
			!secret.is_empty() && blake3::hash(secret.as_bytes()) == blake3::hash(value.as_bytes())
		});
		if !valid || values.next().is_some() {
			return Err(tg::error!(unauthorized, "invalid region secret"));
		}
		Ok(true)
	}

	pub(crate) async fn sync_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Authenticate the forwarding region separately from the caller.
		let authenticated_region = Self::authenticate_region(
			request.headers(),
			session.server.config.region_secret.as_deref(),
		)?;

		// Select the request encoding.
		let content_type = request
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the content type"))?
			.ok_or_else(|| tg::error!(argument, "missing the content type"))?;
		let input_encoding = tangram_client::frame::Encoding::from_content_type(
			&content_type,
			tg::sync::CONTENT_TYPE,
		)?;

		// Parse the arg.
		let (arg, request) = request
			.arg_with_tangram::<tg::sync::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Select the response encoding.
		let output_encoding =
			tangram_client::frame::Encoding::from_accept(accept.as_ref(), tg::sync::CONTENT_TYPE)?;

		// Decode the request body.
		let max_frame_size = session.server.config.sync.max_frame_size;
		let stream = input_encoding.decode(request, max_frame_size);

		// Start the sync, responding that the server is unavailable if the sync could not reach a server.
		let arg = InnerArg {
			arg,
			authenticated_region,
			..Default::default()
		};
		let output = self
			.sync_inner(session, arg, stream)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the sync"))?;
		let (header, stream) = match output {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => {
				return Err(tg::error!(unavailable, !error, "failed to start the sync"));
			},
		};
		tangram_server_core::checkpoint!(session.server, "sync.request.response").await;

		// Create the response body.
		let content_type = output_encoding.content_type(tg::sync::CONTENT_TYPE);
		let body = output_encoding.encode(stream, max_frame_size);
		let body = tangram_http::body::header::set(body, &header, output_encoding.serialization())
			.map_err(|error| tg::error!(!error, "failed to serialize the header"))?;

		// Create the response.
		let mut response = http::Response::builder();
		response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		let response = response.body(body).unwrap();

		Ok(response)
	}
}

impl Component {
	pub(crate) async fn request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		match (method, path_components.as_slice()) {
			(http::Method::POST, ["sync"]) => self.sync_request(session, request).await,
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl std::ops::Deref for Component {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl tangram_server_core::Component for Component {
	fn stop<'a>(&'a self, _server: &'a tangram_server_core::Server) -> BoxFuture<'a, ()> {
		async move {
			// Enqueue interrupted transfers before stopping their control tasks.
			self.index_tasks.wait().await;

			// Stop the sync client and drain the sync service tasks after the transfers have stopped.
			self.client.stop();
			self.service_tasks.stop_all();
			self.service_tasks.wait().await;
		}
		.boxed()
	}

	fn abort(&self) {
		self.service_tasks.abort_all();
		self.index_tasks.abort_all();
	}
}

impl tangram_server_core::sync::Component for Component {
	fn sync_roots<'a>(
		&'a self,
		session: &'a Session,
		roots: tangram_server_core::sync::Roots,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.sync_roots(session, roots).boxed()
	}
	fn prepare_sync<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		sync: Option<tg::Referent<tg::sync::Id>>,
	) -> BoxFuture<'a, tg::Result<tg::Referent<tg::sync::Id>>> {
		Self::prepare_sync(session, sync).boxed()
	}

	fn refresh_sync<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		id: tg::sync::Id,
	) -> tg::Result<tg::Referent<tg::sync::Id>> {
		Self::refresh_sync(session, id)
	}

	fn request_sync_verification<'a>(
		&'a self,
		sync: &'a tg::sync::Id,
		arg: tg::sync::service::VerifyArg,
		ack: &'a tokio::sync::Notify,
	) -> BoxFuture<'a, tg::Result<Option<tg::sync::service::Output>>> {
		self.request_sync_verification(sync, arg, ack).boxed()
	}

	fn sync_inner<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: InnerArg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::sync::Header,
					BoxStream<'static, tg::Result<tg::sync::Message>>,
				),
				tg::Error,
			>,
		>,
	> {
		self.sync_inner(session, arg, stream).boxed()
	}

	fn sync<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::sync::Header,
					BoxStream<'static, tg::Result<tg::sync::Message>>,
				),
				tg::Error,
			>,
		>,
	> {
		self.sync(session, arg, stream).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}
}

fn individual(arg: &tg::sync::Arg) -> bool {
	matches!(arg.sync, Some(tg::sync::Join::Runner(_)))
		|| arg.get.iter().any(|root| {
			root.principal.is_some()
				|| matches!(&root.availability, tg::Availability::Object(goal) if !goal.subtree)
		})
}

fn accepts_roots(arg: &tg::sync::Arg) -> bool {
	!arg.eager
		&& arg.put.is_empty()
		&& arg
			.get
			.iter()
			.all(|root| matches!(&root.node.node, tg::Selector::Id(id) if id.kind().is_object()))
}
