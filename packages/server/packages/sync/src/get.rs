use {
	super::{graph::Graph, progress::Progress, queue::Queue, service},
	crate::Component,
	futures::{FutureExt as _, stream::BoxStream},
	std::{
		collections::{BTreeMap, BTreeSet},
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tangram_server_core::Session,
	tracing::Instrument as _,
};

mod checkout;
mod database;
mod index;
mod input;
mod nodes;
mod output;
mod pending;
mod queue;
pub(super) mod roots;
mod store;

pub(super) struct SyncGetArg {
	pub(super) graph: Arc<Mutex<Graph>>,
	pub(super) roots: Option<crate::Submissions>,
	pub(super) sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::GetMessage>>,
	pub(super) stream: BoxStream<'static, tg::sync::PutMessage>,
	pub(super) sync_arg: tg::sync::Arg,
	pub(super) trust: bool,
}

pub(super) struct State {
	pub(super) arg: tg::sync::Arg,
	checkout_pointers: bool,
	pub(super) get_sender:
		Arc<Mutex<Option<tokio::sync::mpsc::Sender<tg::Result<tg::sync::GetMessage>>>>>,
	pub(super) graph: Arc<Mutex<Graph>>,
	pub(super) id: tg::sync::Id,
	pending: Mutex<BTreeSet<tg::Id>>,
	progress: Progress,
	queue: Queue,
	roots: roots::Handle,
	sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::GetMessage>>,
	pub(super) service: service::Handle,
}

struct Completion {
	enqueued: bool,
	result: tg::Result<()>,
}

struct SyncGetTouchAuthorizedProcessesArg<'a> {
	graph: &'a Arc<Mutex<Graph>>,
	ids: &'a [tg::process::Id],
	sync: &'a tg::sync::Id,
}

impl Component {
	pub(super) fn sync_get_checkout_pointers_enabled(session: &Session) -> bool {
		session.server.config.sync.get.checkout_pointers
			&& session.server.checkout_pointers_enabled()
	}

	pub(super) async fn sync_get(&self, session: &Session, arg: SyncGetArg) -> tg::Result<()> {
		let SyncGetArg {
			roots,
			graph,
			sender,
			stream,
			sync_arg,
			trust,
		} = arg;

		// Create the progress.
		let progress = Progress::new();

		// Create the queue.
		let (queue_database_sender, queue_database_receiver) =
			async_channel::unbounded::<super::queue::DatabaseNode>();
		let (queue_process_sender, queue_process_receiver) =
			async_channel::unbounded::<super::queue::ProcessNode>();
		let (queue_sandbox_sender, queue_sandbox_receiver) =
			async_channel::unbounded::<super::queue::SandboxNode>();
		let queue = Queue::new(
			queue_database_sender,
			queue_process_sender,
			queue_sandbox_sender,
		);

		// Create the state.
		let runner = match &sync_arg.sync {
			Some(tg::sync::Join::Runner(runner)) => Some(runner.clone()),
			_ => None,
		};
		let individual = crate::individual(&sync_arg) || roots.is_some();
		let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
		let id = sync_arg
			.sync
			.as_ref()
			.and_then(tg::sync::Join::sync)
			.map_or_else(
				|| {
					runner
						.as_ref()
						.map_or_else(tg::sync::Id::new, tg::sync::Id::with_runner)
				},
				|sync| sync.node.clone(),
			);
		let get_sender = Arc::new(Mutex::new(Some(sender.clone())));
		let service_arg = service::SpawnArg {
			roots: individual.then(|| events.clone()),
			eager: sync_arg.eager,
			get_sender: get_sender.clone(),
			graph: graph.clone(),
			id: id.clone(),
			principal: session.context.principal.clone(),
		};
		let service = self.spawn_sync_service_task(session, service_arg);
		let checkout_pointers = graph.lock().unwrap().checkout_pointers();
		let state = Arc::new(State {
			checkout_pointers,
			roots: roots::Handle::new(events, individual, queue.object.clone()),
			arg: sync_arg,
			get_sender,
			graph,
			id,
			pending: Mutex::default(),
			progress,
			queue,
			sender,
			service,
		});

		// Keep the service alive until the permissions are queued, including when the transfer is cancelled.
		let completion = Completion {
			enqueued: false,
			result: Err(tg::error!(
				code = tg::error::Code::Cancellation,
				"the sync was cancelled"
			)),
		};
		let mut completion = std::mem::DropGuard::new(completion, {
			let component = self.clone();
			let session = session.clone();
			let state = state.clone();
			move |completion| {
				state.get_sender.lock().unwrap().take();
				if completion.enqueued || individual {
					state.service.finish(completion.result);
				} else {
					component.spawn_sync_get_index_partial_task(&session, state, completion.result);
				}
			}
		});
		let result = async {
			// Enqueue the nodes.
			let nodes_future = self.sync_get_nodes(session, &state, runner, roots, receiver);
			// Create the channels.
			let config = &session.server.config.sync.get;
			let (store_object_sender, store_object_receiver) =
				tokio::sync::mpsc::channel::<self::store::ObjectNode>(config.channel_capacity);
			let (store_process_sender, store_process_receiver) =
				tokio::sync::mpsc::channel::<self::store::ProcessNode>(config.channel_capacity);
			let (checkout_sender, checkout_receiver) =
				tokio::sync::mpsc::channel::<self::checkout::ObjectNode>(
					config.checkout.channel_capacity,
				);
			let (index_object_sender, index_object_receiver) =
				tokio::sync::mpsc::channel::<self::index::ObjectNode>(config.channel_capacity);
			let (index_process_sender, index_process_receiver) =
				tokio::sync::mpsc::channel::<self::index::ProcessNode>(config.channel_capacity);

			// Create the input future.
			let input_future = {
				let component = self.clone();
				let session = session.clone();
				let arg = self::input::SyncGetInputArg {
					checkout_sender: checkout_sender.clone(),
					index_object_sender,
					index_process_sender,
					state: state.clone(),
					store_object_sender: store_object_sender.clone(),
					store_process_sender,
					stream,
					trust,
				};
				async move { component.sync_get_input(&session, arg).await }
					.instrument(tracing::Span::current())
			};

			// Create the queue future.
			let arg = self::queue::SyncGetQueueArg {
				checkout_sender: checkout_sender.clone(),
				queue_database_receiver,
				queue_process_receiver,
				queue_sandbox_receiver,
				state: state.clone(),
			};
			let queue_future = self
				.sync_get_queue(session, arg)
				.instrument(tracing::Span::current());

			// Create the checkout future.
			let checkout_future = self
				.sync_get_checkout(
					session,
					state.clone(),
					checkout_receiver,
					store_object_sender.clone(),
				)
				.instrument(tracing::Span::current());

			// Create the index future.
			let index_future = self
				.sync_get_index(
					session,
					state.clone(),
					checkout_sender,
					index_object_receiver,
					index_process_receiver,
				)
				.instrument(tracing::Span::current());

			// Create the store future.
			let store_future = {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				async move {
					component
						.sync_get_store(
							&session,
							&state,
							store_object_receiver,
							store_process_receiver,
						)
						.await
				}
				.instrument(tracing::Span::current())
			};
			drop(store_object_sender);

			// Spawn the progress task.
			let progress_task = Task::spawn({
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				|stop| {
					async move {
						component
							.sync_get_progress_task(&session, &state.progress, stop, &state.sender)
							.await;
					}
					.instrument(tracing::Span::current())
				}
			});

			// Await the futures.
			futures::try_join!(
				nodes_future,
				checkout_future,
				index_future,
				input_future,
				queue_future,
				store_future
			)?;

			// Finish the output and any remaining process, checkout and database work.
			if !individual {
				self.sync_get_output(session, &state, &state.arg.get)
					.await?;
				self.sync_get_index_put(session, state.graph.clone(), state.arg.public, &state.id)
					.await?;
			}
			completion.enqueued = true;

			// Stop and await the progress task.
			progress_task.stop();
			progress_task
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "the progress task panicked"))?;

			// Commit the database nodes.
			if !individual {
				self.sync_get_database(session, &state.graph, &state.arg, &state.id)
					.await?;
			}

			Ok(())
		}
		.boxed()
		.await;
		completion.result = result.clone();
		result
	}

	fn spawn_sync_get_index_partial_task(
		&self,
		session: &Session,
		state: Arc<State>,
		result: tg::Result<()>,
	) {
		self.index_tasks
			.spawn({
				let component = self.clone();
				let session = session.clone();
				move |_| {
					async move {
						component
							.sync_get_index_partial_task(&session, state, result)
							.await
					}
					.instrument(tracing::Span::current())
				}
			})
			.detach();
	}

	async fn sync_get_index_partial_task(
		&self,
		session: &Session,
		state: Arc<State>,
		result: tg::Result<()>,
	) -> tg::Result<()> {
		let indexed = self
			.sync_get_index_put_partial(session, state.graph.clone(), &state.id)
			.await;
		if let Err(error) = &indexed {
			tracing::error!(error = %error.trace(), "failed to index the partial sync");
		}
		state.service.finish(indexed.clone().and(result));
		indexed?;
		Ok(())
	}

	fn sync_get_create_permission(
		session: &Session,
		id: &tg::Id,
	) -> tg::Result<Option<tangram_index::permission::put::Arg>> {
		if matches!(session.context.principal, tg::Principal::Root) {
			return Ok(None);
		}
		let created_at = session.server.clock.unix_timestamp();
		let time_to_live =
			i64::try_from(session.server.config.sync.permission_time_to_live.as_secs())
				.map_err(|error| tg::error!(!error, "failed to convert the permission ttl"))?;
		let expires_at = created_at
			.checked_add(time_to_live)
			.ok_or_else(|| tg::error!("the permission expiration overflowed"))?;
		let permission = match id.kind() {
			tg::id::Kind::Process => tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node,
			),
			tg::id::Kind::Sandbox => tg::authorization::Permission::Sandbox(
				tg::authorization::permission::sandbox::Permission::Node,
			),
			_ => tangram_server_grant_common::admin_permission_for_resource(id)?,
		};
		let permissions = tg::authorization::permission::Set::from_permission(permission);
		let subject = match &session.context.principal {
			tg::Principal::Anonymous => tg::authorization::Subject::Public,
			principal => principal.try_to_subject()?,
		};
		let arg = tangram_index::permission::put::Arg {
			created_at,
			permissions,
			resource: id.clone(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(expires_at),
			},
			subject,
			time_to_touch: Some(session.server.config.sync.permission_time_to_touch),
			version: None,
		};

		Ok(Some(arg))
	}

	async fn sync_get_touch_authorized_objects(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
		ids: &[tg::object::Id],
	) -> tg::Result<(
		Vec<Option<tangram_index::object::Object>>,
		Vec<Option<tg::authorization::permission::Set>>,
	)> {
		let permissions = self
			.sync_get_authorize_objects(session, graph, sync, ids, None)
			.await?;
		let outputs = Self::sync_get_touch_objects(session, ids, &permissions, None).await?;
		Ok((outputs, permissions))
	}

	async fn sync_get_touch_objects(
		session: &Session,
		ids: &[tg::object::Id],
		permissions: &[Option<tg::authorization::permission::Set>],
		principals: Option<&[tg::Principal]>,
	) -> tg::Result<Vec<Option<tangram_index::object::Object>>> {
		// A touch is charged to one account. Keep the input positions across account writes.
		let mut accounts = BTreeMap::new();
		let mut touches = BTreeMap::new();
		for (position, (id, permissions)) in ids.iter().zip(permissions).enumerate() {
			let Some(permissions) = permissions else {
				continue;
			};
			let principal = principals.map_or(&session.context.principal, |principals| {
				&principals[position]
			});
			let account = match accounts.entry(principal) {
				std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
				std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
					session
						.server
						.components
						.usage
						.usage_account(session, principal)
						.await?,
				),
			};
			let (positions, ids, grants) = touches
				.entry(account.clone())
				.or_insert_with(|| (Vec::new(), Vec::new(), Vec::new()));
			positions.push(position);
			ids.push(id.clone());
			grants.push(*permissions);
		}

		let mut outputs = vec![None; ids.len()];
		let server = &session.server;
		let touched_at = server.clock.unix_timestamp();
		for (account, (positions, ids, grants)) in touches {
			let touched = server
				.index
				.touch_objects_with_account(
					&ids,
					account.as_ref(),
					Some(&grants),
					touched_at,
					server.config.object.time_to_touch,
				)
				.await?;
			for (position, output) in std::iter::zip(positions, touched) {
				outputs[position] = output;
			}
		}

		Ok(outputs)
	}

	async fn sync_get_authorize_objects(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
		ids: &[tg::object::Id],
		nodes: Option<(&[crate::queue::ObjectNode], &[tg::Principal])>,
	) -> tg::Result<Vec<Option<tg::authorization::permission::Set>>> {
		let mut requested = tg::authorization::permission::object::Set::empty();
		requested.insert(tg::authorization::permission::object::Set::NODE);
		requested.insert(tg::authorization::permission::object::Set::SUBTREE);
		let requested = tg::authorization::permission::Set::Object(requested);
		let required = tg::authorization::permission::Set::from_permission(
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			),
		);
		self.sync_get_authorize(
			session,
			graph,
			sync,
			ids.iter().enumerate().map(|(index, id)| {
				(
					tg::Id::from(id.clone()),
					nodes.and_then(|(nodes, principals)| {
						let principal = &principals[index];
						(principal != &session.context.principal)
							.then_some((principal, &nodes[index].local_tokens))
					}),
				)
			}),
			requested,
			required,
		)
		.await
	}

	async fn sync_get_touch_authorized_processes(
		&self,
		session: &Session,
		arg: SyncGetTouchAuthorizedProcessesArg<'_>,
	) -> tg::Result<(
		Vec<Option<tangram_index::process::Process>>,
		Vec<Option<tg::authorization::permission::Set>>,
	)> {
		let SyncGetTouchAuthorizedProcessesArg { graph, ids, sync } = arg;
		let permissions = self
			.sync_get_authorize_processes(session, graph, sync, ids)
			.await?;
		let mut touch_indices = Vec::new();
		let mut touch_ids = Vec::new();
		let mut touch_permissions = Vec::new();
		for (index, (id, permissions)) in std::iter::zip(ids, &permissions).enumerate() {
			if let Some(permissions) = permissions {
				touch_indices.push(index);
				touch_ids.push(id.clone());
				touch_permissions.push(*permissions);
			}
		}
		let touched = session
			.server
			.components
			.process
			.touch_authorized_processes(session, &touch_ids, &touch_permissions)
			.await?;
		let mut outputs = vec![None; ids.len()];
		for (index, output) in std::iter::zip(touch_indices, touched) {
			// Treat a process without data as absent.
			outputs[index] = output.filter(|process| process.status.is_some());
		}
		Ok((outputs, permissions))
	}

	async fn sync_get_touch_authorized_processes_with_data(
		&self,
		session: &Session,
		arg: SyncGetTouchAuthorizedProcessesArg<'_>,
	) -> tg::Result<(
		Vec<Option<(tangram_index::process::Process, tg::process::Data)>>,
		Vec<Option<tg::authorization::permission::Set>>,
	)> {
		let SyncGetTouchAuthorizedProcessesArg { graph, ids, sync } = arg;
		let permissions = self
			.sync_get_authorize_processes(session, graph, sync, ids)
			.await?;
		let mut touch_indices = Vec::new();
		let mut touch_ids = Vec::new();
		let mut touch_permissions = Vec::new();
		for (index, (id, permissions)) in std::iter::zip(ids, &permissions).enumerate() {
			if let Some(permissions) = permissions {
				touch_indices.push(index);
				touch_ids.push(id.clone());
				touch_permissions.push(*permissions);
			}
		}
		let touched = session
			.server
			.components
			.process
			.touch_authorized_processes_with_data(session, &touch_ids, &touch_permissions)
			.await?;
		let mut outputs = vec![None; ids.len()];
		for (index, output) in std::iter::zip(touch_indices, touched) {
			// Treat a process without data as absent.
			outputs[index] = output.and_then(|(process, data)| Some((process, data?)));
		}
		Ok((outputs, permissions))
	}

	async fn sync_get_authorize_processes(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
		ids: &[tg::process::Id],
	) -> tg::Result<Vec<Option<tg::authorization::permission::Set>>> {
		// Batch processes with the same required permissions.
		let mut groups = std::collections::BTreeMap::new();
		{
			let graph = graph.lock().unwrap();
			for (position, id) in ids.iter().enumerate() {
				let id = tg::Id::from(id.clone());
				let goal = graph.local_process_goal(&id);
				let permissions = Graph::process_goal_permissions(&goal);
				groups
					.entry(permissions.iter().collect::<Vec<_>>())
					.or_insert_with(|| (permissions, Vec::new()))
					.1
					.push((position, id));
			}
		}
		let mut outputs = vec![None; ids.len()];
		for (required, group) in groups.into_values() {
			let results = self
				.sync_get_authorize(
					session,
					graph,
					sync,
					group.iter().map(|(_, id)| (id.clone(), None)),
					required,
					required,
				)
				.await?;
			for ((position, _), result) in std::iter::zip(group, results) {
				outputs[position] = result;
			}
		}

		Ok(outputs)
	}

	async fn sync_get_authorize<'a>(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
		ids: impl IntoIterator<
			Item = (
				tg::Id,
				Option<(&'a tg::Principal, &'a tg::authorization::tokens::Entry)>,
			),
		>,
		requested: tg::authorization::permission::Set,
		required: tg::authorization::permission::Set,
	) -> tg::Result<Vec<Option<tg::authorization::permission::Set>>> {
		let ids = ids.into_iter().collect::<Vec<_>>();

		// Collect the nodes whose permissions cannot be proven by the graph.
		let mut args = Vec::new();
		let mut positions = Vec::new();
		let mut outputs = vec![None; ids.len()];
		{
			let graph = graph.lock().unwrap();
			for (position, (id, tokens)) in ids.iter().enumerate() {
				// Keep the caller's graph permissions separate from those of another subject.
				if let Some((principal, tokens)) = tokens {
					let tokens = tg::authorization::Tokens::with_local_entry((*tokens).clone());
					let resource = tg::Referent::with_node_and_tokens(id.clone(), tokens);
					args.push(((*principal).clone(), resource, requested, None));
					positions.push(position);
					continue;
				}
				let authorization = match id.kind() {
					tg::id::Kind::Process => {
						graph.get_process_local_authorization(&id.clone().try_into()?, requested)
					},
					_ => graph.get_object_local_authorization(&id.clone().try_into()?, requested),
				};
				if authorization.permissions.contains(requested) {
					outputs[position] = Some(authorization.permissions);
					continue;
				}
				let tokens = tg::authorization::Tokens::with_local_entry(authorization.tokens);
				let resource = tg::Referent::with_node_and_tokens(id.clone(), tokens);
				args.push((session.context.principal.clone(), resource, requested, None));
				positions.push(position);
			}
		}

		if args.is_empty() {
			return Ok(outputs);
		}

		// Authorize the remaining nodes.
		let arg = tangram_server_core::authorization::BatchArg {
			current_sync: Some(sync),
			defer_sync_errors: false,
			required: Some(required),
			search: false,
		};
		let authorization_outputs = session
			.server
			.authorize_batch(&session.context, args, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to authorize the sync nodes"))?;
		let mut graph = graph.lock().unwrap();
		for (position, output) in std::iter::zip(positions, authorization_outputs) {
			{
				let permissions = output.permissions;
				let (id, tokens) = &ids[position];
				if tokens.is_some() {
					outputs[position] = permissions.contains(required).then_some(permissions);
					continue;
				}
				match id.kind() {
					tg::id::Kind::Process => {
						graph
							.update_process_local_permissions(&id.clone().try_into()?, permissions);
					},
					_ => {
						graph.update_object_local_permissions(&id.clone().try_into()?, permissions);
					},
				}
			}
		}
		for (position, (id, tokens)) in ids.iter().enumerate() {
			if tokens.is_some() {
				continue;
			}
			let authorization = match id.kind() {
				tg::id::Kind::Process => {
					graph.get_process_local_authorization(&id.clone().try_into()?, requested)
				},
				_ => graph.get_object_local_authorization(&id.clone().try_into()?, requested),
			};
			if authorization.permissions.contains(required) {
				outputs[position] = Some(authorization.permissions);
			}
		}

		Ok(outputs)
	}
}
