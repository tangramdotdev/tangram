use {
	super::{graph::Graph, progress::Progress, service},
	crate::Component,
	futures::{FutureExt as _, stream::BoxStream},
	std::{
		collections::BTreeSet,
		sync::{Arc, Mutex},
	},
	tangram_client::{authorization::Subject, prelude::*},
	tangram_futures::task::Task,
	tangram_server_core::{Session, sync::Submission},
	tracing::Instrument as _,
};

mod checkout;
mod database;
mod index;
mod input;
pub(super) mod nodes;
mod output;
mod queue;
mod store;
mod touch;

pub(super) struct SyncGetArg {
	pub(super) id: tg::sync::Key,
	pub(super) graph: Arc<Mutex<Graph>>,
	pub(super) sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::GetMessage>>,
	pub(super) source_remote: Option<String>,
	pub(super) stream: BoxStream<'static, tg::sync::PutMessage>,
	pub(super) submissions: Option<tokio::sync::mpsc::Receiver<Submission>>,
	pub(super) sync_arg: tg::sync::Arg,
	pub(super) trust: bool,
}

pub(super) struct State {
	arg: tg::sync::Arg,
	checkout_pointers: bool,
	events: nodes::Sender,
	graph: Arc<Mutex<Graph>>,
	id: tg::sync::Key,
	progress: Progress,
	queue: Arc<queue::Queue>,
	sender: tokio::sync::mpsc::Sender<tg::Result<tg::sync::GetMessage>>,
	service: service::Handle,
}

struct Completion {
	enqueued: bool,
	result: tg::Result<()>,
}

impl Component {
	pub(super) fn sync_get_checkout_pointers_enabled(session: &Session) -> bool {
		session.server.config.sync.get.checkout_pointers
			&& session.server.checkout_pointers_enabled()
	}

	pub(super) async fn sync_get(&self, session: &Session, arg: SyncGetArg) -> tg::Result<()> {
		let SyncGetArg {
			id,
			graph,
			sender,
			source_remote,
			stream,
			submissions,
			sync_arg,
			trust,
		} = arg;

		// Create the progress.
		let progress = Progress::new();

		// Create the state.
		let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
		let service_arg = service::SpawnArg {
			events: events.clone(),
			graph: graph.clone(),
			id: id.clone(),
			principal: sync_arg
				.runner
				.is_none()
				.then(|| session.context.principal.clone()),
			subjects: Self::sync_get_subjects(session, &sync_arg, submissions.is_some()),
		};
		let service = self.spawn_sync_service_task(session, service_arg);
		let checkout_pointers = graph.lock().unwrap().checkout_pointers();
		let state = Arc::new(State {
			arg: sync_arg,
			checkout_pointers,
			events,
			graph,
			id,
			progress,
			queue: Arc::default(),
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
				if completion.enqueued {
					state.service.finish(completion.result);
				} else {
					component.spawn_sync_get_index_partial_task(&session, state, completion.result);
				}
			}
		});
		let result: tg::Result<()> = async {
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
				tokio::sync::mpsc::channel::<tg::Id>(config.channel_capacity);
			let (index_process_sender, index_process_receiver) =
				tokio::sync::mpsc::channel::<tg::Id>(config.channel_capacity);

			// Create the nodes future.
			let nodes_future = self
				.sync_get_nodes(
					session,
					&state,
					checkout_sender.clone(),
					submissions,
					receiver,
				)
				.instrument(tracing::Span::current())
				.boxed();

			// Create the input future.
			let input_future = {
				let component = self.clone();
				let session = session.clone();
				let arg = self::input::SyncGetInputArg {
					checkout_sender: checkout_sender.clone(),
					index_object_sender,
					index_process_sender,
					source_remote,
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
			let queue_future = self
				.sync_get_queue(session, &state, checkout_sender.clone())
				.instrument(tracing::Span::current())
				.boxed();

			// Create the checkout future.
			let checkout_future = self
				.sync_get_checkout(
					session,
					&state,
					checkout_receiver,
					store_object_sender.clone(),
				)
				.instrument(tracing::Span::current())
				.boxed();

			// Create the index future.
			let index_future = self
				.sync_get_index(
					session,
					&state,
					checkout_sender,
					index_object_receiver,
					index_process_receiver,
				)
				.instrument(tracing::Span::current())
				.boxed();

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
			let (completions, ..) = futures::try_join!(
				nodes_future,
				checkout_future,
				index_future,
				input_future,
				queue_future,
				store_future
			)?;

			// Finish the output and index the nodes that the roots did not.
			self.sync_get_output(session, &state).await?;
			self.sync_get_index_put(session, &state).await?;
			completion.enqueued = true;

			// Stop and await the progress task.
			progress_task.stop();
			progress_task
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "the progress task panicked"))?;

			// Commit the database nodes.
			self.sync_get_database(session, &state.graph, &state.arg, &state.id)
				.await?;

			// Complete the submitted roots that waited for these writes.
			for completion in completions {
				completion.send(Ok(())).ok();
			}

			Ok(())
		}
		.boxed()
		.await;
		completion.result = result.clone();
		result
	}

	/// Get the subjects that a sync gets nodes for, or `None` if it can receive roots for any subject.
	fn sync_get_subjects(
		session: &Session,
		arg: &tg::sync::Arg,
		submissions: bool,
	) -> Option<BTreeSet<Subject>> {
		let principal = &session.context.principal;
		let accepts_roots = submissions || (!arg.eager && arg.put.is_empty());
		if arg.runner.is_some() || (principal.is_root() && accepts_roots) {
			return None;
		}
		let subjects = arg
			.get
			.iter()
			.filter_map(|root| root.principal.as_ref())
			.chain(std::iter::once(principal))
			.map(tg::Principal::to_subject)
			.collect();

		Some(subjects)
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
		let indexed = self.sync_get_index_put_partial(session, &state).await;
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
		principal: &tg::Principal,
	) -> tg::Result<Option<tangram_index::permission::put::Arg>> {
		if matches!(principal, tg::Principal::Root) {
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
		let subject = principal.to_subject();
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
}
