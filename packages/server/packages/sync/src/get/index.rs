use {
	super::State,
	crate::{
		Component, Key,
		graph::{
			Graph, Inner, Permissions,
			get::{Lookup, LookupArg, Step},
		},
	},
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		stream::{AbortHandle, FuturesUnordered},
	},
	num::ToPrimitive as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_cache::prelude::*,
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::Session,
	tg::process::data::CommandExt as _,
	tokio_stream::wrappers::ReceiverStream,
};

#[derive(Default)]
struct Batch {
	accounts: BTreeMap<tg::Principal, Vec<tg::Id>>,
	objects: Vec<tangram_index::object::put::Arg>,
	permissions: Vec<tangram_index::permission::put::Arg>,
	writes: Vec<tangram_index::Write>,
}

impl Component {
	/// Look for the nodes that the peer sends without a request, so that it can stop sending the descendants of any that this side already has.
	pub(super) async fn sync_get_index(
		&self,
		session: &Session,
		state: &Arc<State>,
		checkout_sender: tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		object_receiver: tokio::sync::mpsc::Receiver<tg::Id>,
		process_receiver: tokio::sync::mpsc::Receiver<tg::Id>,
	) -> tg::Result<()> {
		let config = &session.server.config.sync.get.index;

		// Create the objects future.
		let objects_future = tokio_stream::StreamExt::chunks_timeout(
			ReceiverStream::new(object_receiver),
			config.object_batch_size,
			config.object_batch_timeout,
		)
		.map(Ok)
		.try_for_each_concurrent(config.object_concurrency, |ids| {
			let checkout_sender = checkout_sender.clone();
			let component = self.clone();
			let session = session.clone();
			let state = state.clone();
			async move {
				component
					.sync_get_index_batch(&session, &state, &checkout_sender, ids)
					.await
			}
		});

		// Create the processes future.
		let processes_future = tokio_stream::StreamExt::chunks_timeout(
			ReceiverStream::new(process_receiver),
			config.process_batch_size,
			config.process_batch_timeout,
		)
		.map(Ok)
		.try_for_each_concurrent(config.process_concurrency, |ids| {
			let checkout_sender = checkout_sender.clone();
			let component = self.clone();
			let session = session.clone();
			let state = state.clone();
			async move {
				component
					.sync_get_index_batch(&session, &state, &checkout_sender, ids)
					.await
			}
		});

		// Join the futures.
		futures::try_join!(objects_future, processes_future)?;

		Ok(())
	}

	async fn sync_get_index_batch(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		ids: Vec<tg::Id>,
	) -> tg::Result<()> {
		let server = &session.server;
		for id in &ids {
			if id.kind().is_object() {
				tangram_server_core::checkpoint!(server, "sync.get.index.object.filter", id = %id)
					.await;
			} else {
				tangram_server_core::checkpoint!(server, "sync.get.index.process.filter", id = %id)
					.await;
			}
		}

		// Only the session's principal can get nodes without requesting each one.
		let subject = session.context.principal.to_subject();
		let now = server.clock.unix_timestamp();
		let (available, nodes): (Vec<_>, Vec<_>) = {
			let graph = state.graph.lock().unwrap();
			ids.into_iter()
				.map(|id| super::queue::Node {
					descendants: true,
					key: (id, subject.clone()),
				})
				.partition(|node| graph.available(&node.key.0, &subject, true, now))
		};
		for node in available {
			if state.checkout_pointers
				&& let Ok(id) = tg::object::Id::try_from(node.key.0.clone())
			{
				self.sync_get_queue_checkout_object(session, state, checkout_sender, id)
					.await?;
			}
			state
				.queue
				.update(|graph| graph.update_node_local_available(&node.key, now));
		}
		if nodes.is_empty() {
			return Ok(());
		}

		// Look for the other nodes in the index, including through the other syncs.
		for node in &nodes {
			let id = &node.key.0;
			if id.kind().is_object() {
				tangram_server_core::checkpoint!(server, "sync.get.index.object", id = %id).await;
			} else {
				tangram_server_core::checkpoint!(server, "sync.get.index.process", id = %id).await;
			}
		}
		let found = self
			.sync_get_touch(session, state, checkout_sender, &nodes, true)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch the nodes"))?;
		let now = server.clock.unix_timestamp();
		state.queue.update(|graph| {
			for (node, found) in std::iter::zip(nodes, found) {
				if found {
					graph.update_node_local_available(&node.key, now);
				}
			}
		});

		Ok(())
	}

	/// Look for the nodes that the peer may not be able to send.
	pub(super) async fn sync_get_index_lookups(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		lookups: async_channel::Receiver<Lookup>,
	) -> tg::Result<()> {
		let mut handles = BTreeMap::<u64, AbortHandle>::new();

		// Keep polling every lookup, because a pending lookup can hold the next slot in the read channel of LMDB.
		let mut futures = FuturesUnordered::new();
		loop {
			tokio::select! {
				lookup = lookups.recv() => match lookup {
					Ok(Lookup::Start(arg)) => {
						let sequence = arg.sequence;
						let future = self
							.sync_get_index_lookup(session, state, &checkout_sender, arg)
							.map(move |()| sequence);
						let (future, handle) = futures::future::abortable(future);
						futures.push(future);
						handles.insert(sequence, handle);
					},
					Ok(Lookup::Stop(sequence)) => {
						if let Some(handle) = handles.remove(&sequence) {
							handle.abort();
						}
					},
					Err(_) => break,
				},
				Some(result) = futures.next() => {
					if let Ok(sequence) = result {
						handles.remove(&sequence);
					}
				},
			}
		}

		Ok(())
	}

	async fn sync_get_index_lookup(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		arg: LookupArg,
	) {
		let LookupArg {
			ancestors,
			key,
			sequence,
			step,
		} = arg;
		let clock = &session.server.clock;
		let (id, subject) = &key;
		if matches!(step, Step::Delegation | Step::Recheck) {
			let permissions = {
				let graph = state.graph.lock().unwrap();
				graph.required_permissions(id, subject, true)
			};
			let permissions =
				Self::sync_get_index_permissions(session, state, subject, id, permissions).await;
			let now = clock.unix_timestamp();
			state.queue.update(|graph| {
				graph.update_node_local_delegated(&key, sequence, step, permissions, now);
			});
			return;
		}
		let descendants = step == Step::Descendants;
		let result = self
			.sync_get_index_verify(
				session,
				state,
				checkout_sender,
				&key,
				ancestors,
				descendants,
			)
			.await;
		if let Err(error) = &result {
			tracing::debug!(%id, error = %error.trace(), "failed to verify the missing node");
		}
		let found = result.unwrap_or(false);
		let now = clock.unix_timestamp();
		state
			.queue
			.update(|graph| graph.update_node_local_found(&key, sequence, step, found, now));
	}

	/// Get the permissions that the subject has on the node once other nodes of this sync arrive.
	pub(super) async fn sync_get_index_permissions(
		session: &Session,
		state: &State,
		subject: &tg::authorization::Subject,
		id: &tg::Id,
		permissions: tg::authorization::permission::Set,
	) -> Permissions {
		let arg = tangram_server_core::verify::Arg::new(id.clone())
			.optional(permissions)
			.search(false)
			.resolve_syncs(false);
		let output = match session
			.server
			.verify(session.context.origin, subject.clone(), arg)
			.await
		{
			Ok(output) => output,
			Err(error) => {
				tracing::warn!(error = %error.trace(), "failed to verify the sync permissions");
				return Vec::new();
			},
		};
		let now = session.server.clock.unix_timestamp();
		output
			.conditions
			.into_iter()
			.filter(|entry| entry.sync.as_ref() == Some(&state.id) && entry.expires_at > now)
			.map(|entry| tangram_cache::permission::Entry {
				condition: Some(entry.to_cache()),
				expires_at: entry.expires_at,
				permissions: entry.permissions.iter().collect(),
			})
			.collect()
	}

	/// Find a node that the peer may not be able to send. Wait for the index and for the other syncs that may supply it.
	pub(super) async fn sync_get_index_verify(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		key: &Key,
		ancestors: Vec<tg::Id>,
		descendants: bool,
	) -> tg::Result<bool> {
		let (id, subject) = key;
		tangram_server_core::checkpoint!(session.server, "sync.get.pending.index", id = %id).await;

		// Verify the permissions and the storage. A process must cover the goal, because its children could not be read otherwise.
		let arg = {
			let graph = state.graph.lock().unwrap();
			let object = id.kind().is_object();
			let required = graph.required_permissions(id, subject, descendants || !object);
			let optional = graph.required_permissions(id, subject, true);
			let storage = graph.required_storage(id, subject, descendants);
			let mut resource = graph.resource(id.clone());
			if !ancestors.is_empty() {
				resource.ancestors = ancestors;
			}
			tangram_server_core::verify::Arg::new(resource)
				.required(required)
				.optional(optional)
				.storage(storage)
				.current_sync(Some(&state.id))
		};
		let output = session
			.server
			.verify(session.context.origin, subject.clone(), arg)
			.await?;
		if output.outcome != tangram_server_core::authorization::Outcome::Satisfied {
			return Ok(false);
		}
		let expires =
			session.server.clock.unix_timestamp() + Self::sync_get_permission_lifetime(session);
		let expires = output.expires_at.unwrap_or(i64::MAX).min(expires);
		state.graph.lock().unwrap().update_verified(
			id,
			subject,
			output.permissions,
			output.storage,
			expires,
		);

		// Another sync can supply an object before it is indexed.
		let node = super::queue::Node {
			descendants,
			key: key.clone(),
		};
		let mut found = self
			.sync_get_touch(
				session,
				state,
				checkout_sender,
				std::slice::from_ref(&node),
				true,
			)
			.await?[0];
		if !found && let Ok(id) = tg::object::Id::try_from(id.clone()) {
			found = Self::sync_get_load_object(session, state, checkout_sender, &id).await?;
		}
		if found {
			Self::sync_get_increment_skipped(session, state, &node);
		}

		Ok(found)
	}

	pub(super) async fn sync_get_index_put(
		&self,
		session: &Session,
		state: &State,
	) -> tg::Result<()> {
		let public = state.arg.public;
		let put_sandbox_args = self
			.sync_get_index_sandbox_args(session, &state.graph, public)
			.boxed()
			.await?;
		let arg = tangram_index::write::Arg {
			writes: put_sandbox_args
				.into_iter()
				.map(|arg| tangram_index::Write::PutSandbox(Box::new(arg)))
				.collect(),
		};
		if !arg.writes.is_empty() {
			session.server.index.write(arg).await??;
		}
		self.sync_get_index_put_inner(session, state, public)
			.await?;

		Ok(())
	}

	pub(super) async fn sync_get_index_put_partial(
		&self,
		session: &Session,
		state: &State,
	) -> tg::Result<()> {
		self.sync_get_index_put_inner(session, state, false).await?;

		Ok(())
	}

	async fn sync_get_index_put_inner(
		&self,
		session: &Session,
		state: &State,
		public: bool,
	) -> tg::Result<()> {
		let options = tangram_futures::retry::Options::default();
		tangram_futures::retry(&options, || {
			self.sync_get_index_put_attempt(session, state, public)
		})
		.await?;

		Ok(())
	}

	async fn sync_get_index_put_attempt(
		&self,
		session: &Session,
		state: &State,
		public: bool,
	) -> tg::Result<ControlFlow<(), tg::Error>> {
		// Authorize process objects whose subtrees were already stored locally.
		let process_objects = {
			let graph = state.graph.lock().unwrap();
			let mut process_objects = BTreeSet::new();
			for (_, node) in graph.nodes().iter() {
				let Inner::Process(process) = node.inner() else {
					continue;
				};
				if !node.marked() {
					continue;
				}
				for (object_index, _) in process.objects().map_or_default(Vec::as_slice) {
					let (id, object) = graph.nodes().get_index(*object_index).unwrap();
					let stored = object
						.inner()
						.unwrap_object_ref()
						.local_storage()
						.contains(tg::object::storage::Set::SUBTREE);
					if stored {
						process_objects.insert(id.clone());
					}
				}
			}
			process_objects
				.into_iter()
				.map(|id| super::queue::Node {
					descendants: true,
					key: (id, session.context.principal.to_subject()),
				})
				.collect::<Vec<_>>()
		};
		Self::sync_get_authorize(session, state, &process_objects, true).await?;

		// Create the index args and update the graph with the permissions being written.
		let touched_at = session.server.clock.unix_timestamp();
		let (
			capture_writes,
			put_checkout_args,
			put_permission_args,
			put_object_args,
			put_process_args,
			storage_roots,
		) = {
			let mut graph = state.graph.lock().unwrap();
			let args = Self::sync_get_index_create_args(session, &graph, public)
				.map_err(|error| tg::error!(!error, "failed to create the index args"))?;
			for (resource, permissions) in &args.0 {
				graph.update_local_permissions(resource, *permissions);
			}
			let subject = session.context.principal.to_subject();
			let mut capture_writes = Vec::new();
			for (id, node) in graph.nodes().iter() {
				if node.marked()
					&& let Ok(id) = tg::process::Id::try_from(id.clone())
				{
					let writes = Self::sync_get_index_process_captures(
						session, &graph, &id, &subject, touched_at,
					)?;
					capture_writes.extend(writes);
				}
			}
			let put_checkout_args = graph
				.checkouts()
				.iter()
				.map(|(id, checkout)| tangram_index::checkout::put::Arg {
					dependencies: checkout.dependencies.clone(),
					id: id.clone().into(),
					pointer: checkout.pointer.clone(),
					put: checkout.put,
					replace: false,
					touched_at,
				})
				.collect::<Vec<_>>();
			let storage_roots = graph
				.nodes()
				.iter()
				.filter(|(_, node)| node.remote_root())
				.map(|(id, _)| id.clone())
				.collect::<Vec<_>>();
			(
				capture_writes,
				put_checkout_args,
				args.1,
				args.2,
				args.3,
				storage_roots,
			)
		};

		if !put_checkout_args.is_empty() {
			tangram_server_core::checkpoint!(session.server, "sync.get.index.checkout", sync = %state.id).await;
		}
		let writes = put_process_args
			.into_iter()
			.map(|arg| tangram_index::Write::PutProcess(Box::new(arg)))
			.chain(
				put_checkout_args
					.into_iter()
					.map(|arg| tangram_index::Write::PutCheckout(Box::new(arg))),
			)
			.chain(capture_writes)
			.collect::<Vec<_>>();

		let batch = Batch {
			accounts: [(session.context.principal.clone(), storage_roots)].into(),
			objects: put_object_args,
			permissions: put_permission_args,
			writes,
		};
		match Self::sync_get_index_enqueue(session, &state.id, batch).await {
			Ok(()) => Ok(ControlFlow::Break(())),
			Err(error) => {
				let error = tg::error!(!error, "failed to index the sync");
				Ok(ControlFlow::Continue(error))
			},
		}
	}

	/// Index each root once it has every node that it needs, and keep the nodes for later roots after the index has them.
	pub(super) async fn sync_get_index_roots(
		session: &Session,
		state: &State,
		roots: async_channel::Receiver<tg::sync::PutRootMessage>,
		indexing: async_channel::Receiver<tg::Id>,
	) -> tg::Result<()> {
		let roots_future = async {
			while let Some(roots) = super::queue::batch(&roots).await {
				Self::sync_get_index_root_batch(session, state, &roots).await?;
				state.queue.update(|graph| {
					graph.update_local_roots_enqueued(roots.iter().map(|root| root.sequence));
				});
			}
			Ok::<_, tg::Error>(())
		};
		let indexing_future = async {
			let linger = session.server.config.sync.get.root_linger;
			let duration = i64::try_from(linger.duration.as_secs()).unwrap_or(i64::MAX);
			while let Some(ids) = super::queue::batch(&indexing).await {
				Self::sync_service_await_indexing(session).await?;
				let until = (linger.capacity > 0 && duration > 0).then(|| {
					let now = session.server.clock.unix_timestamp();
					now.saturating_add(duration)
				});
				state
					.queue
					.update(|graph| graph.update_local_roots_indexed(ids, until));
				Self::sync_get_clean(session, state).await;
			}
			Ok::<_, tg::Error>(())
		};
		futures::try_join!(roots_future, indexing_future)?;

		Ok(())
	}

	async fn sync_get_index_root_batch(
		session: &Session,
		state: &State,
		roots: &[tg::sync::PutRootMessage],
	) -> tg::Result<()> {
		let server = &session.server;
		let now = server.clock.unix_timestamp();
		let expires_at = now + Self::sync_get_permission_lifetime(session);

		// Take each node's writes once, even when two roots share a subtree.
		let mut batch = Batch::default();
		let mut included = BTreeSet::new();
		for root in roots {
			let caller = root.principal == session.context.principal;

			// Only the sync of a runner indexes the other kinds of nodes before it ends.
			let object = root.id.kind().is_object();
			if object || state.arg.runner.is_some() {
				let subject = root.principal.to_subject();
				let mut graph = state.graph.lock().unwrap();
				for id in graph.take_marked(&root.id, Graph::root_descendants(root)) {
					if let Ok(id) = tg::object::Id::try_from(id.clone()) {
						let arg = Self::sync_get_index_object_arg(session, &graph, id, now)?;
						batch.objects.push(arg);
						continue;
					}
					let id = tg::process::Id::try_from(id)?;
					let captures =
						Self::sync_get_index_process_captures(session, &graph, &id, &subject, now)?;
					let principal = root.principal.clone();
					let arg =
						Self::sync_get_index_process_arg(session, &graph, id, principal, now)?;
					let write = tangram_index::Write::PutProcess(Box::new(arg));
					batch.writes.push(write);
					batch.writes.extend(captures);
				}
			}

			// A sync on another principal's behalf accounts for that principal's roots.
			if !caller {
				let ids = batch.accounts.entry(root.principal.clone()).or_default();
				ids.push(root.id.clone());
			}

			let (permissions, time_to_touch) = match &root.availability {
				tg::Availability::Object(goal) => {
					let permissions = Graph::object_permissions(goal.subtree);
					let permissions = tg::authorization::permission::Set::Object(permissions);
					(permissions, server.config.object.permission_time_to_touch)
				},
				tg::Availability::Process(goal) => {
					// The final index write includes the caller's permissions.
					if root.id.kind() != tg::id::Kind::Process || (caller && !root.public) {
						continue;
					}
					let permissions = Graph::process_goal_permissions(goal);
					(permissions, server.config.process.permission_time_to_touch)
				},
			};
			let mut subjects = BTreeSet::new();
			if !root.principal.is_root() {
				subjects.insert(root.principal.to_subject());
			}
			if root.public {
				subjects.insert(tg::authorization::Subject::Public);
			}
			for subject in subjects {
				let key = (
					root.id.clone(),
					subject.clone(),
					permissions.iter().collect::<Vec<_>>(),
				);
				if !included.insert(key) {
					continue;
				}
				let arg = tangram_index::permission::put::Arg {
					created_at: now,
					permissions,
					resource: root.id.clone(),
					source: tangram_index::permission::Source::Direct {
						expires_at: Some(expires_at),
					},
					subject,
					time_to_touch: Some(time_to_touch),
					version: None,
				};
				batch.permissions.push(arg);
			}
		}

		Self::sync_get_index_enqueue(session, &state.id, batch).await?;

		Ok(())
	}

	fn sync_get_index_object_arg(
		session: &Session,
		graph: &Graph,
		id: tg::object::Id,
		touched_at: i64,
	) -> tg::Result<tangram_index::object::put::Arg> {
		let node_id = id.clone().into();
		let inner = graph.nodes()[&node_id].inner().unwrap_object_ref();
		let put = inner
			.put()
			.ok_or_else(|| tg::error!(%id, "the stored object was missing its put"))?;
		let arg = tangram_index::object::put::Arg {
			account: None,
			cached: true,
			checkout: graph.checkout_object(&id).cloned(),
			children: graph
				.children(&node_id)
				.into_iter()
				.map(tg::object::Id::try_from)
				.collect::<tg::Result<_>>()?,
			id,
			metadata: inner.metadata().cloned().unwrap(),
			permissions: Vec::new(),
			put,
			storage: inner.local_storage(),
			time_to_touch: session.server.config.object.time_to_touch,
			touched_at,
		};

		Ok(arg)
	}

	fn sync_get_index_process_arg(
		session: &Session,
		graph: &Graph,
		id: tg::process::Id,
		principal: tg::Principal,
		touched_at: i64,
	) -> tg::Result<tangram_index::process::put::Arg> {
		let inner = graph.nodes()[&tg::Id::from(id.clone())]
			.inner()
			.unwrap_process_ref();
		let data = inner
			.data()
			.ok_or_else(|| tg::error!("expected the process data to be set"))?;
		let children = inner.child_data().map(<[_]>::to_vec);
		let command_id = data.command.command_id()?.into();
		let storage = inner.local_storage();
		let metadata = inner.metadata().cloned().unwrap();
		let objects = inner
			.objects()
			.unwrap()
			.iter()
			.copied()
			.map(|(index, kind)| {
				let id: tg::object::Id = graph
					.nodes()
					.get_index(index)
					.unwrap()
					.0
					.clone()
					.try_into()?;
				Ok((id, kind))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let mut command_objects = Vec::new();
		let mut error_objects = Vec::new();
		let mut log_object = None;
		let mut output_objects = Vec::new();
		for (object, kind) in objects {
			match kind {
				tangram_index::process::object::Kind::Command => {
					command_objects.push(object);
				},
				tangram_index::process::object::Kind::Error => {
					error_objects.push(object);
				},
				tangram_index::process::object::Kind::Log => {
					log_object = Some(object);
				},
				tangram_index::process::object::Kind::Output => {
					output_objects.push(object);
				},
			}
		}
		let arg = tangram_index::process::put::Arg {
			account: None,
			boot: None,
			cached: false,
			captures: tangram_index::capture::Captures::default(),
			children,
			command: Some(command_objects),
			command_id,
			data: Some(data.clone().without_location()),
			error: Some((!error_objects.is_empty()).then_some(error_objects).into()),
			id,
			location: None,
			log: Some(log_object.into()),
			metadata,
			name: tg::Name::default(),
			output: Some(
				(!output_objects.is_empty())
					.then_some(output_objects)
					.into(),
			),
			parent: None,
			parent_process: None,
			permissions: Vec::new(),
			principal,
			queue: None,
			sandbox: None,
			sequence: 0,
			storage,
			strict: false,
			time_to_touch: session.server.config.process.time_to_touch,
			touched_at,
		};

		Ok(arg)
	}

	async fn sync_get_index_enqueue(
		session: &Session,
		sync: &tg::sync::Key,
		mut batch: Batch,
	) -> tg::Result<()> {
		let server = &session.server;
		let now = server.clock.unix_timestamp();

		// Bundle the permissions with their objects before recording storage usage.
		let permissions =
			tangram_index::object::put::bundle_permissions(&mut batch.objects, batch.permissions);
		let mut writes = batch.writes;
		writes.extend(
			batch
				.objects
				.into_iter()
				.map(|arg| tangram_index::Write::PutObject(Box::new(arg))),
		);
		writes.extend(
			permissions
				.into_iter()
				.map(|arg| tangram_index::Write::PutPermission(Box::new(arg))),
		);
		for (principal, ids) in batch.accounts {
			if let Some(account) = server
				.components
				.usage
				.usage_account(session, &principal)
				.await?
			{
				let (objects, others) = ids
					.into_iter()
					.partition::<Vec<_>, _>(|id| id.kind().is_object());
				let objects = objects
					.into_iter()
					.map(tg::object::Id::try_from)
					.collect::<tg::Result<Vec<_>>>()?;
				tangram_index::usage::storage::put::put_account_objects(
					&mut writes,
					&account,
					&objects,
					now,
				);
				for id in others {
					let Ok(process) = tg::process::Id::try_from(id) else {
						continue;
					};
					let arg = tangram_index::usage::storage::put::ProcessArg {
						account: account.clone(),
						process,
						touched_at: now,
					};
					writes.push(tangram_index::Write::PutAccountProcess(Box::new(arg)));
				}
			}
		}

		if writes.is_empty() {
			return Ok(());
		}

		// Flush the cache before reporting any of these roots as complete.
		server.cache.flush().await?;
		let arg = tangram_index::write::Arg { writes };
		let arg = tangram_server_core::indexer::EnqueueArg::with_index(arg);
		tangram_server_core::checkpoint!(server, "sync.get.index.enqueue", sync = %sync).await;
		server.components.indexer.enqueue(server, arg).await?;
		Ok(())
	}

	async fn sync_get_index_sandbox_args(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		public: bool,
	) -> tg::Result<Vec<tangram_index::sandbox::put::Arg>> {
		// Get the sandbox messages.
		let messages = graph
			.lock()
			.unwrap()
			.local_messages()
			.into_iter()
			.filter_map(|message| match message {
				tg::sync::PutNodeMessage::Sandbox(message) => Some(message),
				_ => None,
			})
			.collect::<Vec<_>>();
		if messages.is_empty() {
			return Ok(Vec::new());
		}
		if matches!(session.context.principal, tg::Principal::Anonymous) {
			return Err(tg::error!(unauthorized, "unauthorized"));
		}

		// Create the sandbox and permission args.
		let touched_at = session.server.clock.unix_timestamp();
		let mut put_sandbox_args = Vec::with_capacity(messages.len());
		for message in messages {
			let account = session
				.server
				.components
				.usage
				.usage_account(session, &message.data.data.owner)
				.await?;
			let id = message.id.clone().into();
			let principal_permission =
				Self::sync_get_create_permission(session, &id, &session.context.principal)?;
			let public_permission = if public
				&& !matches!(session.context.principal, tg::Principal::Anonymous)
			{
				let created_at = session.server.clock.unix_timestamp();
				let time_to_live =
					i64::try_from(session.server.config.sync.permission_time_to_live.as_secs())
						.map_err(|error| {
							tg::error!(!error, "failed to convert the permission ttl")
						})?;
				let expires_at = created_at
					.checked_add(time_to_live)
					.ok_or_else(|| tg::error!("the permission expiration overflowed"))?;
				let permission = tg::authorization::Permission::Sandbox(
					tg::authorization::permission::sandbox::Permission::Node,
				);
				let permissions = tg::authorization::permission::Set::from_permission(permission);
				Some(tangram_index::permission::put::Arg {
					created_at,
					permissions,
					resource: id,
					source: tangram_index::permission::Source::Direct {
						expires_at: Some(expires_at),
					},
					subject: tg::authorization::Subject::Public,
					time_to_touch: Some(session.server.config.sync.permission_time_to_touch),
					version: None,
				})
			} else {
				None
			};
			let permissions = [principal_permission, public_permission]
				.into_iter()
				.flatten()
				.collect();
			put_sandbox_args.push(tangram_index::sandbox::put::Arg {
				account,
				created_at: message.created_at,
				data: Some(message.data),
				id: message.id,
				location: None,
				permissions,
				principal: session.context.principal.clone(),
				process: None,
				processes: Some(message.processes),
				queue: None,
				runner: None,
				scheduler: None,
				sequence: 0,
				stopped_boot: None,
				stopped_usage: None,
				touched_at,
			});
		}

		Ok(put_sandbox_args)
	}

	/// Create the writes that let a process keep the permissions that the subject has on its objects.
	fn sync_get_index_process_captures(
		session: &Session,
		graph: &Graph,
		id: &tg::process::Id,
		subject: &tg::authorization::Subject,
		created_at: i64,
	) -> tg::Result<Vec<tangram_index::Write>> {
		let resource = tg::Id::from(id.clone());
		let inner = graph.nodes()[&resource].inner().unwrap_process_ref();

		// Several process relationships can refer to the same graph node.
		let mut seen = BTreeSet::new();
		let mut roots = Vec::new();
		for (index, _) in inner.objects().map_or_default(Vec::as_slice) {
			if !seen.insert(*index) {
				continue;
			}
			let (id, _) = graph.nodes().get_index(*index).unwrap();
			let permissions = graph.permissions(id, subject, created_at);
			roots.push((graph.resource(id.clone()), permissions));
		}
		let writes = session
			.server
			.components
			.authorization
			.create_captures_with_permissions(
				session,
				resource,
				None,
				roots,
				tg::Principal::Process(id.clone()),
				created_at,
			)?
			.into_writes()
			.collect();

		Ok(writes)
	}

	#[allow(clippy::type_complexity)]
	fn sync_get_index_create_args(
		session: &Session,
		graph: &Graph,
		public: bool,
	) -> tg::Result<(
		Vec<(tg::Id, tg::authorization::permission::Set)>,
		Vec<tangram_index::permission::put::Arg>,
		Vec<tangram_index::object::put::Arg>,
		Vec<tangram_index::process::put::Arg>,
	)> {
		// Get a reverse topological ordering using Tarjan's algorithm.
		let sccs = petgraph::algo::tarjan_scc(graph);
		for scc in &sccs {
			if scc.len() > 1 {
				return Err(tg::error!("the graph had a cycle"));
			}
		}
		let indices = sccs.into_iter().flatten().collect::<Vec<_>>();

		let touched_at = session.server.clock.unix_timestamp();

		// Create the permission args.
		let mut graph_permissions = Vec::new();
		let mut put_permission_args = Vec::new();
		let mut permission_subjects = Vec::new();
		match &session.context.principal {
			tg::Principal::Anonymous | tg::Principal::Root => (),
			principal => permission_subjects.push(principal.try_to_subject()?),
		}
		if public || matches!(session.context.principal, tg::Principal::Anonymous) {
			permission_subjects.push(tg::authorization::Subject::Public);
		}
		let expires_at = touched_at
			+ session
				.server
				.config
				.sync
				.permission_time_to_live
				.as_secs()
				.to_i64()
				.unwrap();
		let mut object_covered = vec![false; graph.nodes().bound()];
		let mut process_covered =
			vec![tg::authorization::permission::process::Set::empty(); graph.nodes().bound()];
		for index in indices.iter().rev().copied() {
			let (id, node) = graph.nodes().get_index(index).unwrap();
			match node.inner() {
				Inner::Database(_) => {},
				Inner::Object(inner) => {
					let id = tg::object::Id::try_from(id.clone())?;
					let proven = graph.local_permissions(&id.clone().into());
					let node_permission = tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Node,
					);
					let availability = inner
						.local_availability()
						.is_some_and(|availability| availability.subtree);
					let mut subtree = inner.subtree_enqueued();
					if !subtree
						&& proven.contains(node_permission)
						&& (!object_covered[index] || node.remote_root())
					{
						let permissions = Graph::object_permissions(availability);
						let permissions = tg::authorization::permission::Set::Object(permissions);
						subtree = availability;
						graph_permissions.push((id.clone().into(), permissions));
						for subject in &permission_subjects {
							put_permission_args.push(tangram_index::permission::put::Arg {
								created_at: touched_at,
								permissions,
								resource: id.clone().into(),
								source: tangram_index::permission::Source::Direct {
									expires_at: Some(expires_at),
								},
								subject: subject.clone(),
								time_to_touch: Some(
									session.server.config.object.permission_time_to_touch,
								),
								version: None,
							});
						}
					}
					let covered = object_covered[index] || subtree;
					if covered && let Some(children) = node.children() {
						for child in children {
							object_covered[*child] = true;
						}
					}
				},
				Inner::Process(_) => {
					let tg::authorization::permission::Set::Process(mut permissions) =
						graph.local_permissions(id)
					else {
						return Err(tg::error!("expected process permissions"));
					};
					Self::sync_get_index_remove_process_permissions_covered_by_ancestors(
						&mut permissions,
						process_covered[index],
					);
					if !permissions.is_empty() {
						let resource = tg::Id::from(tg::process::Id::try_from(id.clone())?);
						let set = tg::authorization::permission::Set::Process(permissions);
						graph_permissions.push((resource.clone(), set));
						for subject in &permission_subjects {
							put_permission_args.push(tangram_index::permission::put::Arg {
								created_at: touched_at,
								permissions: set,
								resource: resource.clone(),
								source: tangram_index::permission::Source::Direct {
									expires_at: Some(expires_at),
								},
								subject: subject.clone(),
								time_to_touch: Some(
									session.server.config.process.permission_time_to_touch,
								),
								version: None,
							});
						}
					}
					let subtree_permissions =
						Self::sync_get_index_process_subtree_permissions(permissions);
					let mut covered = process_covered[index];
					covered.insert(subtree_permissions);
					if let Some(children) = node.children() {
						for child in children {
							process_covered[*child].insert(covered);
						}
					}
				},
			}
		}

		// Create the args.
		let mut put_object_args = Vec::new();
		let mut put_process_args = Vec::new();
		let mut visited = std::collections::HashSet::new();
		let mut stack = indices
			.iter()
			.copied()
			.filter(|index| {
				let (_, node) = graph.nodes().get_index(*index).unwrap();
				node.parents().is_empty()
			})
			.collect::<Vec<_>>();
		while let Some(index) = stack.pop() {
			if !visited.insert(index) {
				continue;
			}
			let (id, node) = graph.nodes().get_index(index).unwrap();
			stack.extend(node.children().into_iter().flatten().copied());
			match node.inner() {
				Inner::Database(_) => (),
				Inner::Object(_) => {
					let id = tg::object::Id::try_from(id.clone())?;
					if node.marked() {
						let arg = Self::sync_get_index_object_arg(session, graph, id, touched_at)?;
						put_object_args.push(arg);
					}
				},
				Inner::Process(inner) => {
					let id = tg::process::Id::try_from(id.clone())?;
					if node.marked() {
						let principal = session.context.principal.clone();
						let arg = Self::sync_get_index_process_arg(
							session, graph, id, principal, touched_at,
						)?;
						put_process_args.push(arg);
					}
					if let Some(objects) = inner.objects() {
						stack.extend(objects.iter().map(|(index, _)| *index));
					}
				},
			}
		}

		Ok((
			graph_permissions,
			put_permission_args,
			put_object_args,
			put_process_args,
		))
	}

	fn sync_get_index_remove_process_permissions_covered_by_ancestors(
		permissions: &mut tg::authorization::permission::process::Set,
		covered: tg::authorization::permission::process::Set,
	) {
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE) {
			permissions.remove(tg::authorization::permission::process::Set::NODE);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_COMMAND_OBJECTS);
			permissions
				.remove(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_LOG_OBJECTS);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS);
		}
	}

	fn sync_get_index_process_subtree_permissions(
		permissions: tg::authorization::permission::process::Set,
	) -> tg::authorization::permission::process::Set {
		let mut subtree_permissions = tg::authorization::permission::process::Set::empty();
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE) {
			subtree_permissions.insert(tg::authorization::permission::process::Set::SUBTREE);
		}
		if permissions
			.contains(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS)
		{
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS);
		}
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS)
		{
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS);
		}
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS) {
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS);
		}
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS)
		{
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS);
		}
		subtree_permissions
	}
}
