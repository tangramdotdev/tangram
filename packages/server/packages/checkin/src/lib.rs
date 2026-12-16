use {
	self::graph::Petgraph,
	futures::{FutureExt as _, StreamExt as _, future::BoxFuture},
	indexmap::IndexMap,
	num::ToPrimitive as _,
	std::{
		panic::AssertUnwindSafe,
		path::{Path, PathBuf},
		sync::Arc,
	},
	tangram_client::{authorization::permission::object::Set, prelude::*},
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_ignore as ignore,
	tangram_server_checkin_core::{
		Contents, Directory, File, Graph, Node, ObjectOptions, Referrer, Solution, Solutions,
		Symlink, Variant,
	},
	tangram_server_core::{
		Session, checkin, checkin::TaskOutput, checkpoint, context::Credentials, fs::Filesystem,
		watch,
	},
	tracing::Instrument as _,
};

mod artifact;
mod blob;
mod checkout;
mod fixup;
mod graph;
mod index;
mod input;
mod lock;
mod path;
mod solve;
mod store;

type IndexObjectArgs =
	IndexMap<tg::object::Id, tangram_index::object::put::Arg, tg::id::BuildHasher>;

type IndexCheckoutArgs = Vec<tangram_index::checkout::put::Arg>;

type CacheArgs = IndexMap<tg::object::Id, tangram_cache::object::put::Arg, tg::id::BuildHasher>;

type GraphData = IndexMap<tg::graph::Id, tg::graph::data::Leaf, tg::id::BuildHasher>;

type Tasks =
	tangram_futures::task::Map<TaskKey, (), tg::progress::Handle<TaskOutput>, fnv::FnvBuildHasher>;

/// The checkin component.
#[derive(Clone)]
pub struct Component(Arc<State>);

pub struct State {
	tasks: Tasks,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct TaskKey {
	credentials: Option<Credentials>,
	options: tg::checkin::Options,
	principal: tg::Principal,
	root: PathBuf,
	updates: Vec<tg::specifier::Pattern>,
}

#[derive(Clone)]
enum WatchObservation {
	Present { id: tg::watch::Id, version: u64 },
	Vacant,
}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		// Create the checkin tasks.
		let tasks = tangram_futures::task::Map::default();
		let state = State { tasks };

		Self(Arc::new(state))
	}
}

impl Component {
	#[tracing::instrument(
		fields(path = ?arg.path, root = arg.options.root),
		level = "trace",
		name = "checkin",
		skip_all
	)]
	pub(crate) async fn checkin(
		&self,
		session: &Session,
		mut arg: tg::checkin::Arg,
	) -> tg::Result<checkin::Stream> {
		// Refuse a destructive checkin from a client, which may hold writable descriptors to the files that the checkin renames into the server's storage.
		if arg.options.destructive && session.context.client.is_some() {
			return Err(tg::error!("only the server may check in destructively"));
		}

		if !session.server.checkouts_enabled() {
			return Err(tg::error!("checkouts are disabled"));
		}

		// Validate the arg.
		if session.server.config.advanced.multi_server {
			return Err(tg::error!("check-in is not supported in multi-server mode"));
		}

		// Get the caller's view of the filesystem.
		let filesystem = session.filesystem()?;

		// Resolve the watch preference before matching checkin tasks and watches, and do not watch the paths of a caller in a sandbox, which the server cannot watch at the paths that the caller names.
		arg.options.watch = Some(arg.options.watch() && !filesystem.is_sandbox());

		// Canonicalize against the mounted store, whose parents exist even without a physical checkout.
		if !arg.path.is_absolute() {
			return Err(tg::error!(path = ?arg.path, "the path must be absolute"));
		}
		arg.path = tokio::task::spawn_blocking({
			let filesystem = filesystem
				.clone()
				.with_store_path(session.server.store_path());
			let path = arg.path.clone();
			move || filesystem.canonicalize_parent(&path)
		})
		.await
		.map_err(|error| tg::error!(!error, "the canonicalize task panicked"))?
		.map_err(|error| tg::error!(!error, path = %arg.path.display(), "failed to canonicalize the path's parent"))?;

		// Recognize the store path after resolving parent symlinks and traversal components.
		if let Some(output) = self
			.try_checkin_store_path(session, &filesystem, &arg.path, arg.options.public)
			.await?
		{
			let capacity = session.server.config.progress.channel_capacity;
			let progress = tg::progress::Handle::new(capacity);
			progress.output(output);
			return Ok(progress
				.stream(session.server.config.progress.interval)
				.boxed());
		}

		// Create the ignorer and determine the root.
		let ignorer = arg
			.options
			.ignore
			.then(tangram_server_checkin_common::create_ignorer)
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to create the ignorer"))?;
		let (root, ignorer) = if arg.options.root {
			(arg.path.clone(), ignorer)
		} else {
			self.checkin_find_root_path(&filesystem, &arg.path, ignorer)
				.await
				.map_err(|error| tg::error!(!error, "failed to find the root path"))?
		};

		let path = arg.path.clone();

		// Get or spawn the checkin task for the root.
		let key = TaskKey {
			credentials: filesystem.credentials().cloned(),
			options: arg.options.clone(),
			principal: session.context.principal.clone(),
			root: root.clone(),
			updates: arg.updates.clone(),
		};
		let capacity = session.server.config.progress.channel_capacity;
		let root_task = self.tasks.get_or_spawn_with_context(
			key,
			|| tg::progress::Handle::new(capacity),
			|progress, _stop| {
				let component = self.clone();
				let session = session.clone();
				let filesystem = filesystem.clone();
				let arg = arg.clone();
				let root = root.clone();
				async move {
					let result = AssertUnwindSafe(component.checkin_task(
						&session,
						&filesystem,
						arg,
						&root,
						ignorer,
						&progress,
					))
					.catch_unwind()
					.boxed()
					.await;
					match result {
						Ok(Ok(output)) => {
							crate::checkpoint!(
								session.server,
								"checkin.progress.output",
								path = %root.display(),
							)
							.await;
							progress.output(output);
						},
						Ok(Err(error)) => {
							progress.error(error);
						},
						Err(payload) => {
							let message = payload
								.downcast_ref::<String>()
								.map(String::as_str)
								.or(payload.downcast_ref::<&str>().copied());
							let error = tg::error!(?message, "the task panicked");
							progress.error(error);
						},
					}
				}
				.instrument(tracing::Span::current())
			},
		);

		// Get the root task's progress handle.
		let root_progress = root_task.context().clone();

		// Create the progress.
		let capacity = session.server.config.progress.channel_capacity;
		let progress = tg::progress::Handle::new(capacity);

		// Spawn the task.
		let now = session.server.clock.unix_timestamp();
		let checkin_path = arg.path.clone();
		let task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			let progress = progress.clone();
			move |_| async move {
				// Forward events from the root progress stream.
				let mut output = None;
				crate::checkpoint!(
					session.server,
					"checkin.progress.subscribe",
					path = %path.display(),
				)
				.await;
				let mut stream =
					std::pin::pin!(root_progress.stream(session.server.config.progress.interval));
				crate::checkpoint!(
					session.server,
					"checkin.progress.subscribed",
					path = %path.display(),
				)
				.await;
				while let Some(event) = stream.next().await {
					if let Some(output_) = progress.forward(event) {
						output = Some(output_);
					}
				}
				let Some(output) = output else {
					progress.error(tg::error!("failed to get the output"));
					return;
				};

				// Look up the path in the graph.
				let Some(index) = output.graph.paths.get(&checkin_path).copied() else {
					progress.error(tg::error!("failed to get the node"));
					return;
				};

				// Get the node.
				let node = output.graph.nodes.get(&index).unwrap();
				let object_permissions = node
					.id
					.as_ref()
					.filter(|id| output.graph.ids.contains_key(*id))
					.map_or(node.permissions, |id| output.graph.object_permissions(id));

				// Determine the id.
				let id =
					if let tg::graph::data::Edge::Pointer(pointer) = node.edge.as_ref().unwrap() {
						// A reused watch may not have stored a pointer artifact for this graph member.
						let result = component
							.checkin_store_and_index_pointer_artifact(
								&session,
								node,
								pointer,
								object_permissions,
							)
							.await;
						match result {
							Ok(id) => id,
							Err(error) => {
								progress.error(error);
								return;
							},
						}
					} else {
						node.id.as_ref().unwrap().clone().try_into().unwrap()
					};

				// Create and send the output.
				let mut options = tg::referent::Options::with_path(path);
				let permission = if object_permissions.contains(Set::SUBTREE) {
					tg::authorization::permission::object::Permission::Subtree
				} else {
					tg::authorization::permission::object::Permission::Node
				};
				let expires_at = now
					+ session
						.server
						.config
						.object
						.permission_time_to_live
						.as_secs()
						.to_i64()
						.unwrap();
				session
					.cache_permissions(
						id.clone().into(),
						vec![tg::authorization::Permission::Object(permission)],
						None,
						Some(expires_at),
					)
					.await;
				let token = match session.server.components.authorization.create_token(
					&session,
					id.clone().into(),
					vec![tg::authorization::Permission::Object(permission)],
					expires_at,
				) {
					Ok(token) => token,
					Err(error) => {
						progress.error(error);
						return;
					},
				};
				if let Some(token) = token {
					options.tokens.insert_local_authorization(token);
				}
				let referent = tg::Referent { node: id, options };
				let output = tg::checkin::Output { artifact: referent };
				progress.output(output);
			}
		});

		let stream = progress
			.stream(session.server.config.progress.interval)
			.attach(task)
			.attach(root_task)
			.boxed();

		Ok(stream)
	}

	pub(crate) fn checkin_merge_object_token(
		session: &Session,
		graph: &mut Graph,
		next: usize,
		id: &tg::object::Id,
		token: &tg::authorization::Token,
	) {
		if token.body.resource != tg::Id::from(id.clone())
			|| !session
				.server
				.components
				.authorization
				.verify_token(session, token)
		{
			return;
		}

		// Verify tokens with a subject together before propagating permissions through the graph.
		if token.body.has_subject() {
			graph
				.tokens
				.entry(id.clone())
				.or_default()
				.insert_local_authorization(token.clone());
			return;
		}

		let object_permissions = Self::checkin_object_token_permissions(token);
		Self::checkin_merge_object_permissions(graph, next, id, object_permissions);
	}

	fn checkin_object_token_permissions(token: &tg::authorization::Token) -> Set {
		let mut permissions = Set::empty();
		for permission in &token.body.permissions {
			if let tg::authorization::Permission::Object(permission) = permission {
				permissions.insert(Set::from_permission(*permission));
			}
		}
		permissions
	}

	async fn checkin_verify_object_tokens(
		session: &Session,
		graph: &mut Graph,
		next: usize,
	) -> tg::Result<()> {
		let mut ids = Vec::new();
		let mut args = Vec::new();
		for (id, tokens) in std::mem::take(&mut graph.tokens) {
			let mut permissions = Set::empty();
			for token in tokens.local_authorization() {
				permissions.insert(Self::checkin_object_token_permissions(token));
			}
			permissions.remove(graph.object_permissions(&id));
			if permissions.is_empty() {
				continue;
			}
			let resource = tg::Referent::with_node_and_tokens(id.clone(), tokens);
			let permissions = tg::authorization::permission::Set::Object(permissions);
			ids.push(id);
			args.push((
				session.context.principal.clone(),
				resource,
				permissions,
				None,
			));
		}
		if args.is_empty() {
			return Ok(());
		}

		// Checkin can proceed without any permissions a failed sync could not prove.
		let arg = tangram_server_core::authorization::BatchArg {
			current_sync: None,
			defer_sync_errors: true,
			required: None,
			search: true,
		};
		let outputs = session
			.server
			.authorize_batch(&session.context, args, arg)
			.await?;
		for (id, output) in std::iter::zip(ids, outputs) {
			let tg::authorization::permission::Set::Object(permissions) = output.permissions else {
				unreachable!()
			};
			if !permissions.is_empty() {
				Self::checkin_merge_object_permissions(graph, next, &id, permissions);
			}
		}

		Ok(())
	}

	fn checkin_merge_object_permissions(
		graph: &mut Graph,
		next: usize,
		id: &tg::object::Id,
		new_permissions: Set,
	) -> usize {
		let index = graph.get_or_create_object_node(id, next);
		let permissions = &mut graph.nodes.get_mut(&index).unwrap().permissions;
		permissions.insert(new_permissions);
		if permissions.contains(Set::SUBTREE) {
			permissions.insert(Set::NODE);
		}

		index
	}

	fn checkin_record_object_children(
		graph: &mut Graph,
		next: usize,
		id: &tg::object::Id,
		children: impl FnOnce(&mut std::collections::BTreeSet<tg::object::Id>),
	) {
		let mut new_children = std::collections::BTreeSet::new();
		children(&mut new_children);
		let parent = graph.get_or_create_object_node(id, next);
		for id in new_children {
			let child = graph.get_or_create_object_node(&id, next);
			graph.add_object_edge(parent, child);
		}
	}

	fn checkin_record_object_data(
		graph: &mut Graph,
		next: usize,
		id: &tg::object::Id,
		data: &tg::object::Data,
	) {
		let index = graph.get_or_create_object_node(id, next);
		if data.is_graph() || graph.nodes.get(&index).unwrap().object_complete {
			return;
		}
		Self::checkin_record_object_children(graph, next, id, |children| {
			data.children(children);
		});
		graph.nodes.get_mut(&index).unwrap().object_complete = true;
	}

	// Check in the artifact.
	async fn checkin_task(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		arg: tg::checkin::Arg,
		root: &Path,
		ignorer: Option<ignore::Ignorer>,
		progress: &tg::progress::Handle<TaskOutput>,
	) -> tg::Result<TaskOutput> {
		// Validate the arg.
		if arg.options.destructive && arg.options.ignore {
			return Err(tg::error!("ignore is forbidden for destructive checkins"));
		}

		// Find the checkout store, skipping server data directories.
		let store_path = tokio::task::spawn_blocking({
			let filesystem = filesystem.clone();
			let tangram_path = root.join(".tangram");
			move || {
				let store_path = tangram_path.join("store");
				let store_path = if filesystem
					.try_exists(&store_path)
					.is_ok_and(|exists| exists)
					&& !filesystem
						.try_exists(&tangram_path.join("version"))
						.map_err(|error| {
							tg::error!(!error, "failed to check for the server directory version")
						})? {
					Some(store_path)
				} else {
					None
				};
				Ok::<_, tg::Error>(store_path)
			}
		})
		.await
		.map_err(|error| tg::error!(!error, "the checkout store task panicked"))??;
		let watch_key = watch::Key {
			credentials: filesystem.credentials().cloned(),
			options: arg.options.clone(),
			path: root.to_owned(),
			principal: session.context.principal.clone(),
		};

		// Attempt to get the graph, lock, and solutions from a watcher.
		let snapshot = if arg.options.watch() {
			session
				.server
				.components
				.watch
				.try_get_snapshot(&watch_key)
				.await?
		} else {
			None
		};
		let (mut graph, lock, mut solutions, watch_observation) = if let Some(snapshot) = snapshot {
			// Rebuild the graph when explicit updates invalidate its solved nodes.
			let (graph, solutions) = if arg.updates.is_empty() {
				(snapshot.graph, snapshot.solutions)
			} else {
				(Graph::default(), Solutions::default())
			};
			let lock = snapshot.lock;
			let watch_observation = WatchObservation::Present {
				id: snapshot.id,
				version: snapshot.version,
			};
			(graph, lock, solutions, watch_observation)
		} else {
			let graph = Graph::default();
			let lock = None;
			let solutions = Solutions::default();
			let watch_observation = WatchObservation::Vacant;
			(graph, lock, solutions, watch_observation)
		};
		if arg.options.watch() {
			let updates = arg
				.updates
				.iter()
				.map(ToString::to_string)
				.collect::<Vec<_>>()
				.join(",");
			crate::checkpoint!(
				session.server,
				"checkin.watch.snapshot",
				path = %root.display(),
				solve = arg.options.solve,
				updates,
			)
			.await;
		}

		// Revalidate the lock before reusing a watched graph.
		let lock = if arg.options.lock.is_some() {
			let current = Self::checkin_try_read_lock(filesystem, root).await?;
			if lock.as_deref() != current.as_ref() {
				graph = Graph::default();
				solutions = Solutions::default();
			}
			current.map(Arc::new)
		} else {
			None
		};

		// Get the next node index.
		let mut next = graph.next;

		// Spawn the fixup task.
		let (fixup_task, fixup_sender) = if arg.options.destructive {
			let (sender, receiver) = std::sync::mpsc::channel();
			let task = tokio::task::spawn_blocking(move || Self::checkin_fixup_task(&receiver))
				.map(|result| {
					result
						.map_err(|error| tg::error!(!error, "the fixup task panicked"))
						.and_then(|result| result)
				});
			(Some(task), Some(sender))
		} else {
			(None, None)
		};

		// Collect input, and collect it again from an empty graph when the index has no record of a reused graph's root object.
		let mut ignorer = ignorer;
		let mut reuse = true;
		let mut graph = loop {
			// Collect input.
			let collected = tokio::task::spawn_blocking({
				let filesystem = filesystem.clone();
				let session = session.clone();
				let arg = arg.clone();
				let ignorer = ignorer.take();
				let fixup_sender = fixup_sender.clone();
				let store_path = store_path.clone();
				let lock = lock.clone();
				let progress = progress.clone();
				let root = root.to_owned();
				move || {
					let arg = input::CheckinInputArg {
						arg: &arg,
						filesystem: &filesystem,
						fixup_sender,
						graph: &mut graph,
						ignorer,
						lock: lock.as_deref(),
						next,
						progress,
						root: &root,
						store_path: store_path.as_deref(),
					};
					Self::checkin_input(&session, arg)?;
					Ok::<_, tg::Error>(graph)
				}
			})
			.await
			.map_err(|error| tg::error!(!error, "the checkin input task panicked"))??;

			// Return immediately when a watched checkin has no changes and the index has a record of its root object.
			if reuse
				&& let WatchObservation::Present { id, version } = &watch_observation
				&& collected.next == next
			{
				let current = session
					.server
					.components
					.watch
					.is_current(&watch_key, id, &collected, *version)
					.await;
				if !current {
					return Err(tg::error!("files were modified during checkin"));
				}
				if self
					.checkin_touch_watched_root(session, &collected, root, &watch_key, id)
					.await?
				{
					let output = TaskOutput { graph: collected };
					return Ok(output);
				}

				// Discard the reused graph and solutions, so that the checkin stores and indexes every object again.
				graph = Graph::default();
				next = graph.next;
				solutions = Solutions::default();
				ignorer = arg
					.options
					.ignore
					.then(tangram_server_checkin_common::create_ignorer)
					.transpose()
					.map_err(|error| tg::error!(!error, "failed to create the ignorer"))?;
				reuse = false;
				continue;
			}

			break collected;
		};

		// Drop the fixup sender, so that the fixup task ends once the input is collected.
		drop(fixup_sender);

		// Solve.
		if arg.options.solve {
			let solve_arg = solve::CheckinSolveArg {
				arg: &arg,
				graph: &mut graph,
				lock: lock.clone(),
				next,
				progress,
				root,
				solutions: &mut solutions,
			};
			self.checkin_solve(session, solve_arg)
				.boxed()
				.await
				.map_err(|error| tg::error!(!error, "failed to solve dependencies"))?;
		}
		// Get reference path edges.
		let paths = self
			.checkin_path_get_edges(session, &graph, next)
			.await
			.map_err(|error| tg::error!(!error, "failed to get reference path edges"))?;

		// Set the touch time.
		let touched_at = session.server.clock.unix_timestamp();

		// Create the output collections.
		let mut cache_args = IndexMap::default();
		let mut index_object_args = IndexMap::default();
		let mut index_checkout_args = Vec::new();
		let mut graph_data = IndexMap::default();

		// Create blobs.
		let create_blobs_arg = blob::CheckinCreateBlobsArg {
			arg: &arg,
			filesystem,
			graph: &mut graph,
			next,
			cache_args: &mut cache_args,
			index_object_args: &mut index_object_args,
			touched_at,
			progress,
		};
		let mut temps = self
			.checkin_create_blobs(session, create_blobs_arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to create blobs"))?;

		// Create artifacts.
		let create_artifacts_arg = artifact::CheckinCreateArtifactsArg {
			arg: &arg,
			graph: &mut graph,
			paths: &paths,
			next,
			cache_args: &mut cache_args,
			index_object_args: &mut index_object_args,
			index_checkout_args: &mut index_checkout_args,
			graph_data: &mut graph_data,
			root,
			time_to_touch: session.server.config.object.time_to_touch,
			touched_at,
		};
		Self::checkin_create_artifacts(create_artifacts_arg)?;

		// Compute the permissions for the new objects.
		Self::checkin_verify_object_tokens(session, &mut graph, next).await?;
		Self::checkin_compute_permissions(&mut graph, &index_object_args, next)?;

		// Check out.
		let mut checkout_put = None;
		if arg.options.checkout_pointers {
			if let Some(task) = fixup_task {
				task.await
					.map_err(|error| tg::error!(!error, "failed to run the fixup task"))?;
			}
			let checkout_arg = checkout::CheckinCheckoutArg {
				arg: &arg,
				filesystem,
				graph: &graph,
				graph_data: &mut graph_data,
				index_checkout_args: &mut index_checkout_args,
				next,
				progress,
				root,
				temps: &mut temps,
			};
			checkout_put = self
				.checkin_checkout(session, checkout_arg)
				.await
				.map_err(|error| tg::error!(!error, "failed to check out"))?;
		}

		// Store.
		self.checkin_store(session, cache_args.into_values().collect(), progress)
			.await
			.map_err(|error| tg::error!(!error, "failed to write the objects to the cache"))?;

		// Write the lock.
		crate::checkpoint!(
			session.server,
			"checkin.lock.write",
			path = %root.display(),
		)
		.await;
		let root_is_directory = graph
			.paths
			.get(root)
			.and_then(|index| graph.nodes.get(index))
			.is_some_and(|node| node.variant.is_directory());
		let lockfile_path = if root_is_directory {
			Some(root.join(tg::module::LOCKFILE_FILE_NAME))
		} else {
			tg::module::lockfile_path_for_module(root)
		};
		let lockfile_parent = lockfile_path
			.as_deref()
			.and_then(Path::parent)
			.filter(|parent| *parent != root && graph.paths.get(parent).is_some())
			.map(Path::to_owned);
		let root_unchanged_before_lock = arg.options.lock.is_some()
			&& !arg.options.destructive
			&& Self::checkin_path_unchanged(filesystem, &graph, root).await;
		let lockfile_parent_unchanged_before_lock = match lockfile_parent.as_deref() {
			Some(parent) => Self::checkin_path_unchanged(filesystem, &graph, parent).await,
			None => false,
		};
		let begin_lock_write = async {
			match &watch_observation {
				WatchObservation::Present { id, version } => {
					let lock_write = session
						.server
						.components
						.watch
						.begin_lock_write(&watch_key, id, &graph, *version)
						.await?;

					Ok(Some(lock_write))
				},
				WatchObservation::Vacant => Ok(None),
			}
		};
		progress.spinner("locking", "locking");
		let (lock, lock_write) = self
			.checkin_write_lock(filesystem, &arg, &graph, next, lock, root, begin_lock_write)
			.await
			.map_err(|error| tg::error!(!error, "failed to create the lock"))?;
		progress.finish("locking");

		// Record the metadata of the root and of the lockfile's parent after the lock write only if they were unchanged before the lock write and their non-ignored entries still match the graph.
		if arg.options.lock.is_some() && !arg.options.destructive {
			let root_is_dir = graph
				.paths
				.get(root)
				.and_then(|index| graph.nodes.get(index))
				.is_some_and(|node| node.variant.is_directory());
			if root_unchanged_before_lock
				&& (!root_is_dir
					|| Self::checkin_directory_unchanged(
						filesystem,
						&graph,
						root,
						root,
						arg.options.ignore,
						store_path.as_deref(),
					)
					.await)
			{
				let metadata = tokio::task::spawn_blocking({
					let filesystem = filesystem.clone();
					let root = root.to_owned();
					move || filesystem.symlink_metadata(&root)
				})
				.await
				.map_err(|error| tg::error!(!error, "the metadata task panicked"))?
				.map_err(|error| tg::error!(!error, "failed to read the root metadata"))?;
				let index = graph.paths.get(root).unwrap();
				graph.nodes.get_mut(index).unwrap().path_metadata = Some(metadata);
			}
			if let Some(parent) = &lockfile_parent
				&& lockfile_parent_unchanged_before_lock
				&& Self::checkin_directory_unchanged(
					filesystem,
					&graph,
					parent,
					root,
					arg.options.ignore,
					store_path.as_deref(),
				)
				.await
			{
				let metadata = tokio::task::spawn_blocking({
					let filesystem = filesystem.clone();
					let parent = parent.clone();
					move || filesystem.symlink_metadata(&parent)
				})
				.await
				.map_err(|error| tg::error!(!error, "the metadata task panicked"))?
				.map_err(|error| {
					tg::error!(!error, "failed to read the lockfile parent metadata")
				})?;
				let index = graph.paths.get(parent).unwrap();
				graph.nodes.get_mut(index).unwrap().path_metadata = Some(metadata);
			}
		}

		// Create the index writes.
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let index_arg = index::CheckinIndexArg {
			arg: &arg,
			checkout_put,
			graph: &graph,
			index_checkout_args,
			index_object_args,
			root,
			touched_at,
		};
		let mut index_arg = Self::checkin_index(session, index_arg)?;
		// Put the account's storage entries for the objects in the root's subtree.
		if let Some(account) = &account {
			let index = graph.paths.get(root).unwrap();
			let object = graph.nodes.get(index).unwrap().id.as_ref().unwrap().clone();
			tangram_index::usage::storage::put::put_account_objects(
				&mut index_arg.writes,
				account,
				&[object],
				touched_at,
			);
		}

		// Create or update the watcher, which enqueues the index writes, or enqueue them without a watcher.
		if session
			.server
			.config
			.watch
			.as_ref()
			.is_some_and(|_| arg.options.watch())
		{
			let updates = arg
				.updates
				.iter()
				.map(ToString::to_string)
				.collect::<Vec<_>>()
				.join(",");
			crate::checkpoint!(
				session.server,
				"checkin.watch.update",
				nodes = graph.nodes.len(),
				path = %root.display(),
				solve = arg.options.solve,
				updates,
			)
			.await;

			// Verify that the lock has the expected contents.
			if lock_write.is_some() {
				let actual_lock = Self::checkin_try_read_lock(filesystem, root).await?;
				if lock.as_deref() != actual_lock.as_ref() {
					return Err(tg::error!("the lock was modified during checkin"));
				}
			}

			// Create or update the watcher.
			match watch_observation {
				WatchObservation::Present { id, version } => {
					let index = Self::checkin_enqueue_index(session, index_arg, &arg, root).boxed();
					let update_arg = watch::UpdateArg {
						graph: graph.clone(),
						index,
						lock,
						lock_write,
						next,
						solutions,
						version,
					};
					session
						.server
						.components
						.watch
						.update(&watch_key, &id, update_arg)
						.await?;
				},
				WatchObservation::Vacant => {
					let index = Self::checkin_enqueue_index(session, index_arg, &arg, root).boxed();
					let create_arg = watch::CreateArg {
						graph: graph.clone(),
						index,
						lock,
						next,
						solutions,
					};
					session
						.server
						.components
						.watch
						.create(&session.server, watch_key, create_arg)
						.await?;
				},
			}
		} else {
			session
				.server
				.components
				.indexer
				.enqueue(
					&session.server,
					tangram_server_core::indexer::EnqueueArg::with_index(index_arg),
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to index the checkin"))?;
		}

		let output = TaskOutput { graph };

		Ok(output)
	}

	async fn checkin_path_unchanged(filesystem: &Filesystem, graph: &Graph, path: &Path) -> bool {
		let graph = graph.clone();
		let path = path.to_owned();
		let filesystem = filesystem.clone();
		tokio::task::spawn_blocking(move || {
			tangram_server_checkin_common::path_unchanged_with_disk(
				&Disk(&filesystem),
				&graph,
				&path,
			)
		})
		.await
		.unwrap_or(false)
	}

	async fn checkin_directory_unchanged(
		filesystem: &Filesystem,
		graph: &Graph,
		path: &Path,
		root: &Path,
		ignore: bool,
		store_path: Option<&Path>,
	) -> bool {
		let graph = graph.clone();
		let path = path.to_owned();
		let root = root.to_owned();
		let store_path = store_path.map(Path::to_owned);
		let filesystem = filesystem.clone();
		tokio::task::spawn_blocking(move || {
			tangram_server_checkin_common::directory_unchanged_with_disk(
				&Disk(&filesystem),
				&graph,
				&path,
				&root,
				ignore,
				store_path.as_deref(),
			)
		})
		.await
		.unwrap_or(false)
	}

	async fn checkin_try_read_lock(
		filesystem: &Filesystem,
		root: &Path,
	) -> tg::Result<Option<tg::graph::data::Leaf>> {
		let filesystem = filesystem.clone();
		let root = root.to_owned();
		let lock = tokio::task::spawn_blocking(move || {
			let metadata = filesystem.symlink_metadata(&root)?;
			let contents = if metadata.is_dir() {
				let lockfile_path = root.join(tg::module::LOCKFILE_FILE_NAME);
				filesystem.try_read(&lockfile_path)?
			} else if metadata.is_file() {
				let lockfile = tg::module::lockfile_path_for_module(&root)
					.map(|path| filesystem.try_read(&path))
					.transpose()?
					.flatten();
				if let Some(lockfile) = lockfile {
					Some(lockfile)
				} else {
					let object = filesystem.xattrs(&root)?;
					tg::file::xattrs::read_lock_with_object(&object)?
				}
			} else {
				None
			};
			let Some(contents) = contents else {
				return Ok(None);
			};
			let lock = serde_json::from_slice(&contents)
				.map_err(|error| tg::error!(!error, "failed to deserialize the lock"))?;
			Ok::<_, tg::Error>(Some(lock))
		})
		.await
		.map_err(|error| tg::error!(!error, "the lock read task panicked"))?
		.map_err(|error| tg::error!(!error, "failed to read the lock"))?;

		Ok(lock)
	}

	async fn checkin_touch_watched_root(
		&self,
		session: &Session,
		graph: &Graph,
		root: &Path,
		watch_key: &watch::Key,
		id: &tg::watch::Id,
	) -> tg::Result<bool> {
		// Get the root object.
		let Some(object) = graph
			.paths
			.get(root)
			.and_then(|index| graph.nodes.get(index))
			.and_then(|node| node.id.clone())
		else {
			return Ok(false);
		};

		// Touch the root object, which keeps its subtree alive.
		let permissions =
			tg::authorization::permission::Set::Object(graph.object_permissions(&object));
		let output = session
			.server
			.components
			.object
			.touch_authorized_objects(
				session,
				std::slice::from_ref(&object),
				std::slice::from_ref(&permissions),
			)
			.await
			.map_err(|error| tg::error!(!error, %object, "failed to touch the root object"))?
			.pop()
			.unwrap();
		if output.is_none() {
			return Ok(false);
		}

		// Reset the watch's ttl timer.
		session
			.server
			.components
			.watch
			.reset_timeout(watch_key, id)
			.await;

		Ok(true)
	}

	pub(crate) async fn checkin_find_root_path(
		&self,
		filesystem: &Filesystem,
		path: &Path,
		mut ignorer: Option<ignore::Ignorer>,
	) -> tg::Result<(PathBuf, Option<ignore::Ignorer>)> {
		let filesystem = filesystem.clone();
		let path = path.to_owned();
		let output = tokio::task::spawn_blocking(move || {
			let mut output = None;
			for ancestor in path.ancestors() {
				// Stop at the first ancestor that is outside the caller's directories, because every ancestor above it is outside them too.
				if !filesystem.is_reachable(ancestor) {
					break;
				}
				let metadata = filesystem.symlink_metadata(ancestor)?;
				if metadata.is_dir()
					&& filesystem
						.try_get_root_module_file_name(ancestor)?
						.is_some()
					&& ignorer
						.as_mut()
						.map(|ignorer| {
							path_is_ignored_within(&filesystem, ignorer, ancestor, &path)
						})
						.transpose()?
						.is_none_or(|ignore| !ignore)
				{
					output.replace(ancestor.to_owned());
				}
			}
			let output = output.unwrap_or(path);
			Ok::<_, tg::Error>((output, ignorer))
		})
		.await
		.map_err(|error| tg::error!(!error, "the checkin root task panicked"))??;
		Ok(output)
	}

	pub(crate) async fn checkin_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Get the arg.
		let arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		// Get the stream.
		let stream = self
			.checkin(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the checkin"))?;

		let (content_type, body) = match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::TEXT, mime::EVENT_STREAM)) => {
				let content_type = mime::TEXT_EVENT_STREAM;
				let stream = stream.map(|result| match result {
					Ok(event) => event.try_into(),
					Err(error) => error.try_into(),
				});
				(Some(content_type), BoxBody::with_sse_stream(stream))
			},

			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		};

		// Create the response.
		let mut response = http::Response::builder();
		if let Some(content_type) = content_type {
			response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		}
		let response = response.body(body).unwrap();

		Ok(response)
	}
}

impl Default for Component {
	fn default() -> Self {
		Self::new()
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
			// Abort the checkin tasks.
			self.tasks.abort_all();
			let results = self.tasks.wait().await;
			for result in results {
				if let Err(error) = result
					&& !error.is_cancelled()
				{
					tracing::error!(?error, "a checkin task panicked");
				}
			}
			tracing::trace!("checkin tasks");
		}
		.boxed()
	}

	fn abort(&self) {
		self.tasks.abort_all();
	}
}

impl tangram_server_core::checkin::Component for Component {
	fn checkin<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::checkin::Arg,
	) -> BoxFuture<'a, tg::Result<checkin::Stream>> {
		self.checkin(session, arg).boxed()
	}

	fn checkin_request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.checkin_request(session, request).boxed()
	}
}

pub(crate) struct Disk<'a>(pub(crate) &'a Filesystem);

impl tangram_server_checkin_common::Disk for Disk<'_> {
	fn read_dir(&self, path: &Path) -> std::io::Result<Vec<std::ffi::OsString>> {
		let entries = self
			.0
			.read_dir(path)
			.map_err(std::io::Error::other)?
			.into_iter()
			.map(|entry| entry.name)
			.collect();
		Ok(entries)
	}

	fn try_read_to_string(&self, path: &Path) -> std::io::Result<Option<String>> {
		let Some(bytes) = self.0.try_read(path).map_err(std::io::Error::other)? else {
			return Ok(None);
		};
		let string = String::from_utf8(bytes)
			.map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
		Ok(Some(string))
	}

	fn try_symlink_metadata(&self, path: &Path) -> std::io::Result<Option<std::fs::Metadata>> {
		self.0
			.try_symlink_metadata(path)
			.map_err(std::io::Error::other)
	}
}

fn path_is_ignored_within(
	filesystem: &Filesystem,
	ignorer: &mut ignore::Ignorer,
	root: &Path,
	path: &Path,
) -> tg::Result<bool> {
	use tangram_server_checkin_common::Disk as _;

	// Check each path from the root down to the path, so that a path inside an ignored directory is ignored.
	let mut paths = path
		.ancestors()
		.take_while(|ancestor| *ancestor != root)
		.collect::<Vec<_>>();
	paths.reverse();
	for path in paths {
		let is_directory = filesystem
			.try_symlink_metadata(path)?
			.is_some_and(|metadata| metadata.is_dir());
		let mut read = |path: &Path| Disk(filesystem).try_read_to_string(path);
		let ignored = ignorer
			.matches_with(Some(root), path, is_directory, &mut read)
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to check if the path is ignored"),
			)?;
		if ignored {
			return Ok(true);
		}
	}

	Ok(false)
}
