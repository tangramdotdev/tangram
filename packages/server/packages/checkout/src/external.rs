use {
	crate::Component,
	futures::{FutureExt as _, Stream, TryStreamExt as _},
	num::ToPrimitive as _,
	reflink_copy::reflink,
	std::{
		collections::HashSet,
		os::{
			fd::{AsFd as _, BorrowedFd},
			unix::{ffi::OsStrExt as _, fs::PermissionsExt as _},
		},
		panic::AssertUnwindSafe,
		path::{Path, PathBuf},
		pin::pin,
	},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_server_core::Session,
	tangram_util::read::InspectReader,
};

mod lock;

struct State {
	arg: tg::checkout::Arg,
	artifact: tg::artifact::Id,
	graphs: tangram_server_core::graph::Graphs,
	lock: Option<lock::Output>,
	path: PathBuf,
	progress: tg::progress::Handle<tg::checkout::Output>,
	store_path: Option<PathBuf>,
	store_path_created: bool,
	visited: HashSet<tg::artifact::Id, tg::id::BuildHasher>,
	visited_graphs: HashSet<tg::graph::Id, tg::id::BuildHasher>,
	visiting: HashSet<tg::artifact::Id, tg::id::BuildHasher>,
	xattr_capabilities: tg::file::xattrs::Options,
}

#[derive(Clone)]
pub struct Item {
	pub graph: Option<tg::graph::Id>,
	pub id: tg::artifact::Id,
	pub node: tg::graph::data::Node,
}

impl Component {
	pub(crate) async fn checkout_external(
		&self,
		session: &Session,
		mut arg: tg::checkout::Arg,
		artifact: tg::Referent<tg::artifact::Id>,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<tg::checkout::Output>>> + Send + use<>,
	> {
		let path = arg
			.path
			.as_mut()
			.ok_or_else(|| tg::error!("expected the path to be set"))?;
		*path = session
			.server
			.components
			.runner
			.host_path_for_guest_path(session, path)?;

		let capacity = session.server.config.progress.channel_capacity;
		let progress = tg::progress::Handle::new(capacity);
		let task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			let artifact_id = artifact.node.clone();
			let arg = arg.clone();
			let progress = progress.clone();
			move |_| async move {
				// Ensure the artifact is available.
				let result = component
					.checkout_ensure_available(&session, &artifact, &progress)
					.await
					.map_err(
						|error| tg::error!(!error, artifact = %artifact_id, "failed to ensure the artifact is available"),
					);
				if let Err(error) = result {
					tracing::warn!(error = %error.trace());
					progress.error(error);
					return;
				}

				progress.spinner("checkout", "checkout");
				progress.start(
					"artifacts".to_owned(),
					"artifacts".to_owned(),
					tg::progress::IndicatorFormat::Normal,
					Some(0),
					None,
				);
				progress.start(
					"bytes".to_owned(),
					"bytes".to_owned(),
					tg::progress::IndicatorFormat::Bytes,
					Some(0),
					None,
				);

				let result = AssertUnwindSafe(component.checkout_task(
					&session,
					artifact_id,
					arg,
					&progress,
				))
				.catch_unwind()
				.await;

				progress.finish_all();

				match result {
					Ok(Ok(output)) => {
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
						progress.error(tg::error!(?message, "the task panicked"));
					},
				}
			}
		});

		let stream = progress
			.stream(session.server.config.progress.interval)
			.and_then({
				let session = session.clone();
				move |event| {
					let session = session.clone();
					async move {
						if let tg::progress::Event::Output(mut output) = event {
							for path in &mut output.paths {
								*path = session
									.server
									.components
									.runner
									.host_path_for_guest_path(&session, path)?;
							}
							Ok(tg::progress::Event::Output(output))
						} else {
							Ok(event)
						}
					}
				}
			})
			.attach(task);

		Ok(stream)
	}

	pub(crate) async fn checkout_ensure_available(
		&self,
		session: &Session,
		artifact: &tg::Referent<tg::artifact::Id>,
		progress: &tg::progress::Handle<tg::checkout::Output>,
	) -> tg::Result<()> {
		let permissions = tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		);
		let storage = tg::storage::Set::Object(
			tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
		);
		if session
			.verify(artifact.clone(), permissions, storage, None)
			.await?
			.check_exhaustion()?
			.outcome
			== tangram_server_core::authorization::Outcome::Satisfied
		{
			return Ok(());
		}

		// Pull from the default remote when it is configured.
		if let Some(source) = self.checkout_pull_source(session).await? {
			let arg = tg::pull::Arg {
				nodes: vec![artifact.clone().map(tg::Id::from)],
				source: Some(source),
				..Default::default()
			};
			let (_, stream) = session
				.pull(arg)
				.await
				.map_err(|error| tg::error!(!error, "failed to pull the artifact"))?;
			progress.spinner("pull", "pull");
			let mut stream = pin!(stream);
			while let Some(event) = stream.try_next().await? {
				if event.is_output() {
					progress.finish_all();
					return Ok(());
				}
				progress.forward(Ok(event));
			}
			return Err(tg::error!("the artifact pull ended without an output"));
		}
		progress.finish_all();

		Err(tg::error!("failed to find the artifact"))
	}

	async fn checkout_task(
		&self,
		session: &Session,
		artifact: tg::artifact::Id,
		arg: tg::checkout::Arg,
		progress: &tg::progress::Handle<tg::checkout::Output>,
	) -> tg::Result<tg::checkout::Output> {
		// Get the path.
		let path = arg
			.path
			.clone()
			.ok_or_else(|| tg::error!("expected the path to be set"))?;

		// Canonicalize the path's parent.
		if !path.is_absolute() {
			return Err(tg::error!(?path, "the path must be absolute"));
		}
		let path = tangram_util::fs::canonicalize_parent(path)
			.await
			.map_err(|error| tg::error!(!error, "failed to canonicalize the path's parent"))?;

		// Determine the store path.
		let store_path: Option<PathBuf> = if artifact.is_directory() {
			Some(path.join(".tangram/store"))
		} else {
			None
		};

		// Check if an artifact exists at the path.
		let exists = tokio::fs::try_exists(&path).await.unwrap_or(false);

		// If an artifact exists, and this is not a forced checkout, then return an error.
		if exists && !arg.force {
			return Err(tg::error!(
				"there is an existing file system object at the path"
			));
		}

		// If an artifact exists, and this is a forced checkout, then return an error.
		if exists && arg.force {
			tangram_util::fs::remove(&path).await.ok();
		}

		// Checkout.
		let result = Task::spawn_blocking({
			let component = self.clone();
			let session = session.clone();
			let path = path.clone();
			let progress = progress.clone();
			move |_| {
				// Probe the destination filesystem's xattr value size.
				let directory = path
					.parent()
					.ok_or_else(|| tg::error!("expected the checkout path to have a parent"))?;
				let xattr_capabilities = crate::xattrs::probe(directory)?;

				// Create the state.
				let mut state = State {
					arg,
					artifact,
					graphs: tangram_server_core::graph::Graphs::default(),
					lock: None,
					path,
					progress,
					store_path,
					store_path_created: false,
					visited: HashSet::default(),
					visited_graphs: HashSet::default(),
					visiting: HashSet::default(),
					xattr_capabilities,
				};

				// Prepare the lock so all file xattrs share the space budget.
				state.lock = component.checkout_prepare_lock(&session, &state)?;

				// Get the item.
				let edge = tg::graph::data::Edge::Object(state.artifact.clone());
				let item = Self::checkout_get_item(&session, &state.graphs, edge, None)
					.map_err(|error| tg::error!(!error, "failed to get the item"))?;

				// Check out the artifact.
				let path = state.path.clone();
				component
					.checkout_artifact(&session, &mut state, &path, &item)
					.map_err(|error| tg::error!(!error, "failed to check out the artifact"))?;

				// Write the lock if necessary.
				Self::checkout_write_lock(&state)
					.map_err(|error| tg::error!(!error, "failed to write the lock"))?;

				// Set the owner if necessary.
				Self::checkout_set_owner(&session, &state)
					.map_err(|error| tg::error!(!error, "failed to set the owner"))?;

				Ok::<_, tg::Error>(())
			}
		})
		.wait()
		.await
		.map_err(|error| tg::error!(!error, "the checkout task panicked"))?;

		// Remove the output if checkout failed.
		if let Err(error) = result {
			tangram_util::fs::remove(&path).await.ok();
			return Err(error);
		}

		let output = tg::checkout::Output { paths: vec![path] };

		Ok(output)
	}

	// Give a checkout by a server that runs as root to the user who asked for it over the server's socket, so that the user owns what they check out as if they had created it.
	fn checkout_set_owner(session: &Session, state: &State) -> tg::Result<()> {
		// Only a server that runs as root creates files that it can give away, and only a request from the host has a user of the host as its peer.
		if unsafe { libc::geteuid() } != 0 {
			return Ok(());
		}
		let (tangram_server_core::context::Origin::Host, Some(peer)) =
			(session.context.origin, session.context.peer)
		else {
			return Ok(());
		};
		if peer.uid == 0 {
			return Ok(());
		}

		// Set the owner of the checkout, and of a lockfile beside it.
		Self::checkout_set_owner_at_path(session, &state.path, peer)?;
		if let Some(lock::Output::File { path, .. }) = &state.lock
			&& !path.starts_with(&state.path)
		{
			Self::checkout_set_owner_at_path(session, path, peer)?;
		}

		Ok(())
	}

	fn checkout_set_owner_at_path(
		session: &Session,
		path: &Path,
		peer: tangram_server_core::context::Peer,
	) -> tg::Result<()> {
		let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
			return Err(
				tg::error!(path = %path.display(), "expected a path with a parent and a name"),
			);
		};
		let flags = rustix::fs::OFlags::RDONLY
			| rustix::fs::OFlags::DIRECTORY
			| rustix::fs::OFlags::CLOEXEC;
		let parent = rustix::fs::open(parent, flags, rustix::fs::Mode::empty()).map_err(
			|error| tg::error!(!error, path = %parent.display(), "failed to open the directory"),
		)?;
		Self::checkout_set_owner_inner(session, parent.as_fd(), Path::new(name), peer)
	}

	// Set the owner of an entry of a directory and of everything below it. The user can replace a path while this runs, so that a path that named something that the checkout created comes to name something else. So this opens every entry once without following a symbolic link, refers to the entry by its descriptor from then on, leaves alone an entry that the server does not own, and gives a directory away only after everything in it.
	fn checkout_set_owner_inner(
		session: &Session,
		directory: BorrowedFd<'_>,
		name: &Path,
		peer: tangram_server_core::context::Peer,
	) -> tg::Result<()> {
		// Open the entry itself, even if it is a symbolic link.
		#[cfg(target_os = "linux")]
		let flags = rustix::fs::OFlags::PATH | rustix::fs::OFlags::NOFOLLOW;
		#[cfg(not(target_os = "linux"))]
		let flags =
			rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::SYMLINK | rustix::fs::OFlags::NONBLOCK;
		let flags = flags | rustix::fs::OFlags::CLOEXEC;
		let fd = rustix::fs::openat(directory, name, flags, rustix::fs::Mode::empty()).map_err(
			|error| tg::error!(!error, name = %name.display(), "failed to open the entry"),
		)?;

		// Leave alone an entry that the server does not own, because the checkout did not create it.
		let stat = rustix::fs::fstat(&fd).map_err(
			|error| tg::error!(!error, name = %name.display(), "failed to get the metadata"),
		)?;
		if stat.st_uid != unsafe { libc::geteuid() } {
			return Ok(());
		}

		// Set the owner of the entries of a directory before the directory, so that the user cannot change the directory while this reads it.
		if rustix::fs::FileType::from_raw_mode(stat.st_mode) == rustix::fs::FileType::Directory {
			futures::executor::block_on(tangram_server_core::checkpoint!(
				session.server,
				"checkout.owner.directory",
				name = %name.display(),
			));
			let flags = rustix::fs::OFlags::RDONLY
				| rustix::fs::OFlags::DIRECTORY
				| rustix::fs::OFlags::CLOEXEC;
			let entries = rustix::fs::openat(&fd, ".", flags, rustix::fs::Mode::empty())
				.and_then(rustix::fs::Dir::new)
				.map_err(
					|error| tg::error!(!error, name = %name.display(), "failed to read the directory"),
				)?;
			for entry in entries {
				let entry = entry
					.map_err(|error| tg::error!(!error, "failed to read the directory entry"))?;
				let entry = entry.file_name().to_bytes();
				if entry == b"." || entry == b".." {
					continue;
				}
				let entry = Path::new(std::ffi::OsStr::from_bytes(entry));
				Self::checkout_set_owner_inner(session, fd.as_fd(), entry, peer)?;
			}
		}

		// Set the owner of the entry by its descriptor.
		let uid = Some(rustix::fs::Uid::from_raw(peer.uid));
		let gid = Some(rustix::fs::Gid::from_raw(peer.gid));
		#[cfg(target_os = "linux")]
		let result = rustix::fs::chownat(&fd, "", uid, gid, rustix::fs::AtFlags::EMPTY_PATH);
		#[cfg(not(target_os = "linux"))]
		let result = rustix::fs::fchown(&fd, uid, gid);
		result.map_err(
			|error| tg::error!(!error, name = %name.display(), "failed to set the owner"),
		)?;

		Ok(())
	}

	fn checkout_dependency(
		&self,
		session: &Session,
		state: &mut State,
		item: &Item,
	) -> tg::Result<()> {
		if !state.arg.dependencies {
			return Ok(());
		}

		// If the item is in a graph, then check out the graph.
		if let Some(graph_id) = &item.graph {
			self.checkout_graph(session, state, graph_id)?;
			return Ok(());
		}

		if !state.visited.insert(item.id.clone()) {
			return Ok(());
		}
		let store_path = state
			.store_path
			.as_ref()
			.ok_or_else(|| tg::error!("cannot check out a dependency without a store path"))?;
		if !state.store_path_created {
			std::fs::create_dir_all(store_path)
				.map_err(|error| tg::error!(!error, "failed to create the store directory"))?;
			state.store_path_created = true;
		}
		let path = store_path.join(item.id.to_string());

		// Save and clear the visiting set for the dependency checkout. Dependencies are checked out to a separate location and should have their own cycle detection.
		let visiting = std::mem::take(&mut state.visiting);
		let result = self.checkout_artifact(session, state, &path, item);
		state.visiting = visiting;

		result
	}

	fn checkout_graph(
		&self,
		session: &Session,
		state: &mut State,
		graph_id: &tg::graph::Id,
	) -> tg::Result<()> {
		if !state.visited_graphs.insert(graph_id.clone()) {
			return Ok(());
		}

		// Load the graph's nodes.
		let graph_data =
			tangram_server_core::graph::get_leaf(&session.server.cache, &state.graphs, graph_id)?;

		// Get all items that need store path entries.
		let items = Self::checkout_entry_items_for_graph(graph_id, &graph_data)?;

		// Ensure the store path exists.
		let store_path = state
			.store_path
			.clone()
			.ok_or_else(|| tg::error!("cannot check out a dependency without a store path"))?;
		if !state.store_path_created {
			std::fs::create_dir_all(&store_path)
				.map_err(|error| tg::error!(!error, "failed to create the store directory"))?;
			state.store_path_created = true;
		}

		// Check out all the items in the graph.
		for item in items {
			// Skip if already visited.
			if !state.visited.insert(item.id.clone()) {
				continue;
			}

			let path = store_path.join(item.id.to_string());

			// Save and clear the visiting set for the dependency checkout.
			let visiting = std::mem::take(&mut state.visiting);
			let result = self.checkout_artifact(session, state, &path, &item);
			state.visiting = visiting;

			result?;
		}

		Ok(())
	}

	fn checkout_entry_items_for_graph(
		graph_id: &tg::graph::Id,
		graph_data: &tg::graph::data::Leaf,
	) -> tg::Result<Vec<Item>> {
		// Collect node indices which have incoming file dependency or symlink artifact edges in the graph.
		let mut marks = HashSet::<usize, fnv::FnvBuildHasher>::default();
		for node in &graph_data.nodes {
			match node {
				tg::graph::data::Node::File(file) => {
					for dependency in file.dependencies.values().flatten() {
						if let Some(tg::graph::data::Edge::Index(target_index)) = &dependency.node {
							marks.insert(*target_index);
						}
					}
				},
				tg::graph::data::Node::Symlink(symlink) => {
					if let Some(tg::graph::data::Edge::Index(target_index)) = &symlink.artifact {
						marks.insert(*target_index);
					}
				},
				tg::graph::data::Node::Directory(_) => {},
			}
		}

		// Create items for nodes with incoming dependency edges.
		let mut items = Vec::new();
		for index in marks {
			let node = graph_data
				.nodes
				.get(index)
				.ok_or_else(|| tg::error!("invalid graph node index"))?
				.clone();

			let pointer = tg::graph::data::Pointer {
				graph: graph_id.clone(),
				index,
				kind: node.kind(),
			};

			// Compute the artifact ID.
			let data: tg::artifact::data::Artifact = match node.kind() {
				tg::artifact::Kind::Directory => {
					tg::directory::Data::Pointer(pointer.clone()).into()
				},
				tg::artifact::Kind::File => tg::file::Data::Pointer(pointer.clone()).into(),
				tg::artifact::Kind::Symlink => tg::symlink::Data::Pointer(pointer.clone()).into(),
			};
			let bytes = data.serialize()?;
			let id = tg::artifact::Id::new(node.kind(), &bytes);

			items.push(Item {
				graph: Some(graph_id.clone()),
				id,
				node,
			});
		}

		Ok(items)
	}

	fn checkout_artifact(
		&self,
		session: &Session,
		state: &mut State,
		path: &Path,
		item: &Item,
	) -> tg::Result<()> {
		// Checkout the artifact.
		match &item.node {
			tg::graph::data::Node::Directory(node) => {
				self.checkout_directory(session, state, path, item, node)?;
			},
			tg::graph::data::Node::File(node) => {
				self.checkout_file(session, state, path, item, node)?;
			},
			tg::graph::data::Node::Symlink(node) => {
				self.checkout_symlink(session, state, path, item, node)?;
			},
		}

		Ok(())
	}

	fn checkout_directory(
		&self,
		session: &Session,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::Directory,
	) -> tg::Result<()> {
		let Item { graph, id, .. } = item;

		// Add to visiting set to detect cycles.
		state.visiting.insert(id.clone());

		// Create the directory.
		std::fs::create_dir_all(path).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the directory"),
		)?;

		// Collect all entries, recursively flattening branches.
		let entries = tangram_server_core::directory::collect_directory_entries(
			&session.server.cache,
			&state.graphs,
			node,
			graph.as_ref(),
		)?;

		// Recurse into the entries.
		for (name, edge) in entries {
			let path = path.join(&name);
			let item = Self::checkout_get_item(session, &state.graphs, edge, graph.as_ref())
				.map_err(|error| tg::error!(!error, "failed to get the item"))?;

			// Check for a cycle.
			if state.visiting.contains(&item.id) {
				return Err(tg::error!("detected a directory cycle"));
			}

			self.checkout_artifact(session, state, &path, &item)
				.map_err(|error| tg::error!(!error, "failed to check out the artifact"))?;
		}

		// Remove from visiting set.
		state.visiting.remove(id);

		// Retain the exact directory authorization token on the physical checkout.
		if let Some(token) = session
			.server
			.components
			.authorization
			.create_permanent_object_token(session, id)?
		{
			tg::file::xattrs::write_token(path, &token)?;
		}

		// Increment the progress.
		state.progress.increment("artifacts", 1);

		Ok(())
	}

	fn checkout_file(
		&self,
		session: &Session,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::File,
	) -> tg::Result<()> {
		let Item { graph, id, .. } = item;

		// Check out the dependencies.
		let mut references = Vec::with_capacity(node.dependencies.len());
		for (reference, dependency) in &node.dependencies {
			let mut reference = reference.clone();
			let Some(dependency) = dependency else {
				references.push(reference);
				continue;
			};
			let edge = match dependency.node.clone() {
				Some(tg::graph::data::Edge::Index(index)) => tg::graph::data::Edge::Index(index),
				Some(tg::graph::data::Edge::Pointer(graph)) => {
					tg::graph::data::Edge::Pointer(graph)
				},
				Some(tg::graph::data::Edge::Object(id)) => {
					let Ok(id) = id.try_into() else {
						references.push(reference);
						continue;
					};
					tg::graph::data::Edge::Object(id)
				},
				None => {
					references.push(reference);
					continue;
				},
			};
			let item = Self::checkout_get_item(session, &state.graphs, edge, graph.as_ref())
				.map_err(|error| tg::error!(!error, "failed to get the item"))?;
			session
				.server
				.components
				.authorization
				.add_permanent_token_to_object_reference(session, &mut reference, &item.id)?;
			references.push(reference);
			if item.id != state.artifact {
				self.checkout_dependency(session, state, &item)
					.map_err(|error| tg::error!(!error, "failed to check out the dependency"))?;
			}
		}

		let mut done = false;
		let contents = node
			.contents
			.as_ref()
			.ok_or_else(|| tg::error!("missing contents"))?;

		let src = &session.server.checkout_path().join(id.to_string());
		let dst = path;

		// Attempt to reflink the file.
		let result = reflink(src, dst);
		if result.is_ok() {
			let len = std::fs::symlink_metadata(dst)
				.map_err(|error| tg::error!(!error, "failed to get the metadata"))?
				.len();
			state.progress.increment("bytes", len);

			// Set the permissions.
			let mode = if node.executable { 0o755 } else { 0o644 };
			let permissions = std::fs::Permissions::from_mode(mode);
			std::fs::set_permissions(dst, permissions)
				.map_err(|error| tg::error!(!error, "failed to set the permissions"))?;

			done = true;
		}

		// Otherwise, write the file.
		if !done {
			let blob = tg::Blob::with_id(contents.clone());
			let mut reader = session
				.server
				.components
				.read
				.reader_sync(session, blob)
				.map_err(|error| tg::error!(!error, "failed to create the reader"))?;
			let mut reader = InspectReader::new(&mut reader, {
				|buffer| {
					let len = buffer.len().to_u64().unwrap();
					state.progress.increment("bytes", len);
				}
			});
			let mut file = std::fs::File::create(path)
				.map_err(|error| tg::error!(!error, ?path, "failed to create the file"))?;
			futures::executor::block_on(tangram_server_core::checkpoint!(
				session.server,
				"checkout.file.write",
				id = %id,
			));
			std::io::copy(&mut reader, &mut file)
				.map_err(|error| tg::error!(!error, ?path, "failed to write to the file"))?;

			// Set the permissions.
			let mode = if node.executable { 0o755 } else { 0o644 };
			let permissions = std::fs::Permissions::from_mode(mode);
			std::fs::set_permissions(path, permissions)
				.map_err(|error| tg::error!(!error, "failed to set the permissions"))?;
		}

		// Write all file xattrs with the required xattrs taking priority over tokens.
		let lock = if path == state.path {
			match &state.lock {
				Some(lock::Output::Attr { contents, .. }) => Some(contents.as_slice()),
				Some(lock::Output::File { .. }) | None => None,
			}
		} else {
			None
		};
		let module = node.module.as_ref().map(ToString::to_string);
		let required = [
			tg::file::xattrs::Required::Lock(lock),
			tg::file::xattrs::Required::Module(module.as_ref().map(String::as_bytes)),
		];
		let token = session
			.server
			.components
			.authorization
			.create_permanent_object_token(session, id)?;
		let xattrs = tg::file::xattrs::Arg {
			dependencies: (!references.is_empty()).then_some(references.as_slice()),
			required: &required,
			token: token.as_ref(),
		};
		tg::file::xattrs::write(path, xattrs, state.xattr_capabilities)?;

		// Wait until no child process has the file open for writing, so that it can be executed when the checkout returns.
		if node.executable {
			session.server.wait_for_file_writers_sync(path);
		}

		// Increment the progress.
		state.progress.increment("artifacts", 1);

		Ok(())
	}

	fn checkout_symlink(
		&self,
		session: &Session,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::Symlink,
	) -> tg::Result<()> {
		let Item { graph, .. } = item;

		// Render the target.
		let target = if let Some(edge) = node.artifact.clone() {
			let mut target = PathBuf::new();

			// Get the dependency node.
			let dependency_item =
				Self::checkout_get_item(session, &state.graphs, edge, graph.as_ref())
					.map_err(|error| tg::error!(!error, "failed to get the item"))?;

			if dependency_item.id == state.artifact {
				// If the symlink's artifact is the root artifact, then use the root path.
				target.push(&state.path);
			} else {
				// If the symlink's artifact is another artifact, then check it out and use the artifact's path.
				let dependency_id = dependency_item.id.clone();
				self.checkout_dependency(session, state, &dependency_item)?;

				// Update the target.
				let store_path = state
					.store_path
					.as_ref()
					.ok_or_else(|| tg::error!("expected there to be a store path"))?;
				target.push(store_path.join(dependency_id.to_string()));
			}

			// Add the path if it is set.
			if let Some(path) = &node.path {
				target.push(path);
			}

			// Diff the path.
			let src = path
				.parent()
				.ok_or_else(|| tg::error!("expected the path to have a parent"))?;
			let dst = &target;
			tangram_util::path::diff(src, dst)
				.map_err(|error| tg::error!(!error, "failed to diff the paths"))?
				.ok_or_else(|| tg::error!("expected the paths to differ"))?
		} else if let Some(path) = node.path.clone() {
			path
		} else {
			return Err(tg::error!("invalid symlink"));
		};

		// Create the symlink.
		std::os::unix::fs::symlink(target, path)
			.map_err(|error| tg::error!(!error, "failed to create the symlink"))?;

		// Retain the symlink authorization token on macOS, where symlink xattrs are supported.
		#[cfg(target_os = "macos")]
		if let Some(token) = session
			.server
			.components
			.authorization
			.create_permanent_object_token(session, &item.id)?
		{
			tg::file::xattrs::write_token(path, &token)?;
		}

		// Increment the progress.
		state.progress.increment("artifacts", 1);

		Ok(())
	}

	fn checkout_get_item(
		session: &Session,
		graphs: &tangram_server_core::graph::Graphs,
		edge: tg::graph::data::Edge<tg::artifact::Id>,
		graph: Option<&tg::graph::Id>,
	) -> tg::Result<Item> {
		match edge {
			tg::graph::data::Edge::Index(index) => {
				let graph = graph.ok_or_else(|| tg::error!("missing graph"))?;
				let node = tangram_server_core::graph::get_node(
					&session.server.cache,
					graphs,
					graph,
					index,
				)?;
				let pointer = tg::graph::data::Pointer {
					graph: graph.clone(),
					index,
					kind: node.kind(),
				};
				Self::checkout_get_item_with_pointer(pointer, node)
			},
			tg::graph::data::Edge::Pointer(pointer) => {
				let node = tangram_server_core::graph::get_node(
					&session.server.cache,
					graphs,
					&pointer.graph,
					pointer.index,
				)?;
				Self::checkout_get_item_with_pointer(pointer, node)
			},

			tg::graph::data::Edge::Object(id) => {
				// Load the object.
				let (_size, data) = session
					.server
					.cache
					.try_get_object_data_sync(&id.clone().into())
					.map_err(|error| tg::error!(!error, "failed to get the object data"))?
					.ok_or_else(|| tg::error!("failed to load the object"))?;
				let data = data
					.try_into()
					.map_err(|_| tg::error!("expected artifact data"))?;

				match data {
					tg::artifact::data::Artifact::Directory(tg::directory::Data::Pointer(
						pointer,
					))
					| tg::artifact::data::Artifact::File(tg::file::Data::Pointer(pointer))
					| tg::artifact::data::Artifact::Symlink(tg::symlink::Data::Pointer(pointer)) => {
						let graph_id = pointer.graph;
						let node = tangram_server_core::graph::get_node(
							&session.server.cache,
							graphs,
							&graph_id,
							pointer.index,
						)?;

						Ok(Item {
							graph: Some(graph_id),
							id: id.clone(),
							node,
						})
					},
					tg::artifact::data::Artifact::Directory(tg::directory::Data::Node(node)) => {
						Ok(Item {
							graph: None,
							id: id.clone(),
							node: tg::graph::data::Node::Directory(node),
						})
					},
					tg::artifact::data::Artifact::File(tg::file::Data::Node(node)) => Ok(Item {
						graph: None,
						id: id.clone(),
						node: tg::graph::data::Node::File(node),
					}),
					tg::artifact::data::Artifact::Symlink(tg::symlink::Data::Node(node)) => {
						Ok(Item {
							graph: None,
							id: id.clone(),
							node: tg::graph::data::Node::Symlink(node),
						})
					},
				}
			},
		}
	}

	fn checkout_get_item_with_pointer(
		pointer: tg::graph::data::Pointer,
		node: tg::graph::data::Node,
	) -> tg::Result<Item> {
		let kind = node.kind();
		let graph = Some(pointer.graph.clone());
		let data: tg::artifact::Data = match kind {
			tg::artifact::Kind::Directory => tg::directory::Data::Pointer(pointer).into(),
			tg::artifact::Kind::File => tg::file::Data::Pointer(pointer).into(),
			tg::artifact::Kind::Symlink => tg::symlink::Data::Pointer(pointer).into(),
		};
		let bytes = data.serialize()?;
		let id = tg::artifact::Id::new(kind, &bytes);
		let item = Item { graph, id, node };
		Ok(item)
	}
}
