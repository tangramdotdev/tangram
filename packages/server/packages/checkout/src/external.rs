use {
	crate::Component,
	futures::{FutureExt as _, Stream, TryStreamExt as _},
	num::ToPrimitive as _,
	std::{
		collections::HashSet,
		fs::Permissions,
		os::unix::fs::PermissionsExt as _,
		panic::AssertUnwindSafe,
		path::{Path, PathBuf},
		pin::pin,
	},
	tangram_client::prelude::*,
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_server_core::{Session, fs::Filesystem},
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

struct FileXattrs {
	capabilities: tg::file::xattrs::Options,
	lock: Option<Vec<u8>>,
	module: Option<String>,
	references: Vec<tg::Reference>,
	token: Option<tg::authorization::Token>,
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
		// Get the caller's view of the filesystem.
		let filesystem = session.filesystem()?;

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
					&filesystem,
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
		filesystem: &Filesystem,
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

		// Checkout.
		let path = Task::spawn_blocking({
			let component = self.clone();
			let filesystem = filesystem.clone();
			let session = session.clone();
			let progress = progress.clone();
			move |_| {
				// Canonicalize the path's parent.
				let path = filesystem.canonicalize_parent(&path).map_err(|error| {
					tg::error!(!error, "failed to canonicalize the path's parent")
				})?;

				// Determine the store path.
				let store_path: Option<PathBuf> = if artifact.is_directory() {
					Some(path.join(".tangram/store"))
				} else {
					None
				};

				// Check if an artifact exists at the path.
				let exists = filesystem.try_exists(&path).unwrap_or(false);

				// If an artifact exists, and this is not a forced checkout, then return an error.
				if exists && !arg.force {
					return Err(tg::error!(
						"there is an existing file system object at the path"
					));
				}

				// If an artifact exists, and this is a forced checkout, then remove it.
				if exists && arg.force {
					filesystem.remove(&path).ok();
				}

				// Check out the artifact.
				let checkout = || {
					// Probe the destination filesystem's xattr value size.
					let directory = path
						.parent()
						.ok_or_else(|| tg::error!("expected the checkout path to have a parent"))?;
					let xattr_capabilities =
						crate::xattrs::probe_with_filesystem(&filesystem, directory)?;

					// Create the state.
					let mut state = State {
						arg,
						artifact,
						graphs: tangram_server_core::graph::Graphs::default(),
						lock: None,
						path: path.clone(),
						progress,
						store_path,
						store_path_created: false,
						visited: HashSet::default(),
						visited_graphs: HashSet::default(),
						visiting: HashSet::default(),
						xattr_capabilities,
					};

					// Prepare the lock so all file xattrs share the space budget.
					state.lock = component.checkout_prepare_lock(&session, &filesystem, &state)?;

					// Get the item.
					let edge = tg::graph::data::Edge::Object(state.artifact.clone());
					let item = Self::checkout_get_item(&session, &state.graphs, edge, None)
						.map_err(|error| tg::error!(!error, "failed to get the item"))?;

					// Check out the artifact.
					let path = state.path.clone();
					component
						.checkout_artifact(&session, &filesystem, &mut state, &path, &item)
						.map_err(|error| tg::error!(!error, "failed to check out the artifact"))?;

					// Write the lock if necessary.
					Self::checkout_write_lock(&filesystem, &state)
						.map_err(|error| tg::error!(!error, "failed to write the lock"))?;

					Ok::<_, tg::Error>(())
				};

				// Remove the output if checkout failed.
				if let Err(error) = checkout() {
					filesystem.remove(&path).ok();
					return Err(error);
				}

				Ok::<_, tg::Error>(path)
			}
		})
		.wait()
		.await
		.map_err(|error| tg::error!(!error, "the checkout task panicked"))??;

		let output = tg::checkout::Output { paths: vec![path] };

		Ok(output)
	}

	fn checkout_dependency(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		state: &mut State,
		item: &Item,
	) -> tg::Result<()> {
		if !state.arg.dependencies {
			return Ok(());
		}

		// If the item is in a graph, then check out the graph.
		if let Some(graph_id) = &item.graph {
			self.checkout_graph(session, filesystem, state, graph_id)?;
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
			filesystem
				.create_dir_all(store_path)
				.map_err(|error| tg::error!(!error, "failed to create the store directory"))?;
			state.store_path_created = true;
		}
		let path = store_path.join(item.id.to_string());

		// Save and clear the visiting set for the dependency checkout. Dependencies are checked out to a separate location and should have their own cycle detection.
		let visiting = std::mem::take(&mut state.visiting);
		let result = self.checkout_artifact(session, filesystem, state, &path, item);
		state.visiting = visiting;

		result
	}

	fn checkout_graph(
		&self,
		session: &Session,
		filesystem: &Filesystem,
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
			filesystem
				.create_dir_all(&store_path)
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
			let result = self.checkout_artifact(session, filesystem, state, &path, &item);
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
		filesystem: &Filesystem,
		state: &mut State,
		path: &Path,
		item: &Item,
	) -> tg::Result<()> {
		// Checkout the artifact.
		match &item.node {
			tg::graph::data::Node::Directory(node) => {
				self.checkout_directory(session, filesystem, state, path, item, node, false)?;
			},
			tg::graph::data::Node::File(node) => {
				self.checkout_file(session, filesystem, state, path, item, node)?;
			},
			tg::graph::data::Node::Symlink(node) => {
				self.checkout_symlink(session, filesystem, state, path, item, node)?;
			},
		}

		Ok(())
	}

	#[expect(clippy::too_many_arguments)]
	fn checkout_directory(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::Directory,
		created: bool,
	) -> tg::Result<()> {
		let Item { graph, id, .. } = item;

		// Add to visiting set to detect cycles.
		state.visiting.insert(id.clone());

		// Create the directory if its parent batch did not already create it.
		if !created {
			filesystem.create_dir_all(path)?;
		}

		// Collect all entries and get their items directly as the server.
		let entries = tangram_server_core::directory::collect_directory_entries(
			&session.server.cache,
			&state.graphs,
			node,
			graph.as_ref(),
		)?
		.into_iter()
		.map(|(name, edge)| {
			let item = Self::checkout_get_item(session, &state.graphs, edge, graph.as_ref())
				.map_err(|error| tg::error!(!error, "failed to get the item"))?;
			Ok((name, item))
		})
		.collect::<tg::Result<Vec<_>>>()?;

		// Enqueue direct children in chunks so that open descriptors and io_uring batches stay bounded.
		let mut subdirs = Vec::new();
		#[cfg(not(target_os = "macos"))]
		let mut executables = Vec::new();
		for chunk in entries.chunks(64) {
			let mut batch = filesystem.batch();
			#[cfg(not(target_os = "macos"))]
			let mut pending_files = Vec::new();
			for (name, child) in chunk {
				let child_path = path.join(name);

				// Check for a cycle.
				if state.visiting.contains(&child.id) {
					return Err(tg::error!("detected a directory cycle"));
				}

				match &child.node {
					tg::graph::data::Node::Directory(dir) => {
						batch.mkdir(&child_path)?;
						subdirs.push((child_path, child.clone(), dir.clone()));
					},
					tg::graph::data::Node::Symlink(sym) => {
						let target = self.checkout_symlink_target(
							session,
							filesystem,
							state,
							&child_path,
							child,
							sym,
						)?;
						batch.symlink(&target, &child_path)?;
						#[cfg(target_os = "macos")]
						if let Some(token) = session
							.server
							.components
							.authorization
							.create_permanent_object_token(session, &child.id)?
						{
							tg::file::xattrs::write_token_with_object(
								&filesystem.xattrs(&child_path)?,
								&token,
							)?;
						}
						state.progress.increment("artifacts", 1);
					},
					tg::graph::data::Node::File(file) => {
						let references = self
							.checkout_file_dependencies(session, filesystem, state, child, file)?;
						#[cfg(target_os = "macos")]
						{
							Self::checkout_file_direct(
								session,
								filesystem,
								state,
								&child_path,
								child,
								file,
								references,
							)?;
						}
						#[cfg(not(target_os = "macos"))]
						{
							let contents = file
								.contents
								.clone()
								.ok_or_else(|| tg::error!("missing contents"))?;
							let permissions =
								Permissions::from_mode(if file.executable { 0o755 } else { 0o644 });
							let xattrs = FileXattrs::new(
								session,
								state,
								&child_path,
								&child.id,
								file,
								references,
							)?;
							if file.executable {
								executables.push(child_path.clone());
							}
							batch.create(&child_path)?;
							pending_files.push((
								child_path,
								child.id.clone(),
								contents,
								permissions,
								xattrs,
							));
						}
					},
				}
			}

			let files = batch.flush()?;
			#[cfg(target_os = "macos")]
			let _ = files;

			// Populate each created file and batch its xattrs.
			#[cfg(not(target_os = "macos"))]
			if !pending_files.is_empty() {
				let mut populated = Vec::with_capacity(pending_files.len());
				let mut total_xattrs = 0;
				for ((file_path, id, contents, permissions, xattrs), file) in
					pending_files.into_iter().zip(files)
				{
					Self::populate_file(
						session,
						&state.progress,
						&file_path,
						&id,
						&contents,
						permissions,
						&file,
					)?;
					let encoded = xattrs.encode()?;
					total_xattrs += encoded.len();
					populated.push((file, xattrs, encoded));
				}

				if total_xattrs > 0 {
					let mut xattr_ops = Vec::with_capacity(total_xattrs);
					for (file, _, encoded) in &populated {
						for (name, value) in encoded {
							xattr_ops.push((file, name.as_str(), value.as_slice()));
						}
					}
					let xattr_results = filesystem.set_xattrs(&xattr_ops)?;
					let mut offset = 0;
					for (file, xattrs, encoded) in &populated {
						let range = offset..offset + encoded.len();
						offset += encoded.len();
						let mut capacity_hit = false;
						for (index, result) in xattr_results[range].iter().enumerate() {
							if let Err(error) = result {
								if tg::file::xattrs::is_capacity_error(error) {
									capacity_hit = true;
									break;
								}
								let name = &encoded[index].0;
								return Err(
									tg::error!(source = error.to_string(), %name, "failed to write a file xattr"),
								);
							}
						}
						if capacity_hit {
							xattrs.write(filesystem, file)?;
						}
					}
				}

				state
					.progress
					.increment("artifacts", populated.len().to_u64().unwrap());
			}
		}

		// Wait until no child process has executable files open for writing.
		#[cfg(not(target_os = "macos"))]
		for path in executables {
			session.server.wait_for_file_writers_sync(&path);
		}

		// Recurse into subdirectories now that they exist.
		for (child_path, child, dir) in subdirs {
			self.checkout_directory(session, filesystem, state, &child_path, &child, &dir, true)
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
			tg::file::xattrs::write_token_with_object(&filesystem.xattrs(path)?, &token)?;
		}

		// Increment the progress.
		state.progress.increment("artifacts", 1);

		Ok(())
	}

	fn checkout_file(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::File,
	) -> tg::Result<()> {
		let references = self.checkout_file_dependencies(session, filesystem, state, item, node)?;
		Self::checkout_file_direct(session, filesystem, state, path, item, node, references)
	}

	fn checkout_file_dependencies(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		state: &mut State,
		item: &Item,
		node: &tg::graph::data::File,
	) -> tg::Result<Vec<tg::Reference>> {
		let Item { graph, .. } = item;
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
				self.checkout_dependency(session, filesystem, state, &item)
					.map_err(|error| tg::error!(!error, "failed to check out the dependency"))?;
			}
		}
		Ok(references)
	}

	fn checkout_file_direct(
		session: &Session,
		filesystem: &Filesystem,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::File,
		references: Vec<tg::Reference>,
	) -> tg::Result<()> {
		let Item { id, .. } = item;
		let contents = node
			.contents
			.as_ref()
			.ok_or_else(|| tg::error!("missing contents"))?;
		let permissions = Permissions::from_mode(if node.executable { 0o755 } else { 0o644 });

		// Attempt to clone the file from the server's checkout.
		let src = session.server.checkout_path().join(id.to_string());
		let source = std::fs::File::open(&src).ok();
		let file = source
			.as_ref()
			.and_then(|source| filesystem.clone_file(source, path).ok());
		let file = if let Some(file) = file {
			let len = file
				.metadata()
				.map_err(|error| tg::error!(!error, "failed to get the metadata"))?
				.len();
			state.progress.increment("bytes", len);
			file.set_permissions(permissions)
				.map_err(|error| tg::error!(!error, "failed to set the permissions"))?;
			file
		} else {
			let file = filesystem.create(path)?;
			Self::populate_file_from_blob(
				session,
				&state.progress,
				path,
				id,
				contents,
				permissions,
				&file,
			)?;
			file
		};

		// Write all file xattrs with the required xattrs taking priority over tokens.
		let xattrs = FileXattrs::new(session, state, path, id, node, references)?;
		xattrs.write(filesystem, &file)?;
		drop(file);

		// Wait until no child process has the file open for writing, so that it can be executed when the checkout returns.
		if node.executable {
			session.server.wait_for_file_writers_sync(path);
		}

		// Increment the progress.
		state.progress.increment("artifacts", 1);

		Ok(())
	}

	#[cfg(not(target_os = "macos"))]
	fn populate_file(
		session: &Session,
		progress: &tg::progress::Handle<tg::checkout::Output>,
		path: &Path,
		id: &tg::artifact::Id,
		contents: &tg::blob::Id,
		permissions: Permissions,
		dst: &std::fs::File,
	) -> tg::Result<()> {
		let src = session.server.checkout_path().join(id.to_string());
		if let Ok(source) = std::fs::File::open(&src)
			&& tangram_server_core::fs::clone_into(&source, dst).is_ok()
		{
			let len = dst
				.metadata()
				.map_err(|error| tg::error!(!error, "failed to get the metadata"))?
				.len();
			progress.increment("bytes", len);
			dst.set_permissions(permissions)
				.map_err(|error| tg::error!(!error, "failed to set the permissions"))?;
			return Ok(());
		}
		Self::populate_file_from_blob(session, progress, path, id, contents, permissions, dst)
	}

	fn populate_file_from_blob(
		session: &Session,
		progress: &tg::progress::Handle<tg::checkout::Output>,
		path: &Path,
		id: &tg::artifact::Id,
		contents: &tg::blob::Id,
		permissions: Permissions,
		mut dst: &std::fs::File,
	) -> tg::Result<()> {
		futures::executor::block_on(tangram_server_core::checkpoint!(
			session.server,
			"checkout.file.write",
			id = %id,
		));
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
				progress.increment("bytes", len);
			}
		});
		std::io::copy(&mut reader, &mut dst)
			.map_err(|error| tg::error!(!error, ?path, "failed to write to the file"))?;
		dst.set_permissions(permissions)
			.map_err(|error| tg::error!(!error, "failed to set the permissions"))?;
		Ok(())
	}

	fn checkout_symlink(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::Symlink,
	) -> tg::Result<()> {
		let target = self.checkout_symlink_target(session, filesystem, state, path, item, node)?;

		// Create the symlink.
		filesystem.symlink(&target, path)?;

		// Retain the symlink authorization token on macOS, where symlink xattrs are supported.
		#[cfg(target_os = "macos")]
		if let Some(token) = session
			.server
			.components
			.authorization
			.create_permanent_object_token(session, &item.id)?
		{
			tg::file::xattrs::write_token_with_object(&filesystem.xattrs(path)?, &token)?;
		}

		// Increment the progress.
		state.progress.increment("artifacts", 1);

		Ok(())
	}

	fn checkout_symlink_target(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		state: &mut State,
		path: &Path,
		item: &Item,
		node: &tg::graph::data::Symlink,
	) -> tg::Result<PathBuf> {
		let Item { graph, .. } = item;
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
				self.checkout_dependency(session, filesystem, state, &dependency_item)?;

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
		Ok(target)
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

impl FileXattrs {
	fn new(
		session: &Session,
		state: &State,
		path: &Path,
		id: &tg::artifact::Id,
		node: &tg::graph::data::File,
		references: Vec<tg::Reference>,
	) -> tg::Result<Self> {
		let lock = if path == state.path {
			match &state.lock {
				Some(lock::Output::Attr { contents, .. }) => Some(contents.clone()),
				Some(lock::Output::File { .. }) | None => None,
			}
		} else {
			None
		};
		let module = node.module.as_ref().map(ToString::to_string);
		let token = session
			.server
			.components
			.authorization
			.create_permanent_object_token(session, id)?;
		let xattrs = Self {
			capabilities: state.xattr_capabilities,
			lock,
			module,
			references,
			token,
		};
		Ok(xattrs)
	}

	#[cfg(not(target_os = "macos"))]
	fn encode(&self) -> tg::Result<Vec<(String, Vec<u8>)>> {
		let required = self.required();
		let arg = self.arg(&required);
		tg::file::xattrs::encode_new(arg, self.capabilities)
	}

	fn write(&self, filesystem: &Filesystem, file: &std::fs::File) -> tg::Result<()> {
		let required = self.required();
		let arg = self.arg(&required);
		tg::file::xattrs::write_with_object(&filesystem.file_xattrs(file), arg, self.capabilities)
	}

	fn required(&self) -> [tg::file::xattrs::Required<'_>; 2] {
		[
			tg::file::xattrs::Required::Lock(self.lock.as_deref()),
			tg::file::xattrs::Required::Module(self.module.as_ref().map(String::as_bytes)),
		]
	}

	fn arg<'a>(
		&'a self,
		required: &'a [tg::file::xattrs::Required<'a>],
	) -> tg::file::xattrs::Arg<'a> {
		tg::file::xattrs::Arg {
			dependencies: (!self.references.is_empty()).then_some(self.references.as_slice()),
			required,
			token: self.token.as_ref(),
		}
	}
}
