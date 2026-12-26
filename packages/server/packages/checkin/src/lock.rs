use {
	crate::{Component, Graph, Variant},
	std::{
		collections::{BTreeMap, HashSet, VecDeque},
		path::Path,
		sync::Arc,
	},
	tangram_client::prelude::*,
	tangram_server_core::fs::Filesystem,
};

impl Component {
	#[allow(clippy::too_many_arguments)]
	#[tracing::instrument(level = "trace", skip_all)]
	pub(super) async fn checkin_write_lock(
		&self,
		filesystem: &Filesystem,
		arg: &tg::checkin::Arg,
		graph: &Graph,
		next: usize,
		lock: Option<Arc<tg::graph::data::Leaf>>,
		root: &Path,
		begin_lock_write: impl Future<Output = tg::Result<Option<crate::watch::LockWrite>>> + Send,
	) -> tg::Result<(
		Option<Arc<tg::graph::data::Leaf>>,
		Option<crate::watch::LockWrite>,
	)> {
		// Get the root node.
		let root_index = graph.paths.get(root).unwrap();
		let root_node = graph.nodes.get(root_index).unwrap();

		// Do not write a lock if the lock arg is not set.
		if arg.options.lock.is_none() {
			return Ok((lock, None));
		}

		// Do not write a lock if this is a destructive checkin.
		if arg.options.destructive {
			return Ok((lock, None));
		}

		// Get the path of the lockfile of a file, which only a file whose name is a module's has.
		let lockfile_path = if root_node.variant.is_file() {
			tg::module::lockfile_path_for_module(root)
		} else {
			None
		};

		// If the root is not solvable, then remove an existing lock and return.
		if !root_node.solvable {
			if arg.options.locked && lock.is_some() {
				return Err(tg::error!("the lock is out of date"));
			}
			let lock_write = begin_lock_write.await?;
			match root_node.variant {
				Variant::Directory(_) => {
					let lockfile_path = root.join(tg::module::LOCKFILE_FILE_NAME);
					Self::checkin_remove_lock_path(filesystem, &lockfile_path).await;
				},
				Variant::File(_) => {
					if let Some(lockfile_path) = &lockfile_path {
						Self::checkin_remove_lock_path(filesystem, lockfile_path).await;
					}
					Self::checkin_remove_lockattr(filesystem, root).await;
				},
				Variant::Object => unreachable!(),
				Variant::Symlink(_) => (),
			}
			return Ok((None, lock_write));
		}

		// Do not write a lock if the lock was not changed during solving and is stored as requested.
		let lock_kind = arg.options.lock.unwrap();
		if let Some(lock) = &lock
			&& !Self::checkin_lock_changed(graph, next, lock)
			&& Self::checkin_lock_is_stored_as(
				filesystem,
				root,
				&root_node.variant,
				lock_kind,
				lockfile_path.as_deref(),
			)
			.await
		{
			return Ok((Some(lock.clone()), None));
		}

		// Create the lock.
		let new_lock = Self::checkin_create_lock(graph, root, arg.options.source_dependencies);

		// If this is a locked checkin, then verify the lock is unchanged.
		if arg.options.locked
			&& lock
				.as_ref()
				.is_some_and(|existing| new_lock.nodes != existing.nodes)
		{
			return Err(tg::error!("the lock is out of date"));
		}

		// Do not write a lock that has the same contents as the existing lock and is stored as requested.
		if let Some(lock) = &lock
			&& !new_lock.nodes.is_empty()
			&& new_lock.nodes == lock.nodes
			&& Self::checkin_lock_is_stored_as(
				filesystem,
				root,
				&root_node.variant,
				lock_kind,
				lockfile_path.as_deref(),
			)
			.await
		{
			return Ok((Some(lock.clone()), None));
		}

		let lock = Arc::new(new_lock);
		let expected = (!lock.nodes.is_empty()).then(|| lock.clone());
		let lock_write = begin_lock_write.await?;

		// If the root is a directory, then write a lockfile. Otherwise, write a file lock.
		match root_node.variant {
			Variant::Directory(_) => {
				// Determine the lockfile path.
				let lockfile_path = root.join(tg::module::LOCKFILE_FILE_NAME);

				// Remove an existing lockfile.
				Self::checkin_remove_lock_path(filesystem, &lockfile_path).await;

				// Do not write an empty lock.
				if lock.nodes.is_empty() {
					return Ok((expected, lock_write));
				}

				// Serialize the lock.
				let contents = tangram_util::json::to_string_pretty(&lock)
					.map(String::into_bytes)
					.map_err(|error| tg::error!(!error, "failed to serialize the lock"))?;

				// Write the lockfile.
				Self::checkin_write_lockfile(filesystem, &lockfile_path, contents).await?;
			},

			Variant::File(_) => {
				let lock_kind = if matches!(lock_kind, tg::checkin::Lock::Auto) {
					if Self::checkin_lockfile_exists(filesystem, lockfile_path.as_deref()).await {
						tg::checkin::Lock::File
					} else {
						tg::checkin::Lock::Attr
					}
				} else {
					lock_kind
				};
				match lock_kind {
					tg::checkin::Lock::Attr => {
						// Remove an existing lockfile.
						if let Some(lockfile_path) = &lockfile_path {
							Self::checkin_remove_lock_path(filesystem, lockfile_path).await;
						}

						// Remove an existing lockattr.
						Self::checkin_remove_lockattr(filesystem, root).await;

						// Do not write an empty lock.
						if lock.nodes.is_empty() {
							return Ok((expected, lock_write));
						}

						// Serialize the lock.
						let contents = tangram_util::json::to_vec(&lock)
							.map_err(|error| tg::error!(!error, "failed to serialize the lock"))?;

						// Write the lockattr.
						tokio::task::spawn_blocking({
							let filesystem = filesystem.clone();
							let root = root.to_owned();
							move || {
								let object = filesystem.xattrs(&root)?;
								tg::file::xattrs::write_lock_with_object(&object, &contents)
							}
						})
						.await
						.map_err(|error| tg::error!(!error, "the lockattr write task panicked"))?
						.map_err(|error| tg::error!(!error, "failed to write the lockattr"))?;
					},

					tg::checkin::Lock::File => {
						// Do not write a lockfile for a file whose name is not a module's.
						if lockfile_path.is_none() && !lock.nodes.is_empty() {
							return Err(tg::error!(
								path = %root.display(),
								"cannot write a lockfile for a file whose name is not a module's"
							));
						}

						// Remove an existing lockattr.
						Self::checkin_remove_lockattr(filesystem, root).await;

						// A file whose name is not a module's has no lockfile to remove or write.
						let Some(lockfile_path) = lockfile_path else {
							return Ok((expected, lock_write));
						};

						// Remove an existing lockfile.
						Self::checkin_remove_lock_path(filesystem, &lockfile_path).await;

						// Do not write an empty lock.
						if lock.nodes.is_empty() {
							return Ok((expected, lock_write));
						}

						// Serialize the lock.
						let contents = tangram_util::json::to_string_pretty(&lock)
							.map(String::into_bytes)
							.map_err(|error| tg::error!(!error, "failed to serialize the lock"))?;

						// Write the lockfile.
						Self::checkin_write_lockfile(filesystem, &lockfile_path, contents).await?;
					},

					tg::checkin::Lock::Auto => unreachable!(),
				}
			},
			Variant::Object => unreachable!(),

			Variant::Symlink(_) => {},
		}

		Ok((expected, lock_write))
	}

	fn checkin_lock_changed(graph: &Graph, next: usize, lock: &tg::graph::data::Leaf) -> bool {
		graph.nodes.range(next..).any(|(_, node)| {
			if let Some(lock_index) = node.lock_index {
				let lock_node = lock.nodes.get(lock_index).unwrap();
				match (lock_node, &node.variant) {
					// If a directory removed an entry that was present in the lock, then the lock changed.
					(tg::graph::data::Node::Directory(lock), Variant::Directory(node)) => {
						let lock_leaf = lock
							.try_unwrap_leaf_ref()
							.expect("lock directories must be leaves");
						for name in lock_leaf.entries.keys() {
							if !node.entries.contains_key(name) {
								return true;
							}
						}
					},
					(tg::graph::data::Node::File(lock), Variant::File(node)) => {
						let dependencies = node
							.dependencies
							.iter()
							.map(|(reference, dependency)| {
								let reference = reference_without_location(reference.clone());
								let dependency = dependency
									.clone()
									.map(tg::graph::data::Dependency::without_location);
								(reference, dependency)
							})
							.collect::<BTreeMap<_, _>>();
						if dependencies.iter().any(|(reference, option)| {
							if !reference.is_solvable() {
								return false;
							}
							if let Some(lock) = lock.dependencies.get(reference) {
								// If a file had a dependency change, then the lock changed.
								if lock.as_ref().map(|lock| &lock.options)
									!= option.as_ref().map(|referent| &referent.options)
								{
									return true;
								}
							} else {
								// If a file added a solvable dependency, then the lock changed.
								return true;
							}
							false
						}) {
							return true;
						}

						// If a file removed a dependency that was present in the lock, then the lock changed.
						for reference in lock.dependencies.keys() {
							if !dependencies.contains_key(reference) {
								return true;
							}
						}
					},
					(tg::graph::data::Node::Symlink(_), Variant::Symlink(_)) => (),
					_ => {
						return true;
					},
				}
			} else if let Variant::File(file) = &node.variant {
				// If a file with solvable dependencies was added, then the lock changed.
				if file
					.dependencies
					.iter()
					.any(|(reference, _)| reference.is_solvable())
				{
					return true;
				}
			}
			false
		})
	}

	async fn checkin_remove_lock_path(filesystem: &Filesystem, path: &Path) {
		tokio::task::spawn_blocking({
			let filesystem = filesystem.clone();
			let path = path.to_owned();
			move || filesystem.remove(&path)
		})
		.await
		.ok();
	}

	async fn checkin_write_lockfile(
		filesystem: &Filesystem,
		path: &Path,
		contents: Vec<u8>,
	) -> tg::Result<()> {
		tokio::task::spawn_blocking({
			let filesystem = filesystem.clone();
			let path = path.to_owned();
			move || filesystem.write(&path, &contents)
		})
		.await
		.map_err(|error| tg::error!(!error, "the lockfile write task panicked"))?
		.map_err(|error| tg::error!(!error, "failed to write the lock"))?;
		Ok(())
	}

	async fn checkin_lockfile_exists(
		filesystem: &Filesystem,
		lockfile_path: Option<&Path>,
	) -> bool {
		let Some(lockfile_path) = lockfile_path else {
			return false;
		};
		tokio::task::spawn_blocking({
			let filesystem = filesystem.clone();
			let lockfile_path = lockfile_path.to_owned();
			move || {
				filesystem
					.metadata(&lockfile_path)
					.is_ok_and(|metadata| metadata.is_file())
			}
		})
		.await
		.unwrap_or(false)
	}

	async fn checkin_remove_lockattr(filesystem: &Filesystem, root: &Path) {
		let filesystem = filesystem.clone();
		let root = root.to_owned();
		tokio::task::spawn_blocking(move || {
			let object = filesystem.xattrs(&root).ok()?;
			tg::file::xattrs::remove_lock_with_object(&object).ok()
		})
		.await
		.ok();
	}

	async fn checkin_lock_is_stored_as(
		filesystem: &Filesystem,
		root: &Path,
		variant: &Variant,
		lock_kind: tg::checkin::Lock,
		lockfile_path: Option<&Path>,
	) -> bool {
		// A directory stores its lock only in its lockfile.
		if !variant.is_file() {
			return true;
		}

		// Determine where the file's lock is stored.
		let lockfile_exists = Self::checkin_lockfile_exists(filesystem, lockfile_path).await;
		let lockattr_exists = tokio::task::spawn_blocking({
			let filesystem = filesystem.clone();
			let root = root.to_owned();
			move || {
				let Ok(object) = filesystem.xattrs(&root) else {
					return false;
				};
				tg::file::xattrs::read_lock_with_object(&object)
					.ok()
					.flatten()
					.is_some()
			}
		})
		.await
		.unwrap_or(false);

		// Compare it with the requested storage. An automatic lock keeps whichever of the two exists, so it is stored as requested when exactly one exists.
		match lock_kind {
			tg::checkin::Lock::Attr => lockattr_exists && !lockfile_exists,
			tg::checkin::Lock::Auto => lockfile_exists != lockattr_exists,
			tg::checkin::Lock::File => lockfile_exists && !lockattr_exists,
		}
	}

	fn checkin_create_lock(
		graph: &Graph,
		root: &Path,
		source_dependencies: bool,
	) -> tg::graph::data::Leaf {
		// Get the root node index.
		let root_index = *graph.paths.get(root).unwrap();

		let mut nodes = Vec::with_capacity(graph.nodes.len());
		let mut visited = HashSet::new();
		let mut queue = VecDeque::new();
		let mut mapping = BTreeMap::new();

		queue.push_back(root_index);

		while let Some(index) = queue.pop_front() {
			// Skip if already visited.
			if !visited.insert(index) {
				continue;
			}

			// Record the mapping from graph index to lock index.
			mapping.insert(index, nodes.len());

			// Get the node.
			let node = &graph.nodes.get(&index).unwrap();

			// Create the lock node.
			let (lock_node, children) = match &node.variant {
				Variant::Directory(directory) => {
					let mut entries = BTreeMap::new();
					let mut children = Vec::new();
					for (name, edge) in &directory.entries {
						entries.insert(name.clone(), edge.clone());
						if let Ok(target_index) = edge.try_unwrap_index_ref()
							&& !visited.contains(target_index)
						{
							children.push(*target_index);
						}
					}
					let leaf = tg::graph::data::DirectoryLeaf { entries };
					let data = tg::graph::data::Directory::Leaf(leaf);
					(tg::graph::data::Node::Directory(data), children)
				},

				Variant::File(file) => {
					let mut dependencies = BTreeMap::new();
					let mut children = Vec::new();
					for (reference, option) in &file.dependencies {
						if let Some(dependency) = option
							&& let Some(edge) = &dependency.0.node
							&& let Ok(target_index) = edge.try_unwrap_index_ref()
							&& !visited.contains(target_index)
						{
							children.push(*target_index);
						}
						let reference = reference_without_location(reference.clone());
						let dependency = option
							.clone()
							.map(tg::graph::data::Dependency::without_location);
						dependencies.insert(reference, dependency);
					}
					let data = tg::graph::data::File {
						contents: None,
						dependencies,
						executable: file.executable,
						module: file.module,
					};
					(tg::graph::data::Node::File(data), children)
				},

				Variant::Object => unreachable!(),

				Variant::Symlink(symlink) => {
					let mut children = Vec::new();
					if let Some(edge) = &symlink.artifact
						&& let Ok(target_index) = edge.try_unwrap_index_ref()
						&& !visited.contains(target_index)
					{
						children.push(*target_index);
					}
					let data = tg::graph::data::Symlink {
						artifact: symlink.artifact.clone(),
						path: None,
					};
					(tg::graph::data::Node::Symlink(data), children)
				},
			};

			// Add the node to the lock.
			nodes.push(lock_node);

			// Add the children to the queue.
			for child in children {
				queue.push_back(child);
			}
		}

		// Remap from graph indices to lock indices.
		for node in &mut nodes {
			match node {
				tg::graph::data::Node::Directory(directory) => {
					if let tg::graph::data::Directory::Leaf(leaf) = directory {
						for edge in leaf.entries.values_mut() {
							if let tg::graph::data::Edge::Index(target_index) = edge
								&& let Some(lock_index) = mapping.get(&*target_index)
							{
								*target_index = *lock_index;
							}
						}
					}
				},
				tg::graph::data::Node::File(file) => {
					for dependency in file.dependencies.values_mut().flatten() {
						if let Some(tg::graph::data::Edge::Index(target_index)) =
							&mut dependency.node
							&& let Some(lock_index) = mapping.get(&*target_index)
						{
							*target_index = *lock_index;
						}
					}
				},
				tg::graph::data::Node::Symlink(symlink) => {
					if let Some(tg::graph::data::Edge::Index(target_index)) = &mut symlink.artifact
						&& let Some(lock_index) = mapping.get(&*target_index)
					{
						*target_index = *lock_index;
					}
				},
			}
		}

		// Create the lock.
		let lock = tg::graph::data::Leaf { nodes };

		// Strip the lock.
		tangram_server_checkin_common::strip_lock(lock, source_dependencies)
	}
}

fn reference_without_location(mut reference: tg::Reference) -> tg::Reference {
	let mut options = reference.options().clone();
	options.location.take();

	reference.set_options(options);

	reference
}
