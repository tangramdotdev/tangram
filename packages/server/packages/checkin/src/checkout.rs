use {
	crate::{
		Component, {Contents, Graph, GraphData, IndexCheckoutArgs, Variant},
	},
	futures::stream::{self, StreamExt as _, TryStreamExt as _},
	num::ToPrimitive,
	std::{
		collections::{BTreeMap, BTreeSet},
		io::Write as _,
		os::unix::fs::PermissionsExt as _,
		path::{Path, PathBuf},
		pin::pin,
	},
	tangram_client::prelude::*,
	tangram_server_core::{
		Session,
		checkout::Destination,
		config::{CheckinCopy, CheckinHash},
		fs::Filesystem,
		temp::Temp,
	},
	tangram_util::{iter::Ext as _, path},
};

pub(super) struct CheckinCheckoutArg<'a> {
	pub arg: &'a tg::checkin::Arg,
	pub filesystem: &'a Filesystem,
	pub graph: &'a Graph,
	pub graph_data: &'a mut GraphData,
	pub index_checkout_args: &'a mut IndexCheckoutArgs,
	pub next: usize,
	pub progress: &'a tg::progress::Handle<super::TaskOutput>,
	pub root: &'a Path,
	pub temps: &'a mut super::blob::Temps,
}

/// A file to check out, with the blob that the checkin hashed in place, or the temp that holds the copy that the checkin hashed.
struct CheckoutFile {
	blob: tg::blob::Id,
	id: tg::object::Id,
	metadata: std::fs::Metadata,
	path: PathBuf,
	references: Vec<tg::Reference>,
	temp: Option<Temp>,
}

/// A reader that writes every byte that it reads to an output.
pub(super) struct Tee {
	pub destination: std::fs::File,
	pub source: std::fs::File,
}

impl Component {
	#[tracing::instrument(level = "trace", skip_all)]
	pub(super) async fn checkin_checkout(
		&self,
		session: &Session,
		arg: CheckinCheckoutArg<'_>,
	) -> tg::Result<Option<[u8; 16]>> {
		let CheckinCheckoutArg {
			arg,
			filesystem,
			graph,
			graph_data,
			index_checkout_args,
			next,
			progress,
			root,
			temps,
		} = arg;
		let put = if arg.options.destructive {
			progress.spinner("checking", "checking");
			self.checkin_ensure_dependencies_are_checked_out(
				session,
				graph,
				root,
				index_checkout_args,
				graph_data,
				progress,
			)
			.await?;
			progress.finish("checking");
			progress.spinner("copying", "copying");
			let put = self
				.checkin_checkout_destructive(session, graph, root)
				.await?;
			progress.finish("copying");
			Some(put)
		} else {
			crate::checkpoint!(
				session.server,
				"checkin.checkout.copy",
				path = %root.display(),
			)
			.await;
			let hash = session.server.config.checkin.hash;
			let files = graph
				.nodes
				.range(next..)
				.filter_map(|(index, node)| {
					let metadata = node.path_metadata.as_ref()?.clone();
					let file = node.variant.try_unwrap_file_ref().ok()?;
					let id = node.id.as_ref()?.clone();
					let path = node.path.clone()?;
					let blob = match file.contents.as_ref()? {
						Contents::Id { id, .. } => id.clone(),
						Contents::Write(output) => output.id.clone(),
					};
					let references = file.dependencies.keys().cloned().collect::<Vec<_>>();
					let temp = match hash {
						CheckinHash::Copy => Some(temps.remove(index)?),
						CheckinHash::Source => None,
					};
					let file = CheckoutFile {
						blob,
						id,
						metadata,
						path,
						references,
						temp,
					};
					Some(file)
				})
				.collect::<Vec<_>>();

			// Start the progress indicator.
			progress.spinner("copying", "copying");
			let files_total = files.len().to_u64().unwrap();
			let bytes_total = files.iter().map(|file| file.metadata.len()).sum();
			progress.start(
				"files".to_owned(),
				"files".to_owned(),
				tg::progress::IndicatorFormat::Normal,
				Some(0),
				Some(files_total),
			);
			progress.start(
				"bytes".to_owned(),
				"bytes".to_owned(),
				tg::progress::IndicatorFormat::Bytes,
				Some(0),
				Some(bytes_total),
			);

			let copy = session.server.config.checkin.copy;
			let batches = files
				.into_iter()
				.batches(session.server.config.checkin.checkout.batch_size)
				.map(|batch| {
					let filesystem = filesystem.clone();
					let session = session.clone();
					async move {
						let progress = progress.clone();
						tokio::task::spawn_blocking(move || {
							Self::checkin_checkout_inner(
								&session,
								&filesystem,
								copy,
								batch,
								&progress,
							)
						})
						.await
						.map_err(|error| tg::error!(!error, "the checkin checkout task panicked"))?
					}
				})
				.collect::<Vec<_>>();
			let puts = stream::iter(batches)
				.buffer_unordered(session.server.config.checkin.checkout.concurrency)
				.try_fold(BTreeMap::new(), |mut puts, batch| async move {
					for (id, put) in batch {
						let entry = puts.entry(id).or_insert(put);
						*entry = put.max(*entry);
					}
					Ok(puts)
				})
				.await
				.map_err(|error| tg::error!(!error, "the checkin checkout task failed"))?;

			// Set the put tokens of the checkout index args.
			for arg in index_checkout_args.iter_mut() {
				if let Some(put) = puts.get(&arg.id) {
					arg.put = *put;
				}
			}

			progress.finish("copying");
			progress.finish("files");
			progress.finish("bytes");
			None
		};

		Ok(put)
	}

	async fn checkin_checkout_destructive(
		&self,
		session: &Session,
		graph: &Graph,
		root: &Path,
	) -> tg::Result<[u8; 16]> {
		let index = graph.paths.get(root).unwrap();
		let node = graph.nodes.get(index).unwrap();
		let id = node.id.as_ref().unwrap();
		let src = node.path.as_ref().unwrap();
		let dst = session.server.checkout_path().join(id.to_string());

		// Write the directory and file tokens before publishing the checkout.
		tokio::task::spawn_blocking({
			let session = session.clone();
			let graph = graph.clone();
			let root = root.to_owned();
			move || Self::checkin_checkout_destructive_xattrs(&session, &graph, &root, &root)
		})
		.await
		.map_err(|error| tg::error!(!error, "the destructive checkin xattr task panicked"))??;
		if id.is_directory() {
			let permissions = std::fs::Permissions::from_mode(0o755);
			tokio::fs::set_permissions(src, permissions).await.map_err(
				|error| tg::error!(!error, path = %src.display(), "failed to set permissions"),
			)?;
		}
		crate::checkpoint!(
			session.server,
			"checkin.checkout.destructive.rename",
			id = %id,
		)
		.await;

		// Record a put token and rename the root while holding the mutex for the checkout, so that the cleaner cannot remove the checkout in between.
		let checkout = tg::Id::from(id.clone());
		let puts = session.server.components.checkout.puts();
		let touched_at = session.server.clock.unix_timestamp();
		let guard = puts.lock(&checkout).await;
		let mut put = guard.put(touched_at);
		let result = tangram_util::fs::rename_noreplace(src, &dst).await;
		drop(guard);
		let done = match result {
			Ok(()) => {
				crate::checkpoint!(
					session.server,
					"checkin.checkout.destructive.renamed",
					id = %id,
				)
				.await;
				false
			},
			Err(error) if error.raw_os_error() == Some(libc::EXDEV) => {
				let (done, put_) = self
					.checkin_checkout_destructive_copy(session, graph, &checkout, src, &dst)
					.await?;
				put = put_;
				done
			},
			Err(error)
				if matches!(
					error.kind(),
					std::io::ErrorKind::AlreadyExists
						| std::io::ErrorKind::IsADirectory
						| std::io::ErrorKind::PermissionDenied
				) =>
			{
				true
			},
			Err(error) => {
				return Err(tg::error!(!error, "failed to rename the root"));
			},
		};
		if !done && id.is_directory() {
			let permissions = std::fs::Permissions::from_mode(0o555);
			tokio::fs::set_permissions(&dst, permissions)
				.await
				.map_err(
					|error| tg::error!(!error, path = %dst.display(), "failed to set permissions"),
				)?;
		}
		if !done {
			tokio::task::spawn_blocking({
				let dst = dst.clone();
				move || {
					let times = std::fs::FileTimes::new()
						.set_accessed(std::time::SystemTime::UNIX_EPOCH)
						.set_modified(std::time::SystemTime::UNIX_EPOCH);
					std::fs::set_times_nofollow(&dst, times)
				}
			})
			.await
			.map_err(|error| tg::error!(!error, "the set times task panicked"))?
			.map_err(
				|error| tg::error!(!error, path = %dst.display(), "failed to set the modified time"),
			)?;
		}

		Ok(put)
	}

	fn checkin_checkout_destructive_xattrs(
		session: &Session,
		graph: &Graph,
		root: &Path,
		checkout: &Path,
	) -> tg::Result<()> {
		let capabilities = session
			.server
			.components
			.checkout
			.internal_xattr_capabilities(&session.server)?;
		for node in graph.nodes.values() {
			let file = match &node.variant {
				Variant::Directory(_) => None,
				Variant::File(file) => Some(file),
				Variant::Object | Variant::Symlink(_) => continue,
			};
			let Some(path) = &node.path else {
				continue;
			};
			let Ok(path) = path.strip_prefix(root) else {
				continue;
			};
			let path = if path.as_os_str().is_empty() {
				checkout.to_owned()
			} else {
				checkout.join(path)
			};

			// Match the permissions established by checkin for this object.
			let id = node.id.as_ref().unwrap();
			let permission = if graph
				.object_permissions(id)
				.contains(tg::authorization::permission::object::Set::SUBTREE)
			{
				tg::authorization::permission::object::Permission::Subtree
			} else {
				tg::authorization::permission::object::Permission::Node
			};
			let token = session.server.components.authorization.create_token(
				session,
				id.clone().into(),
				vec![tg::authorization::Permission::Object(permission)],
				i64::MAX,
			)?;

			// Restore the read-only permissions even if writing the xattrs fails.
			let metadata = std::fs::symlink_metadata(&path).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
			)?;
			let permissions =
				std::fs::Permissions::from_mode(metadata.permissions().mode() | 0o200);
			std::fs::set_permissions(&path, permissions).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to set permissions"),
			)?;
			let result = if let Some(file) = file {
				let references = file.dependencies.keys().cloned().collect::<Vec<_>>();
				let arg = tg::file::xattrs::Arg {
					dependencies: (!references.is_empty()).then_some(references.as_slice()),
					required: &[],
					token: token.as_ref(),
				};
				tg::file::xattrs::write(&path, arg, capabilities)
			} else if let Some(token) = &token {
				tg::file::xattrs::write_token(&path, token)
			} else {
				Ok(())
			};
			std::fs::set_permissions(&path, metadata.permissions()).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to restore permissions"),
			)?;
			result?;

			// Wait until no process has the file open for writing, so that it can be executed when it is renamed to the checkouts directory.
			if file.is_some() && metadata.permissions().mode() & 0o111 != 0 {
				session.server.wait_for_file_writers_sync(&path);
			}
		}

		Ok(())
	}

	async fn checkin_checkout_destructive_copy(
		&self,
		session: &Session,
		graph: &Graph,
		id: &tg::Id,
		src: &Path,
		dst: &Path,
	) -> tg::Result<(bool, [u8; 16])> {
		let session = session.clone();
		let graph = graph.clone();
		let id = id.clone();
		let src = src.to_owned();
		let dst = dst.to_owned();
		let temp = Temp::new(&session.server);
		let temp_path = temp.path().to_owned();
		tokio::task::spawn_blocking(move || {
			Self::checkin_checkout_destructive_copy_inner(&src, &temp_path)?;
			Self::checkin_checkout_destructive_xattrs(&session, &graph, &src, &temp_path)?;
			if temp_path.is_dir() {
				let permissions = std::fs::Permissions::from_mode(0o755);
				std::fs::set_permissions(&temp_path, permissions).map_err(
					|error| tg::error!(!error, path = %temp_path.display(), "failed to set permissions"),
				)?;
			}
			let touched_at = session.server.clock.unix_timestamp();
			let (put, renamed) = session
				.server
				.components
				.checkout
				.puts()
				.publish_sync(&id, touched_at, &temp_path, &dst)
				.map_err(|error| tg::error!(!error, "failed to rename the root"))?;
			let done = !renamed;
			if !done {
				tangram_util::fs::remove_sync(&src).map_err(
					|error| tg::error!(!error, path = %src.display(), "failed to remove the root"),
				)?;
			}
			Ok((done, put))
		})
		.await
		.map_err(|error| tg::error!(!error, "the destructive checkin copy task panicked"))?
	}

	fn checkin_checkout_destructive_copy_inner(src: &Path, dst: &Path) -> tg::Result<()> {
		let metadata = std::fs::symlink_metadata(src).map_err(
			|error| tg::error!(!error, path = %src.display(), "failed to get the metadata"),
		)?;
		if metadata.is_dir() {
			std::fs::create_dir(dst).map_err(
				|error| tg::error!(!error, path = %dst.display(), "failed to create the directory"),
			)?;
			let read_dir = std::fs::read_dir(src).map_err(
				|error| tg::error!(!error, path = %src.display(), "failed to read the directory"),
			)?;
			for entry in read_dir {
				let entry = entry
					.map_err(|error| tg::error!(!error, "failed to get the directory entry"))?;
				let src = entry.path();
				let dst = dst.join(entry.file_name());
				Self::checkin_checkout_destructive_copy_inner(&src, &dst)?;
			}
		} else if metadata.is_file() {
			reflink_copy::reflink_or_copy(src, dst)
				.map_err(|error| tg::error!(!error, "failed to copy the file"))?;
		} else if metadata.is_symlink() {
			let target = std::fs::read_link(src)
				.map_err(|error| tg::error!(!error, "failed to read the symlink"))?;
			std::os::unix::fs::symlink(target, dst)
				.map_err(|error| tg::error!(!error, "failed to create the symlink"))?;
		} else {
			return Err(tg::error!(path = %src.display(), "invalid file type"));
		}

		// Copy the xattrs of a file or a directory, making the copy writable while they are set.
		let names = if metadata.is_symlink() {
			Vec::new()
		} else {
			xattr::list(src)
				.map_err(
					|error| tg::error!(!error, path = %src.display(), "failed to list the xattrs"),
				)?
				.collect::<Vec<_>>()
		};
		if !names.is_empty() {
			let permissions =
				std::fs::Permissions::from_mode(metadata.permissions().mode() | 0o200);
			std::fs::set_permissions(dst, permissions).map_err(
				|error| tg::error!(!error, path = %dst.display(), "failed to set permissions"),
			)?;
			for name in names {
				let Some(value) = xattr::get(src, &name).map_err(
					|error| tg::error!(!error, path = %src.display(), "failed to get the xattr"),
				)?
				else {
					continue;
				};
				xattr::set(dst, &name, &value).map_err(
					|error| tg::error!(!error, path = %dst.display(), "failed to set the xattr"),
				)?;
			}
			std::fs::set_permissions(dst, metadata.permissions()).map_err(
				|error| tg::error!(!error, path = %dst.display(), "failed to restore permissions"),
			)?;
		}

		// Fix up the copy.
		Self::checkin_fixup(dst, &metadata).map_err(
			|error| tg::error!(!error, path = %dst.display(), "failed to fix up the copied path"),
		)?;
		Ok(())
	}

	fn checkin_checkout_inner(
		session: &Session,
		filesystem: &Filesystem,
		copy: CheckinCopy,
		batch: Vec<CheckoutFile>,
		progress: &tg::progress::Handle<super::TaskOutput>,
	) -> tg::Result<Vec<(tg::Id, [u8; 16])>> {
		let xattr_capabilities = session
			.server
			.components
			.checkout
			.internal_xattr_capabilities(&session.server)?;
		let puts = session.server.components.checkout.puts();
		let touched_at = session.server.clock.unix_timestamp();
		let mut output = Vec::with_capacity(batch.len());

		// Record put tokens for files that are already checked out without assuming the caller's credentials.
		let mut pending = Vec::new();
		for file in batch {
			// If the file is already checked out, then record a put token for it while holding its mutex, so that the cleaner cannot remove it, and continue without copying the file. Dropping a temp removes it.
			let checkout = tg::Id::from(file.id.clone());
			let checkout_path = session.server.checkout_path().join(file.id.to_string());
			let guard = puts.lock_sync(&checkout);
			let exists = checkout_path.exists();
			let put = exists.then(|| guard.put(touched_at));
			drop(guard);
			if let Some(put) = put {
				output.push((checkout, put));
				progress.increment("files", 1);
				progress.increment("bytes", file.metadata.len());
				continue;
			}
			pending.push((checkout, checkout_path, file));
		}
		if pending.is_empty() {
			return Ok(output);
		}

		let mut published = BTreeMap::new();
		for (checkout, checkout_path, file) in pending {
			let CheckoutFile {
				blob,
				id,
				metadata,
				path,
				references,
				temp,
			} = file;
			let size = metadata.len();

			if let Some(put) = published.get(&checkout) {
				output.push((checkout, *put));
				progress.increment("files", 1);
				progress.increment("bytes", size);
				continue;
			}

			// Use the temp that the checkin copied and hashed, if there is one.
			let temp = if let Some(temp) = temp {
				progress.increment("bytes", size);
				temp
			} else {
				// Open the file as the caller.
				let source = filesystem.open(&path)?;

				// Copy the file to a temp and hash the copy, so that the bytes that are checked out are the bytes that were hashed. The hash reports the bytes of the copy as progress.
				let temp = Temp::new(&session.server);
				let mut reader: Box<dyn std::io::Read> = match copy {
					CheckinCopy::Reflink => {
						tangram_server_core::fs::clone_or_copy(&source, temp.path()).map_err(
							|error| tg::error!(!error, path = %path.display(), "failed to copy the file"),
						)?;
						let file = std::fs::File::open(temp.path()).map_err(
							|error| tg::error!(!error, path = %temp.path().display(), "failed to open the file"),
						)?;
						Box::new(file)
					},
					CheckinCopy::Stream => {
						let destination = std::fs::File::create_new(temp.path()).map_err(
							|error| tg::error!(!error, path = %temp.path().display(), "failed to create the file"),
						)?;
						Box::new(Tee {
							destination,
							source,
						})
					},
				};
				let copied = session
					.server
					.components
					.write
					.write_inner_sync(session, &mut reader, None, progress)
					.map_err(
						|error| tg::error!(!error, path = %path.display(), "failed to hash the copy"),
					)?;
				drop(reader);
				if copied.id != blob {
					return Err(tg::error!(
						path = %path.display(),
						"the file was modified during the checkin"
					));
				}
				temp
			};

			// Make the copied file writable so its xattrs can be updated.
			let dst = temp.path();
			let mode = metadata.permissions().mode();
			if mode & 0o200 == 0 {
				let permissions = std::fs::Permissions::from_mode(mode | 0o200);
				std::fs::set_permissions(dst, permissions).map_err(
					|error| tg::error!(!error, path = %dst.display(), "failed to set permissions"),
				)?;
			}

			// Set the dependency and file token xattrs.
			let artifact = tg::artifact::Id::try_from(id.clone())
				.map_err(|_| tg::error!(%id, "expected an artifact id"))?;
			let token = session
				.server
				.components
				.authorization
				.create_permanent_object_token(session, &artifact)?;
			let xattrs = tg::file::xattrs::Arg {
				dependencies: (!references.is_empty()).then_some(references.as_slice()),
				required: &[],
				token: token.as_ref(),
			};
			tg::file::xattrs::write(dst, xattrs, xattr_capabilities)?;

			// Set its permissions.
			if !metadata.is_symlink() {
				let executable = metadata.permissions().mode() & 0o111 != 0;
				let mode = if executable { 0o555 } else { 0o444 };
				let permissions = std::fs::Permissions::from_mode(mode);
				std::fs::set_permissions(dst, permissions).map_err(
					|error| tg::error!(!error, path = %dst.display(), "failed to set permissions"),
				)?;

				// Wait until no child process has the copy open for writing, so that it can be executed when it is renamed to the checkouts directory.
				if executable {
					session.server.wait_for_file_writers_sync(dst);
				}
			}

			// Rename the temp to the checkouts directory.
			let src = temp.path();
			let dst = &checkout_path;
			let (put, renamed) = puts
				.publish_sync(&checkout, touched_at, src, dst)
				.map_err(|error| tg::error!(!error, "failed to rename the file"))?;
			let done = !renamed;

			// Set the file times.
			if !done {
				let times = std::fs::FileTimes::new()
					.set_accessed(std::time::SystemTime::UNIX_EPOCH)
					.set_modified(std::time::SystemTime::UNIX_EPOCH);
				std::fs::set_times_nofollow(dst, times).map_err(
					|error| tg::error!(!error, path = %dst.display(), "failed to set the modified time"),
				)?;
			}

			published.insert(checkout.clone(), put);
			output.push((checkout, put));

			progress.increment("files", 1);
		}

		Ok(output)
	}

	async fn checkin_ensure_dependencies_are_checked_out(
		&self,
		session: &Session,
		graph: &Graph,
		path: &Path,
		index_checkout_args: &IndexCheckoutArgs,
		graph_data: &mut GraphData,
		progress: &tg::progress::Handle<super::TaskOutput>,
	) -> tg::Result<()> {
		let root = graph
			.paths
			.get(path)
			.copied()
			.ok_or_else(|| tg::error!("expected a node"))?;
		let will_checkout = index_checkout_args
			.iter()
			.map(|arg| arg.id.clone())
			.collect::<BTreeSet<_>>();
		let mut visited = BTreeSet::new();
		let mut stack = vec![root];
		let root_is_dir = graph
			.nodes
			.get(&root)
			.is_some_and(|node| node.variant.is_directory());

		let mut artifacts = Vec::new();
		while let Some(index) = stack.pop() {
			if !visited.insert(index) {
				continue;
			}

			let Some(node) = graph.nodes.get(&index) else {
				continue;
			};

			// Make sure we're not missing local path dependencies.
			if let Some(node_path) = &node.path
				&& index != root
			{
				if !root_is_dir {
					return Err(tg::error!(
						"cannot destructively checkin files or symlinks with path dependencies"
					));
				}
				if path::diff(path, node_path)
					.is_ok_and(|option| option.is_some_and(|path| path.starts_with("..")))
				{
					return Err(tg::error!(
						"cannot destructively check in an artifact with external path dependencies"
					));
				}
			}

			match &node.variant {
				Variant::Directory(directory) => {
					for edge in directory.entries.values() {
						match edge {
							tg::graph::data::Edge::Object(id) => {
								if let Some(index) = graph.artifacts.get(id) {
									if !will_checkout.contains(id) {
										return Err(tg::error!("missing checkout dependency"));
									}
									stack.push(*index);
								}
								artifacts.push(id.clone());
							},
							tg::graph::data::Edge::Index(target_index) => {
								stack.push(*target_index);
							},
							tg::graph::data::Edge::Pointer(pointer) => {
								let id = &pointer.graph;
								let artifact = tg::Artifact::with_pointer(tg::graph::Pointer {
									graph: tg::Graph::with_id(id.clone()),
									index: pointer.index,
									kind: pointer.kind,
								})
								.id();
								if will_checkout.contains(&artifact) {
									continue;
								}
								let data = graph_data.get(id);
								let ids =
									self.graph_ids(session, id, data).await.map_err(|error| {
										tg::error!(!error, "failed to get the graph ids")
									})?;
								artifacts.extend(ids);
							},
						}
					}
				},
				Variant::File(file) => {
					for dependency in file.dependencies.values().flatten() {
						if let Some(edge) = &dependency.node {
							match edge {
								tg::graph::data::Edge::Object(id) => {
									let Ok(id) = tg::artifact::Id::try_from(id.clone()) else {
										continue;
									};
									if let Some(index) = graph.artifacts.get(&id) {
										if !will_checkout.contains(&id) {
											return Err(tg::error!("missing checkout dependency"));
										}
										stack.push(*index);
									}
									artifacts.push(id.clone());
								},
								tg::graph::data::Edge::Index(target_index) => {
									stack.push(*target_index);
								},
								tg::graph::data::Edge::Pointer(pointer) => {
									let id = &pointer.graph;
									let artifact = tg::Artifact::with_pointer(tg::graph::Pointer {
										graph: tg::Graph::with_id(id.clone()),
										index: pointer.index,
										kind: pointer.kind,
									})
									.id();
									if will_checkout.contains(&artifact) {
										continue;
									}
									let data = graph_data.get(id);
									let ids = self.graph_ids(session, id, data).await.map_err(
										|error| tg::error!(!error, "failed to get the graph ids"),
									)?;
									artifacts.extend(ids);
								},
							}
						}
					}
				},
				Variant::Object => {},
				Variant::Symlink(symlink) => {
					if let Some(edge) = &symlink.artifact {
						match edge {
							tg::graph::data::Edge::Object(id) => {
								if let Some(index) = graph.artifacts.get(id) {
									if !will_checkout.contains(id) {
										return Err(tg::error!("missing checkout dependency"));
									}
									stack.push(*index);
								}
								artifacts.push(id.clone());
							},
							tg::graph::data::Edge::Index(target_index) => {
								stack.push(*target_index);
							},
							tg::graph::data::Edge::Pointer(pointer) => {
								let id = &pointer.graph;
								let artifact = tg::Artifact::with_pointer(tg::graph::Pointer {
									graph: tg::Graph::with_id(id.clone()),
									index: pointer.index,
									kind: pointer.kind,
								})
								.id();
								if will_checkout.contains(&artifact) {
									continue;
								}
								let data = graph_data.get(id);
								let ids =
									self.graph_ids(session, id, data).await.map_err(|error| {
										tg::error!(!error, "failed to get the graph ids")
									})?;
								artifacts.extend(ids);
							},
						}
					}
				},
			}
		}

		progress.spinner("dependencies", "checking out dependencies");
		let artifacts = artifacts
			.into_iter()
			.map(|artifact| {
				let id = tg::object::Id::from(artifact.clone());
				let permissions = graph.object_permissions(&id);
				let mut artifact = tg::Referent::with_node(artifact);
				if permissions.contains(tg::authorization::permission::object::Set::SUBTREE) {
					session.add_token_to_object_referent(&mut artifact)?;
				}

				Ok::<_, tg::Error>(artifact)
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let stream = session
			.server
			.components
			.checkout
			.checkout_internal(session, artifacts, Destination::Physical)
			.await
			.map_err(|error| tg::error!(!error, "failed to check out dependencies"))?;
		let mut stream = pin!(stream);
		while let Some(event) = stream.next().await {
			if matches!(event, Ok(tg::progress::Event::Output(()))) {
				break;
			}
			progress.forward(event);
		}
		progress.finish("dependencies");
		Ok(())
	}

	pub(crate) async fn graph_ids(
		&self,
		session: &Session,
		graph: &tg::graph::Id,
		data: Option<&tg::graph::data::Leaf>,
	) -> tg::Result<Vec<tg::artifact::Id>> {
		let graph = tg::Graph::with_id(graph.clone());
		let kinds = if let Some(data) = data {
			data.nodes
				.iter()
				.map(tg::graph::data::Node::kind)
				.collect::<Vec<_>>()
		} else {
			graph
				.nodes_with_instance(session)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the graph nodes"))?
				.iter()
				.map(tg::graph::Node::kind)
				.collect()
		};
		let mut nodes = Vec::with_capacity(kinds.len());
		for (index, kind) in kinds.into_iter().enumerate() {
			let artifact = tg::Artifact::with_pointer(tg::graph::Pointer {
				graph: graph.clone(),
				index,
				kind,
			});
			nodes.push(artifact.id());
		}
		Ok(nodes)
	}
}

impl std::io::Read for Tee {
	fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
		let length = self.source.read(buffer)?;
		self.destination.write_all(&buffer[..length])?;
		Ok(length)
	}
}
