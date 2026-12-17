use {
	crate::{Component, Graph, Variant},
	futures::TryStreamExt as _,
	std::{
		collections::BTreeMap,
		path::{Path, PathBuf},
	},
	tangram_client::prelude::*,
	tangram_server_core::{Session, authorization::cache, fs::Filesystem},
};

pub type Paths = BTreeMap<(usize, tg::Reference), tg::graph::data::Edge<tg::object::Id>>;

impl Component {
	pub(super) async fn try_checkin_store_path(
		&self,
		session: &Session,
		filesystem: &Filesystem,
		path: &Path,
		public: bool,
	) -> tg::Result<Option<tg::checkin::Output>> {
		let Some(path) = filesystem
			.store_paths()
			.iter()
			.find_map(|store_path| path.strip_prefix(store_path).ok().map(Path::to_owned))
		else {
			return Ok(None);
		};

		// Parse the root artifact and the path within it.
		let mut components = path.components();
		let component = components
			.next()
			.ok_or_else(|| tg::error!("cannot check in the store directory"))?;
		let component = component
			.as_os_str()
			.to_str()
			.ok_or_else(|| tg::error!("the store path component is not valid utf-8"))?;
		let component = tg::store::path::parse_component(component)
			.map_err(|error| tg::error!(!error, "failed to parse the store path component"))?;
		let tg::store::path::Component::Id { id, .. } = component else {
			return Ok(None);
		};
		let path = components.collect::<PathBuf>();
		let output = self
			.checkin_store_path_inner(session, id, &path, public)
			.await
			.map_err(|error| tg::error!(!error, "failed to check in the store path"))?;

		Ok(Some(output))
	}

	async fn checkin_store_path_inner(
		&self,
		session: &Session,
		id: tg::artifact::Id,
		path: &Path,
		public: bool,
	) -> tg::Result<tg::checkin::Output> {
		// Verify the caller's access to the root.
		let mut referent = tg::Referent::with_node(id.clone());
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let mut authorization = session
			.verify(tangram_server_core::verify::Arg::object_read(
				referent.clone(),
			))
			.await?
			.check_exhaustion()?;
		if !authorization.permissions.contains(subtree) {
			self.checkin_store_path_pull(session, &referent).await?;
			authorization = session
				.verify(tangram_server_core::verify::Arg::object_read(
					referent.clone(),
				))
				.await?
				.check_exhaustion()?;
			if !authorization.permissions.contains(subtree) {
				return Err(tg::error!("unauthorized"));
			}
		}
		let expiration = authorization.expires_at;
		let now = session.server.clock.unix_timestamp();
		let time_to_live = i64::try_from(
			session
				.server
				.config
				.object
				.permission_time_to_live
				.as_secs(),
		)
		.map_err(|error| tg::error!(!error, "failed to convert the permission ttl"))?;
		let expires_at = now
			.checked_add(time_to_live)
			.ok_or_else(|| tg::error!("the permission expiration overflowed"))?;
		let expires_at = expiration.map_or(expires_at, |expiration| expiration.min(expires_at));
		session
			.cache_permissions(cache::Arg::new(id.clone(), [subtree]).expires_at(expires_at))
			.await;

		// Resolve the path within the root.
		if !path.as_os_str().is_empty() {
			let directory = tg::Artifact::with_referent(referent)
				.try_unwrap_directory()
				.ok()
				.ok_or_else(|| tg::error!("the root artifact is not a directory"))?;
			let artifact = directory
				.get_with_instance(session, path)
				.await
				.map_err(|error| tg::error!(!error, "failed to resolve the artifact path"))?;
			let node = artifact
				.store_with_instance(session)
				.await
				.map_err(|error| tg::error!(!error, "failed to store the resolved artifact"))?;
			referent = tg::Referent::with_node(node);
			referent.options.id = Some(id.into());
			referent.options.path = Some(path.to_owned());
			session
				.cache_permissions(
					cache::Arg::new(referent.node.clone(), [subtree]).expires_at(expires_at),
				)
				.await;
		}

		// Grant public read access to the resolved artifact.
		if public {
			let permission = tangram_index::permission::put::Arg {
				created_at: now,
				permissions: subtree.into(),
				resource: referent.node.clone().into(),
				source: tangram_index::permission::Source::Direct {
					expires_at: Some(expires_at),
				},
				subject: tg::authorization::Subject::Public,
				time_to_touch: Some(session.server.config.object.permission_time_to_touch),
				version: None,
			};
			let arg = tangram_index::write::Arg {
				writes: vec![tangram_index::Write::PutPermission(Box::new(permission))],
			};
			session
				.server
				.components
				.indexer
				.enqueue(
					&session.server,
					tangram_server_core::indexer::EnqueueArg::with_index(arg),
				)
				.await?;
		}

		let output = tg::checkin::Output { artifact: referent };

		Ok(output)
	}

	async fn checkin_store_path_pull(
		&self,
		session: &Session,
		referent: &tg::Referent<tg::artifact::Id>,
	) -> tg::Result<()> {
		// Get the configured remote.
		let remote = session.try_get_default_remote().await?;
		if remote.is_none() {
			return Err(tg::error!("unauthorized"));
		}
		let source = tg::Location::Remote(tg::location::Remote {
			name: "default".to_owned(),
			region: None,
		});

		// Pull the root.
		let arg = tg::pull::Arg {
			nodes: vec![referent.clone().map(tg::Id::from)],
			source: Some(source),
			..Default::default()
		};
		let (_, stream) = session
			.pull(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to pull the store path"))?;
		let mut stream = std::pin::pin!(stream);
		while let Some(event) = stream.try_next().await? {
			if matches!(event, tg::progress::Event::Output(_)) {
				return Ok(());
			}
		}
		Err(tg::error!("the pull ended without an output"))
	}

	#[tracing::instrument(level = "trace", skip_all)]
	pub(super) async fn checkin_path_get_edges(
		&self,
		session: &Session,
		graph: &Graph,
		next: usize,
	) -> tg::Result<Paths> {
		let mut paths = Paths::new();
		for index in next..graph.next {
			let node = graph.nodes.get(&index).unwrap();
			if let Variant::File(file) = &node.variant {
				for (reference, dependency) in &file.dependencies {
					if let Some(get) = reference.options().get.as_ref()
						&& let Some(dependency) = dependency
						&& let Some(edge) = dependency.node()
					{
						let visit = if let Some(id) = dependency.id() {
							Self::checkin_path_edge_matches_id(graph, edge, id)
						} else {
							Self::checkin_path_edge_is_directory(graph, edge)
						};
						if visit {
							let target = self
								.checkin_path_visit(session, graph, edge.clone(), get)
								.await?;
							paths.insert((index, reference.clone()), target);
						}
					}
				}
			}
		}
		Ok(paths)
	}

	fn checkin_path_edge_matches_id(
		graph: &Graph,
		edge: &tg::graph::data::Edge<tg::object::Id>,
		id: &tg::object::Id,
	) -> bool {
		let (is_directory, node_id) = match edge {
			tg::graph::data::Edge::Index(target_index) => {
				let node = graph.nodes.get(target_index);
				let is_directory =
					node.is_some_and(|node| matches!(&node.variant, Variant::Directory(_)));
				let node_id = node.and_then(|node| node.id.clone());
				(is_directory, node_id)
			},
			tg::graph::data::Edge::Pointer(p) => {
				(matches!(p.kind, tg::artifact::Kind::Directory), None)
			},
			tg::graph::data::Edge::Object(edge_id) => return edge_id == id,
		};
		let options_is_directory = id.kind() == tg::object::Kind::Directory;
		if options_is_directory && !is_directory {
			return false;
		}
		node_id.is_none_or(|id_| &id_ == id)
	}

	fn checkin_path_edge_is_directory(
		graph: &Graph,
		edge: &tg::graph::data::Edge<tg::object::Id>,
	) -> bool {
		match edge {
			tg::graph::data::Edge::Index(target_index) => graph
				.nodes
				.get(target_index)
				.is_some_and(|n| matches!(&n.variant, Variant::Directory(_))),
			tg::graph::data::Edge::Pointer(pointer) => {
				matches!(pointer.kind, tg::artifact::Kind::Directory)
			},
			tg::graph::data::Edge::Object(id) => id.kind() == tg::object::Kind::Directory,
		}
	}

	async fn checkin_path_visit(
		&self,
		session: &Session,
		graph: &Graph,
		edge: tg::graph::data::Edge<tg::object::Id>,
		path: &Path,
	) -> tg::Result<tg::graph::data::Edge<tg::object::Id>> {
		let mut current = edge;
		for component in path.components() {
			let name = match component {
				std::path::Component::Normal(n) => n
					.to_str()
					.ok_or_else(|| tg::error!("invalid path component"))?,
				_ => return Err(tg::error!("unexpected path component")),
			};
			current = self
				.checkin_path_get_directory_entry(session, graph, &current, name)
				.await?;
		}
		Ok(current)
	}

	async fn checkin_path_get_directory_entry(
		&self,
		session: &Session,
		graph: &Graph,
		edge: &tg::graph::data::Edge<tg::object::Id>,
		name: &str,
	) -> tg::Result<tg::graph::data::Edge<tg::object::Id>> {
		match edge {
			tg::graph::data::Edge::Index(target_index) => {
				let node = graph
					.nodes
					.get(target_index)
					.ok_or_else(|| tg::error!("node not found"))?;
				let directory = node
					.variant
					.try_unwrap_directory_ref()
					.map_err(|_| tg::error!("expected a directory"))?;
				let entry = directory
					.entries
					.get(name)
					.ok_or_else(|| tg::error!(%name, "entry not found"))?;
				Ok(Self::checkin_path_convert_artifact_edge(entry))
			},
			tg::graph::data::Edge::Pointer(pointer) => {
				let graph_id = &pointer.graph;
				let data = self.checkin_path_load_graph(session, graph_id).await?;
				let node = data
					.nodes
					.get(pointer.index)
					.ok_or_else(|| tg::error!("invalid index"))?;
				let directory = node
					.try_unwrap_directory_ref()
					.map_err(|_| tg::error!("expected a directory"))?
					.clone();
				let context = Some((graph_id.clone(), data));
				self.checkin_path_get_entry(session, directory, context, name)
					.await
			},
			tg::graph::data::Edge::Object(id) => {
				let artifact_id: tg::artifact::Id = id
					.clone()
					.try_into()
					.map_err(|_| tg::error!("expected artifact"))?;
				let (directory, context) = self
					.checkin_path_load_directory(session, &artifact_id)
					.await?;
				self.checkin_path_get_entry(session, directory, context, name)
					.await
			},
		}
	}

	/// Get an entry of a directory by name, descending through the directory's branches.
	async fn checkin_path_get_entry(
		&self,
		session: &Session,
		directory: tg::graph::data::Directory,
		context: Option<(tg::graph::Id, tg::graph::data::Leaf)>,
		name: &str,
	) -> tg::Result<tg::graph::data::Edge<tg::object::Id>> {
		let mut directory = directory;
		let mut context = context;
		loop {
			// Get the entry from a leaf.
			let branch = match directory {
				tg::graph::data::Directory::Leaf(leaf) => {
					let entry = leaf
						.entries
						.get(name)
						.ok_or_else(|| tg::error!(%name, "entry not found"))?;
					return match &context {
						Some((graph_id, graph)) => {
							Self::checkin_path_convert_entry_with_graph(entry, graph_id, graph)
						},
						None => Ok(Self::checkin_path_convert_artifact_edge(entry)),
					};
				},
				tg::graph::data::Directory::Branch(branch) => branch,
			};

			// Find the child whose range of names contains the name.
			let child = branch
				.children
				.into_iter()
				.find(|child| name <= child.last.as_str())
				.ok_or_else(|| tg::error!(%name, "entry not found"))?;

			// Get the child directory.
			(directory, context) = match child.directory {
				tg::graph::data::Edge::Index(index) => {
					let (_, graph) = context
						.as_ref()
						.ok_or_else(|| tg::error!("missing graph"))?;
					let directory = graph
						.nodes
						.get(index)
						.ok_or_else(|| tg::error!("invalid index"))?
						.try_unwrap_directory_ref()
						.map_err(|_| tg::error!("expected a directory"))?
						.clone();
					(directory, context)
				},
				tg::graph::data::Edge::Pointer(pointer) => {
					let graph = self
						.checkin_path_load_graph(session, &pointer.graph)
						.await?;
					let directory = graph
						.nodes
						.get(pointer.index)
						.ok_or_else(|| tg::error!("invalid index"))?
						.try_unwrap_directory_ref()
						.map_err(|_| tg::error!("expected a directory"))?
						.clone();
					(directory, Some((pointer.graph, graph)))
				},
				tg::graph::data::Edge::Object(id) => {
					self.checkin_path_load_directory(session, &id.into())
						.await?
				},
			};
		}
	}

	/// Load all of a graph's nodes as a single leaf, loading each leaf of a branched graph.
	async fn checkin_path_load_graph(
		&self,
		session: &Session,
		id: &tg::graph::Id,
	) -> tg::Result<tg::graph::data::Leaf> {
		let mut nodes = Vec::new();
		let mut stack = vec![id.clone()];
		while let Some(id) = stack.pop() {
			let output = session
				.server
				.components
				.object
				.try_get_object_local(session, &id.clone().into(), false, false)
				.await?
				.ok_or_else(|| tg::error!(%id, "graph not found"))?;
			let data = tg::graph::Data::deserialize(output.bytes)
				.map_err(|error| tg::error!(!error, %id, "failed to deserialize graph"))?;
			match data {
				tg::graph::Data::Leaf(leaf) => {
					nodes.extend(leaf.nodes);
				},
				tg::graph::Data::Branch(branch) => {
					stack.extend(branch.children.into_iter().rev().map(|child| child.graph));
				},
			}
		}
		let leaf = tg::graph::data::Leaf { nodes };
		Ok(leaf)
	}

	async fn checkin_path_load_directory(
		&self,
		session: &Session,
		id: &tg::artifact::Id,
	) -> tg::Result<(
		tg::graph::data::Directory,
		Option<(tg::graph::Id, tg::graph::data::Leaf)>,
	)> {
		let output = session
			.server
			.components
			.object
			.try_get_object_local(session, &id.clone().into(), false, false)
			.await?
			.ok_or_else(|| tg::error!("directory not found"))?;
		let data = tg::directory::Data::deserialize(output.bytes)
			.map_err(|e| tg::error!(!e, "failed to deserialize"))?;
		match data {
			tg::directory::Data::Node(node) => Ok((node, None)),
			tg::directory::Data::Pointer(pointer) => {
				let graph_id = &pointer.graph;
				let graph = self.checkin_path_load_graph(session, graph_id).await?;
				let node = graph
					.nodes
					.get(pointer.index)
					.ok_or_else(|| tg::error!("invalid index"))?;
				let directory = node
					.try_unwrap_directory_ref()
					.cloned()
					.map_err(|_| tg::error!("expected a directory"))?;
				Ok((directory, Some((pointer.graph, graph))))
			},
		}
	}

	fn checkin_path_convert_artifact_edge(
		edge: &tg::graph::data::Edge<tg::artifact::Id>,
	) -> tg::graph::data::Edge<tg::object::Id> {
		match edge {
			tg::graph::data::Edge::Index(index) => tg::graph::data::Edge::Index(*index),
			tg::graph::data::Edge::Pointer(pointer) => {
				tg::graph::data::Edge::Pointer(pointer.clone())
			},
			tg::graph::data::Edge::Object(id) => tg::graph::data::Edge::Object(id.clone().into()),
		}
	}

	fn checkin_path_convert_entry_with_graph(
		edge: &tg::graph::data::Edge<tg::artifact::Id>,
		graph_id: &tg::graph::Id,
		graph: &tg::graph::data::Leaf,
	) -> tg::Result<tg::graph::data::Edge<tg::object::Id>> {
		let edge = match edge {
			tg::graph::data::Edge::Index(index) => {
				let node = graph
					.nodes
					.get(*index)
					.ok_or_else(|| tg::error!("invalid node index"))?;
				tg::graph::data::Edge::Pointer(tg::graph::data::Pointer {
					graph: graph_id.clone(),
					index: *index,
					kind: node.kind(),
				})
			},
			tg::graph::data::Edge::Pointer(pointer) => {
				let graph = pointer.graph.clone();
				tg::graph::data::Edge::Pointer(tg::graph::data::Pointer {
					graph,
					index: pointer.index,
					kind: pointer.kind,
				})
			},
			tg::graph::data::Edge::Object(id) => tg::graph::data::Edge::Object(id.clone().into()),
		};
		Ok(edge)
	}
}
