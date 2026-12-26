use {
	super::Candidate,
	crate::{Component, Graph, ObjectOptions},
	dashmap::{DashMap, DashSet},
	std::sync::Arc,
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

type Objects = Arc<DashMap<ObjectKey, Option<ObjectOutput>, fnv::FnvBuildHasher>>;

type ObjectData = Arc<DashMap<tg::object::Id, Arc<tg::object::Data>, tg::id::BuildHasher>>;

type ObjectTasks = tangram_futures::task::Map<
	ObjectKey,
	tg::Result<Option<ObjectOutput>>,
	(),
	fnv::FnvBuildHasher,
>;

type PrefetchedObjects = Arc<DashSet<tg::object::Id, tg::id::BuildHasher>>;

type Tags = Arc<DashMap<tg::specifier::Pattern, im::Vector<Candidate>, fnv::FnvBuildHasher>>;

type TagTasks = tangram_futures::task::Map<
	tg::specifier::Pattern,
	tg::Result<im::Vector<Candidate>>,
	(),
	fnv::FnvBuildHasher,
>;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ObjectKey {
	id: tg::object::Id,
	location: Option<tg::location::Arg>,
}

#[derive(Clone)]
pub(super) struct ObjectOutput {
	pub data: Arc<tg::object::Data>,
	pub output: tg::object::get::Output,
}

#[derive(Clone)]
pub struct Prefetch {
	arg: tg::checkin::Arg,
	data: ObjectData,
	object_tasks: ObjectTasks,
	objects: Objects,
	prefetched_objects: PrefetchedObjects,
	semaphore: Arc<tokio::sync::Semaphore>,
	tag_tasks: TagTasks,
	tags: Tags,
}

impl Prefetch {
	pub fn new(arg: tg::checkin::Arg, concurrency: usize) -> Self {
		let data = Arc::new(DashMap::default());
		let object_tasks = tangram_futures::task::Map::default();
		let objects = Arc::new(DashMap::default());
		let prefetched_objects = Arc::new(DashSet::default());
		let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
		let tag_tasks = tangram_futures::task::Map::default();
		let tags = Arc::new(DashMap::default());
		Self {
			arg,
			data,
			object_tasks,
			objects,
			prefetched_objects,
			semaphore,
			tag_tasks,
			tags,
		}
	}

	pub fn abort(&self) {
		self.object_tasks.abort_all();
		self.tag_tasks.abort_all();
	}
}

impl Component {
	pub(super) fn checkin_solve_prefetch_from_lock(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		graph: &Graph,
		lock: &tg::graph::data::Leaf,
		next: usize,
	) {
		for node in graph
			.nodes
			.range(next..)
			.filter_map(|(_, node)| node.lock_index.and_then(|index| lock.nodes.get(index)))
		{
			self.checkin_solve_prefetch_from_graph_node(session, prefetch, node);
			if let tg::graph::data::Node::File(file) = node {
				for (reference, dependency) in &file.dependencies {
					let Some(dependency) = dependency else {
						continue;
					};
					if !reference.is_solvable() {
						continue;
					}
					if let Some(id) = dependency.id() {
						let options = ObjectOptions::from_dependency(reference, dependency);
						self.checkin_solve_get_or_spawn_object_task(session, prefetch, id, options);
					}
				}
			}
		}
	}

	pub(super) async fn checkin_solve_get_object_with_options(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		graph: &mut Graph,
		next: usize,
		id: &tg::object::Id,
		options: &ObjectOptions,
	) -> tg::Result<ObjectOutput> {
		self.checkin_solve_try_get_object_with_options(session, prefetch, graph, next, id, options)
			.await?
			.ok_or_else(|| tg::error!(%id, "failed to get the object"))
	}

	pub(super) async fn checkin_solve_try_get_object_with_options(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		graph: &mut Graph,
		next: usize,
		id: &tg::object::Id,
		options: &ObjectOptions,
	) -> tg::Result<Option<ObjectOutput>> {
		let key = ObjectKey {
			id: id.clone(),
			location: options.location.clone(),
		};

		// Return a cached result if one is available.
		if let Some(output) = prefetch.objects.get(&key).map(|value| value.clone()) {
			if let Some(output) = &output {
				Self::checkin_solve_record_object_observation(graph, next, id, output);
			}
			return Ok(output);
		}

		// Fetch the object directly, bypassing the prefetch semaphore.
		let output = self
			.checkin_solve_fetch_object(session, prefetch, &key)
			.await?;
		if let Some(output) = &output {
			Self::checkin_solve_record_object_observation(graph, next, id, output);
		}

		Ok(output)
	}

	fn checkin_solve_record_object_observation(
		graph: &mut Graph,
		next: usize,
		id: &tg::object::Id,
		output: &ObjectOutput,
	) {
		if !output.output.permissions.is_empty() {
			Self::checkin_merge_object_permissions(graph, next, id, output.output.permissions);
		}
		Self::checkin_record_object_data(graph, next, id, &output.data);
	}

	fn checkin_solve_get_or_spawn_object_task(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		id: &tg::object::Id,
		options: ObjectOptions,
	) -> tangram_futures::task::Shared<tg::Result<Option<ObjectOutput>>, ()> {
		let key = ObjectKey {
			id: id.clone(),
			location: options.location,
		};
		prefetch.object_tasks.get_or_spawn(key.clone(), {
			let component = self.clone();
			let session = session.clone();
			let prefetch = prefetch.clone();
			move |_| async move {
				// Return an existing result if one is available.
				if let Some(output) = prefetch.objects.get(&key).map(|value| value.clone()) {
					return Ok(output);
				}

				// Acquire a permit to limit concurrent requests.
				let permit = prefetch.semaphore.acquire().await;

				// Get the object.
				let output = component
					.checkin_solve_fetch_object(&session, &prefetch, &key)
					.await;

				// Drop the permit.
				drop(permit);

				output
			}
		})
	}

	async fn checkin_solve_fetch_object(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		key: &ObjectKey,
	) -> tg::Result<Option<ObjectOutput>> {
		// Get the object.
		let arg = tg::object::get::Arg {
			location: key.location.clone(),
			metadata: true,
			..Default::default()
		};
		let output = session
			.server
			.components
			.object
			.try_get_object(session, &key.id, arg)
			.await
			.map_err(|error| tg::error!(!error, id = %key.id, "failed to get the object"))?;
		let Some(output) = output else {
			prefetch.objects.insert(key.clone(), None);
			return Ok(None);
		};
		let data = if let Some(data) = prefetch.data.get(&key.id).map(|data| data.clone()) {
			data
		} else {
			let data = tg::object::Data::deserialize(key.id.kind(), output.bytes.clone())
				.map(Arc::new)
				.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;
			prefetch.data.entry(key.id.clone()).or_insert(data).clone()
		};

		// If the object requires solving, then prefetch its descendant objects and tags.
		let requires_solving =
			Self::checkin_solve_metadata_requires_solving(output.metadata.as_ref());
		if requires_solving && prefetch.prefetched_objects.insert(key.id.clone()) {
			match data.as_ref() {
				tg::object::Data::Directory(tg::directory::Data::Pointer(pointer))
				| tg::object::Data::File(tg::file::Data::Pointer(pointer))
				| tg::object::Data::Symlink(tg::symlink::Data::Pointer(pointer)) => {
					let graph_id = &pointer.graph;
					{
						self.checkin_solve_get_or_spawn_object_task(
							session,
							prefetch,
							&graph_id.clone().into(),
							ObjectOptions::default(),
						);
					}
				},

				tg::object::Data::Directory(tg::directory::Data::Node(directory)) => {
					let node = tg::graph::data::Node::Directory(directory.clone());
					self.checkin_solve_prefetch_from_graph_node(session, prefetch, &node);
				},
				tg::object::Data::File(tg::file::Data::Node(file)) => {
					let node = tg::graph::data::Node::File(file.clone());
					self.checkin_solve_prefetch_from_graph_node(session, prefetch, &node);
				},
				tg::object::Data::Symlink(tg::symlink::Data::Node(symlink)) => {
					let node = tg::graph::data::Node::Symlink(symlink.clone());
					self.checkin_solve_prefetch_from_graph_node(session, prefetch, &node);
				},

				_ => {},
			}
		}

		// Cache the result so prefetch tasks find a cache hit.
		let output = ObjectOutput { data, output };
		prefetch.objects.insert(key.clone(), Some(output.clone()));

		Ok(Some(output))
	}

	pub(super) fn checkin_solve_prefetch_from_graph_node(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		node: &tg::graph::data::Node,
	) {
		match node {
			tg::graph::data::Node::Directory(directory) => {
				self.checkin_solve_prefetch_from_directory(session, prefetch, directory);
			},
			tg::graph::data::Node::File(file) => {
				for reference in file.dependencies.keys() {
					if let tg::reference::Node::Specifier(pattern) = reference.node() {
						self.checkin_solve_get_or_spawn_tag_task(session, prefetch, pattern);
					}
				}
				for (reference, dependency) in &file.dependencies {
					if let Some(dependency) = dependency
						&& let Some(edge) = &dependency.node()
						&& !reference.is_solvable()
					{
						let options = ObjectOptions::from_dependency(reference, dependency);
						self.checkin_solve_prefetch_from_object_edge(
							session, prefetch, edge, options,
						);
					}
				}
			},
			tg::graph::data::Node::Symlink(symlink) => {
				if let Some(edge) = &symlink.artifact {
					self.checkin_solve_prefetch_from_artifact_edge(
						session,
						prefetch,
						edge,
						ObjectOptions::default(),
					);
				}
			},
		}
	}

	fn checkin_solve_prefetch_from_artifact_edge(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		edge: &tg::graph::data::Edge<tg::artifact::Id>,
		options: ObjectOptions,
	) {
		match edge {
			tg::graph::data::Edge::Index(_) => {},
			tg::graph::data::Edge::Object(id) => {
				self.checkin_solve_get_or_spawn_object_task(
					session,
					prefetch,
					&id.clone().into(),
					options,
				);
			},
			tg::graph::data::Edge::Pointer(pointer) => {
				let graph_id = &pointer.graph;
				{
					self.checkin_solve_get_or_spawn_object_task(
						session,
						prefetch,
						&graph_id.clone().into(),
						options,
					);
				}
			},
		}
	}

	fn checkin_solve_prefetch_from_object_edge(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		edge: &tg::graph::data::Edge<tg::object::Id>,
		options: ObjectOptions,
	) {
		match edge {
			tg::graph::data::Edge::Index(_) => {},
			tg::graph::data::Edge::Object(id) => {
				self.checkin_solve_get_or_spawn_object_task(session, prefetch, id, options);
			},
			tg::graph::data::Edge::Pointer(pointer) => {
				let graph_id = &pointer.graph;
				{
					self.checkin_solve_get_or_spawn_object_task(
						session,
						prefetch,
						&graph_id.clone().into(),
						options,
					);
				}
			},
		}
	}

	fn checkin_solve_prefetch_from_directory(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		directory: &tg::graph::data::Directory,
	) {
		match directory {
			tg::graph::data::Directory::Leaf(leaf) => {
				for edge in leaf.entries.values() {
					self.checkin_solve_prefetch_from_artifact_edge(
						session,
						prefetch,
						edge,
						ObjectOptions::default(),
					);
				}
			},
			tg::graph::data::Directory::Branch(branch) => {
				for child in &branch.children {
					self.checkin_solve_prefetch_from_directory_edge(
						session,
						prefetch,
						&child.directory,
						ObjectOptions::default(),
					);
				}
			},
		}
	}

	fn checkin_solve_prefetch_from_directory_edge(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		edge: &tg::graph::data::Edge<tg::directory::Id>,
		options: ObjectOptions,
	) {
		match edge {
			tg::graph::data::Edge::Index(_) => {},
			tg::graph::data::Edge::Object(id) => {
				self.checkin_solve_get_or_spawn_object_task(
					session,
					prefetch,
					&id.clone().into(),
					options,
				);
			},
			tg::graph::data::Edge::Pointer(pointer) => {
				let graph_id = &pointer.graph;
				{
					self.checkin_solve_get_or_spawn_object_task(
						session,
						prefetch,
						&graph_id.clone().into(),
						options,
					);
				}
			},
		}
	}

	pub(super) async fn checkin_solve_get_tag_candidates(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		pattern: &tg::specifier::Pattern,
	) -> tg::Result<im::Vector<Candidate>> {
		// Return a cached result if one is available.
		if let Some(output) = prefetch.tags.get(pattern).map(|value| value.clone()) {
			return Ok(output);
		}

		// List tags directly, bypassing the prefetch semaphore.
		let output = self
			.checkin_solve_fetch_tags(session, prefetch, pattern)
			.await?;

		Ok(output)
	}

	fn checkin_solve_get_or_spawn_tag_task(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		pattern: &tg::specifier::Pattern,
	) -> tangram_futures::task::Shared<tg::Result<im::Vector<Candidate>>, ()> {
		prefetch.tag_tasks.get_or_spawn(pattern.clone(), {
			let component = self.clone();
			let session = session.clone();
			let pattern = pattern.clone();
			let prefetch = prefetch.clone();
			move |_| async move {
				// Return an existing result if one is available.
				if let Some(output) = prefetch.tags.get(&pattern).map(|value| value.clone()) {
					return Ok(output);
				}

				// Acquire a permit to limit concurrent requests.
				let permit = prefetch.semaphore.acquire().await;

				// List the tags.
				let output = component
					.checkin_solve_fetch_tags(&session, &prefetch, &pattern)
					.await;

				// Drop the permit.
				drop(permit);

				output
			}
		})
	}

	async fn checkin_solve_fetch_tags(
		&self,
		session: &Session,
		prefetch: &Prefetch,
		pattern: &tg::specifier::Pattern,
	) -> tg::Result<im::Vector<Candidate>> {
		// List tags.
		if prefetch.arg.options.deterministic {
			return Ok(im::Vector::new());
		}
		let output = session
			.server
			.components
			.get
			.match_tags_for_resolve(
				session,
				pattern,
				None,
				false,
				None,
				prefetch.arg.options.tag_time_to_live,
			)
			.await
			.map_err(|error| tg::error!(!error, %pattern, "failed to list the items"))?;
		let mut candidates = output
			.items
			.into_iter()
			.filter_map(|item| {
				let id = tg::tag::Id::try_from(item.id).ok()?;
				let object = item.target?.left()?;
				let pending_tag = match item.location {
					None | Some(tg::Location::Local(tg::location::Local { region: None })) => {
						Some(id)
					},
					_ => None,
				};
				Some(Candidate {
					index: None,
					object,
					tag: item.specifier,
					pending_tag,
				})
			})
			.collect::<im::Vector<_>>();

		// Verify the tag before fetching its target by ID.
		if let Some(candidate) = candidates.front_mut() {
			candidate.cache_tag_permissions(session).await?;
			self.checkin_solve_get_or_spawn_object_task(
				session,
				prefetch,
				&candidate.object,
				ObjectOptions::default(),
			);
		}

		prefetch.tags.insert(pattern.clone(), candidates.clone());
		Ok(candidates)
	}
}
