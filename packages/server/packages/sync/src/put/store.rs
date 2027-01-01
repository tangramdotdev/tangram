use {
	crate::{
		Component, Graph,
		graph::ObjectKind,
		put::{State, queue::Node},
	},
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream::FuturesOrdered},
	std::{collections::BTreeSet, sync::Arc},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::{Session, location::await_first_found_of_local_regions_remotes_futures},
	tg::process::data::CommandExt as _,
};

impl Component {
	#[tracing::instrument(err, level = "trace", name = "store", ret, skip_all)]
	pub(super) async fn sync_put_store(
		&self,
		session: &Session,
		state: Arc<State>,
	) -> tg::Result<()> {
		// Create the objects future.
		let object_batch_size = session.server.config.sync.put.store.object_batch_size;
		let object_batch_timeout = session.server.config.sync.put.store.object_batch_timeout;
		let object_concurrency = session.server.config.sync.put.store.object_concurrency;
		let objects_future = state
			.queue
			.store_object
			.batches(object_batch_size, object_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(object_concurrency, |nodes| {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				async move {
					component
						.sync_put_store_object_batch(&session, &state, nodes)
						.await
				}
			});

		// Create the processes future.
		let process_batch_size = session.server.config.sync.put.store.process_batch_size;
		let process_batch_timeout = session.server.config.sync.put.store.process_batch_timeout;
		let process_concurrency = session.server.config.sync.put.store.process_concurrency;
		let processes_future = state
			.queue
			.store_process
			.batches(process_batch_size, process_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(process_concurrency, |nodes| {
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				async move {
					component
						.sync_put_store_process_batch(&session, &state, nodes)
						.boxed()
						.await
				}
			});

		// Join the objects and processes futures.
		futures::try_join!(objects_future, processes_future)?;

		Ok(())
	}

	pub(super) async fn sync_put_store_object_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<Node>,
	) -> tg::Result<()> {
		// Get the objects.
		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.put.store.object", id = %node.id)
				.await;
		}
		let objects = {
			let graph = state.graph.lock().unwrap();
			nodes
				.iter()
				.map(|node| {
					let id = tg::object::Id::try_from(node.id.clone())?;
					let ancestors = match &node.subject {
						Some(subject) => graph.scope_ancestors(&node.id, subject),
						None => graph.ancestors(&node.id),
					};
					Ok::<_, tg::Error>(tg::node::Arg::new(id, ancestors.to_vec()))
				})
				.collect::<tg::Result<Vec<_>>>()?
		};
		let permissions = nodes
			.iter()
			.map(|node| node.permissions)
			.collect::<Vec<_>>();
		let outputs = self
			.sync_put_store_get_object_batch(session, state, &objects, &permissions, &nodes)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the objects"))?;

		// Find incoming syncs for the objects that have children.
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let args = nodes
			.iter()
			.zip(&objects)
			.filter(|(node, _)| node.subject.is_none())
			.map(|(_, object)| {
				tangram_server_core::verify::Arg::new(object.clone())
					.optional(subtree)
					.search(false)
					.resolve_principals(false)
					.resolve_syncs(false)
			});
		let mut verified = session.verify_batch(args).await?.into_iter();

		// Handle the objects.
		for (node, output) in std::iter::zip(nodes, outputs) {
			let verification = node.subject.is_none().then(|| verified.next().unwrap());
			if node.subject.is_none() && state.graph.lock().unwrap().node_remote_available(&node.id)
			{
				state.queue.finish_node();
				continue;
			}
			let Some(mut output) = output else {
				state.finish_missing(session, node).await;
				continue;
			};
			let id = tg::object::Id::try_from(node.id.clone())?;

			// Deserialize the object, and bring its children into scope.
			let data = tg::object::Data::deserialize(id.kind(), output.bytes.clone())
				.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;
			let mut children = BTreeSet::new();
			data.children(&mut children);

			// Preserve the sync root for the object's children.
			if let Some(verification) = verification
				&& !verification.conditions.is_empty()
			{
				let descendants = verification.descendant_permissions(&id);
				session
					.handoff_object_children(&id, &children, &descendants)
					.await;
			}
			let children = children.into_iter().map(tg::Id::from).collect::<Vec<_>>();
			if state.restricted || node.descendants || node.completion.is_some() {
				let update = crate::graph::UpdateObjectLocalArg {
					data: Some(&data),
					..Default::default()
				};
				state.graph.lock().unwrap().update_object_local(&id, update);
			}
			state.extend_scope(&node, &children, &tg::process::Availability::default())?;

			// Mask the metadata with the permissions already proven by the graph.
			if node.subject.is_none()
				&& node.send
				&& let Some(metadata) = output.metadata.take()
			{
				let permissions = state.graph.lock().unwrap().local_permissions(&node.id);
				output.metadata =
					tangram_server_object_common::mask_object_metadata_with_permissions(
						metadata,
						permissions,
					);
			}

			// Send the object and enqueue its children.
			let message = node.send.then(|| {
				tg::sync::PutNodeMessage::Object(tg::sync::PutNodeObjectMessage {
					permissions: node.subject.as_ref().and(match node.permissions {
						tg::authorization::permission::Set::Object(set) => Some(set),
						_ => None,
					}),
					subject: node.subject.clone(),
					id,
					bytes: output.bytes,
					metadata: output.metadata,
				})
			});
			let children = children.into_iter().map(|child| (child, None));
			state.send_node(&node, message).await?;
			state.finish_node(&node, children)?;
		}

		state.queue.close_if_end();

		Ok(())
	}

	async fn sync_put_store_get_object_batch(
		&self,
		session: &Session,
		state: &State,
		objects: &[tg::node::Arg<tg::object::Id>],
		permissions: &[tg::authorization::permission::Set],
		nodes: &[Node],
	) -> tg::Result<Vec<Option<tg::object::get::Output>>> {
		let metadata = state.arg.metadata;
		let outputs = session
			.server
			.components
			.object
			.try_get_object_batch_local(session, objects, permissions, metadata)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the objects locally"))?;
		if state.arg.runner.is_some() {
			return Ok(outputs);
		}
		let outputs = std::iter::zip(std::iter::zip(objects, permissions), outputs)
			.zip(nodes)
			.map(|(((object, permissions), output), node)| {
				async move {
					// A skipped ancestor can exist only at the destination.
					if output.is_some() || node.completion.is_some() {
						return Ok(output);
					}

					// Wait for an incoming sync to supply the missing node.
					self.sync_put_pending(state, object.node.clone().into())
						.await?;
					let local_future = async {
						let required = tg::authorization::permission::Set::Object(
							tg::authorization::permission::object::Set::NODE,
						);
						let storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
						if !permissions.contains(required) {
							return Ok(None);
						}
						let arg = tangram_server_core::verify::Arg::new(object.clone())
							.storage(storage)
							.current_sync(Some(&state.current_sync));
						let output = session.verify(arg).await?;

						// The destination can supply the node if local sync discovery exhausts.
						if output.outcome != tangram_server_core::authorization::Outcome::Satisfied
						{
							return Ok(None);
						}
						{
							let mut graph = state.graph.lock().unwrap();
							if graph.node_remote_available(&object.node.clone().into()) {
								return Ok(None);
							}
							graph.update_verified(
								&object.node.clone().into(),
								&session.context.principal.to_subject(),
								*permissions,
								output.storage,
								i64::MAX,
							);
						}
						let mut outputs = session
							.server
							.components
							.object
							.try_get_object_batch_local(
								session,
								std::slice::from_ref(object),
								std::slice::from_ref(permissions),
								metadata,
							)
							.await?;
						Ok(outputs.pop().flatten())
					};
					// Use the permissions only if they belong to the caller.
					let permissions = if node.subject.is_none() {
						*permissions
					} else {
						permissions.empty_like()
					};
					let regions_future = async {
						let (regions, _) = Self::sync_put_store_sources(session, state).await?;
						session
							.server
							.components
							.object
							.try_get_object_regions(
								session,
								object,
								regions,
								permissions,
								metadata,
								false,
							)
							.await
							.map_err(|error| {
								tg::error!(!error, id = %object.node, "failed to get the object from another region")
							})
					};
					let remotes_future = async {
						let (_, remotes) = Self::sync_put_store_sources(session, state).await?;
						session
							.server
							.components
							.object
							.try_get_object_remotes(
								session,
								object,
								remotes,
								permissions,
								metadata,
								false,
							)
							.await
							.map_err(
								|error| tg::error!(!error, id = %object.node, "failed to get the object from a remote"),
							)
					};
					let future = await_first_found_of_local_regions_remotes_futures(
						local_future,
						regions_future,
						remotes_future,
					);
					let available = state.wait_remote(|graph| {
						graph.node_remote_available(&object.node.clone().into())
					});
					let output = tokio::select! {
						biased;
						() = available => None,
						result = future => result?,
					};

					Ok::<_, tg::Error>(output)
				}
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>()
			.await?;

		Ok(outputs)
	}

	pub(super) async fn sync_put_store_process_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<Node>,
	) -> tg::Result<()> {
		// Get the processes.
		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.put.store.process", id = %node.id)
				.await;
		}
		let processes = nodes
			.iter()
			.map(|node| node.id.clone().try_into())
			.collect::<tg::Result<Vec<tg::process::Id>>>()?;
		let permissions = nodes
			.iter()
			.map(|node| node.permissions)
			.collect::<Vec<_>>();
		let outputs = self
			.sync_put_store_get_process_batch(session, state, &processes, &permissions, &nodes)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the processes"))?;

		// Handle the processes.
		for (node, output) in std::iter::zip(nodes, outputs) {
			if node.subject.is_none() && state.graph.lock().unwrap().node_remote_available(&node.id)
			{
				state.queue.finish_node();
				continue;
			}
			let Some(mut output) = output else {
				state.finish_missing(session, node).await;
				continue;
			};
			let id = tg::process::Id::try_from(node.id.clone())?;

			// Validate the process before waiting for all of its children.
			tangram_server_process_common::validate_process_data(&output.data)?;

			// Read the local children using the node permission already proven by the graph.
			let permission = tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node,
			);
			let indexed = if node.permissions.contains(permission)
				&& let Some(process) = session.server.index.try_get_process(&id).await?
			{
				session
					.server
					.components
					.process
					.try_get_process_children_from_index(session, &id, process.set.children)
					.await?
			} else {
				None
			};

			// Load any children that are not stored locally.
			let all_children = if let Some(children) = indexed {
				children
			} else {
				let arg = tg::process::children::get::Arg {
					location: output.location.clone().map(Into::into),
					..Default::default()
				};
				session
					.try_get_process_children(&tg::Either::Right(id.clone()), arg)
					.await?
					.ok_or_else(
						|| tg::error!(process = %node.id, "failed to get the process children"),
					)?
					.map_ok(|chunk| futures::stream::iter(chunk.data).map(Ok::<_, tg::Error>))
					.try_flatten()
					.try_collect()
					.await?
			};
			tangram_server_process_common::validate_process_children(&all_children)?;

			// Find the children that the goal requires.
			let subject = node.subject.as_ref().unwrap_or(&state.subject);
			let goal = {
				let graph = state.graph.lock().unwrap();
				graph.remote_process_goal(&node.id, subject)
			};
			let child_goal = Graph::process_availability_for_child(&goal);
			let mut children = Vec::<(tg::Id, Option<ObjectKind>)>::new();
			if Graph::process_any_available(&child_goal) {
				let nodes = all_children.iter().map(|child| &child.process.node);
				children.extend(nodes.map(|id| (id.clone().into(), None)));
			}
			if goal.node_command_objects {
				children.extend(
					output
						.data
						.command
						.objects()
						.into_iter()
						.map(|object| (object.into(), Some(ObjectKind::Command))),
				);
			}
			if goal.node_error_objects
				&& let Some(error) = &output.data.error
			{
				let mut ids = BTreeSet::new();
				match error {
					tg::Either::Left(data) => data.children(&mut ids),
					tg::Either::Right(id) => {
						ids.insert(id.clone().into());
					},
				}
				children.extend(
					ids.into_iter()
						.map(|id| (id.into(), Some(ObjectKind::Error))),
				);
			}
			if goal.node_log_objects
				&& let Some(log) = &output.data.log
			{
				children.push((log.clone().into(), Some(ObjectKind::Log)));
			}
			if goal.node_output_objects
				&& let Some(output) = &output.data.output
			{
				let mut ids = BTreeSet::new();
				output.children(&mut ids);
				children.extend(
					ids.into_iter()
						.map(|id| (id.into(), Some(ObjectKind::Output))),
				);
			}
			if state.restricted || node.descendants || node.completion.is_some() {
				let update = crate::graph::UpdateProcessLocalArg {
					children: Some(&all_children),
					data: Some(&output.data),
					..Default::default()
				};
				state
					.graph
					.lock()
					.unwrap()
					.update_process_local(&id, update);
			}
			let ids = children
				.iter()
				.map(|(id, _)| id.clone())
				.collect::<Vec<_>>();
			state.extend_scope(&node, &ids, &goal)?;

			// Mask the metadata with the permissions already proven by the graph.
			if node.subject.is_none()
				&& node.send
				&& let Some(metadata) = output.metadata.take()
			{
				let permissions = state.graph.lock().unwrap().local_permissions(&node.id);
				output.metadata =
					tangram_server_process_common::mask_process_metadata_with_permissions(
						&metadata,
						permissions,
					);
			}

			// Send the process and enqueue its children and objects.
			let message = if node.send {
				let bytes = tangram_util::json::to_vec(&output.data)
					.map_err(|error| tg::error!(!error, "failed to serialize the process"))?;
				let message = tg::sync::PutNodeProcessMessage {
					bytes: bytes.into(),
					children: Some(all_children),
					id,
					metadata: output.metadata,
					permissions: node.subject.as_ref().and(match node.permissions {
						tg::authorization::permission::Set::Process(set) => Some(set),
						_ => None,
					}),
					subject: node.subject.clone(),
				};
				Some(tg::sync::PutNodeMessage::Process(message))
			} else {
				None
			};
			state.send_node(&node, message).await?;
			state.finish_node(&node, children)?;
		}

		state.queue.close_if_end();

		Ok(())
	}

	async fn sync_put_store_get_process_batch(
		&self,
		session: &Session,
		state: &State,
		processes: &[tg::process::Id],
		permissions: &[tg::authorization::permission::Set],
		nodes: &[Node],
	) -> tg::Result<Vec<Option<tg::process::get::Output>>> {
		let metadata = state.arg.metadata;
		let outputs = std::iter::zip(std::iter::zip(processes, permissions), nodes)
			.map(|((process, permissions), node)| {
				async move {
					if let Some(output) = session
						.server
						.components
						.process
						.try_get_process_local_with_permissions(
							session,
							process,
							*permissions,
							metadata,
						)
						.await?
					{
						return Ok(Some(output));
					}

					// A skipped ancestor can exist only at the destination, and a runner only sends what it has.
					if node.completion.is_some() || state.arg.runner.is_some() {
						return Ok(None);
					}

					self.sync_put_pending(state, process.clone().into()).await?;
					let local_future = async {
						let required = tg::authorization::permission::Set::Process(
							tg::authorization::permission::process::Set::NODE,
						);
						let storage = tg::storage::Set::Process(tg::process::storage::Set::NODE);
						if !permissions.contains(required) {
							return Ok(None);
						}
						let resource = state.graph.lock().unwrap().resource(process.clone());
						let arg = tangram_server_core::verify::Arg::new(resource)
							.storage(storage)
							.current_sync(Some(&state.current_sync));
						let output = session.verify(arg).await?;

						// The destination can supply the node if local sync discovery exhausts.
						if output.outcome != tangram_server_core::authorization::Outcome::Satisfied
						{
							return Ok(None);
						}
						{
							let mut graph = state.graph.lock().unwrap();
							if graph.node_remote_available(&process.clone().into()) {
								return Ok(None);
							}
							graph.update_verified(
								&process.clone().into(),
								&session.context.principal.to_subject(),
								*permissions,
								output.storage,
								i64::MAX,
							);
						}
						session
							.server
							.components
							.process
							.try_get_process_local_with_permissions(
								session,
								process,
								*permissions,
								metadata,
							)
							.await
					};
					// Use the permissions only if they belong to the caller.
					let permissions = if node.subject.is_none() {
						*permissions
					} else {
						permissions.empty_like()
					};
					let regions_future = async {
						let (regions, _) = Self::sync_put_store_sources(session, state).await?;
						let arg = tangram_server_core::process::TryGetProcessRegionsArg {
							availability: false,
							id: process,
							metadata,
							regions,
						};
						session
							.server
							.components
							.process
							.try_get_process_regions(session, arg, permissions)
							.await
							.map_err(
								|error| tg::error!(!error, id = %process, "failed to get the process from another region"),
							)
					};
					let remotes_future = async {
						let (_, remotes) = Self::sync_put_store_sources(session, state).await?;
						let arg = tangram_server_core::process::TryGetProcessRemotesArg {
							availability: false,
							id: process,
							metadata,
							remotes,
						};
						session
							.server
							.components
							.process
							.try_get_process_remotes(session, arg, permissions)
							.await
							.map_err(
								|error| tg::error!(!error, id = %process, "failed to get the process from a remote"),
							)
					};
					let future = await_first_found_of_local_regions_remotes_futures(
						local_future,
						regions_future,
						remotes_future,
					);
					let available = state
						.wait_remote(|graph| graph.node_remote_available(&process.clone().into()));
					let output = tokio::select! {
						biased;
						() = available => None,
						result = future => result?,
					};

					Ok::<_, tg::Error>(output)
				}
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect()
			.await?;

		Ok(outputs)
	}

	/// Get the regions and remotes that the put side gets nodes from, which are all of them except the peer, resolving them when a node is first missing locally.
	async fn sync_put_store_sources<'a>(
		session: &Session,
		state: &'a State,
	) -> tg::Result<&'a (Vec<String>, Vec<tangram_server_core::location::Remote>)> {
		state
			.sources
			.get_or_try_init(|| async {
				let locations = session
					.locations(None)
					.await
					.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;
				let mut regions = locations.local.map_or_else(Vec::new, |local| local.regions);
				let mut remotes = locations.remotes;
				match &state.arg.peer {
					Some(tg::Location::Local(peer)) => {
						regions.retain(|region| Some(region) != peer.region.as_ref());
					},
					Some(tg::Location::Remote(peer)) => {
						remotes.retain(|remote| remote.name != peer.name);
					},
					None => (),
				}
				Ok::<_, tg::Error>((regions, remotes))
			})
			.await
	}
}
