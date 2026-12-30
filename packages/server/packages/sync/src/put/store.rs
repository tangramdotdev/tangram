use {
	crate::{Component, Graph, put::State},
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream::FuturesOrdered},
	std::{collections::BTreeSet, sync::Arc},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::{Session, location::await_first_found_of_local_regions_remotes_futures},
	tg::process::data::CommandExt as _,
};

pub struct ObjectNode {
	pub completion: Option<tokio::sync::oneshot::Sender<()>>,
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::object::Id,
	pub kind: Option<crate::graph::ObjectKind>,
	pub permissions: tg::authorization::permission::Set,
	pub send: bool,
	pub subject: Option<tg::authorization::Subject>,
}

pub struct ProcessNode {
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::process::Id,
	pub permissions: tg::authorization::permission::Set,
	pub send: bool,
}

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
		nodes: Vec<ObjectNode>,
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
					let ancestors = match &node.subject {
						Some(subject) => graph.push_ancestors(&node.id, subject),
						None => graph.ancestors(&node.id.clone().into()),
					};
					tg::node::Arg::new(node.id.clone(), ancestors.to_vec())
				})
				.collect::<Vec<_>>()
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
			if node.subject.is_none()
				&& state
					.graph
					.lock()
					.unwrap()
					.object_remote_available(&node.id)
			{
				state.queue.finish_node();
				continue;
			}
			// If the object is missing, then send a missing message.
			let Some(mut output) = output else {
				// Finish this attempt before the peer can retry the object.
				if node.descendants {
					state
						.graph
						.lock()
						.unwrap()
						.finish_object_remote_descendants(&node.id, node.eager);
				}
				if node.send
					&& (node.subject.is_some()
						|| !state.graph.lock().unwrap().object_remote_missing(&node.id))
				{
					if node.subject.is_none() {
						state
							.graph
							.lock()
							.unwrap()
							.update_object_remote_missing(&node.id);
						state.remote_notify.notify_waiters();
					}
					let message = state.missing_object(session, &node.id, node.subject);
					let message = tg::sync::PutMessage::Missing(message);
					state.sender.send(Ok(message)).await.ok();
				}
				state.queue.finish_node();
				continue;
			};

			// Deserialize the object and update the graph and push scope.
			let data = tg::object::Data::deserialize(node.id.kind(), output.bytes.clone())
				.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;

			// Preserve the sync root for the object's children.
			if let Some(verification) = verification
				&& !verification.conditions.is_empty()
			{
				let mut children = BTreeSet::new();
				data.children(&mut children);
				let descendants = verification.descendant_permissions(&node.id);
				session
					.handoff_object_children(&node.id, &children, &descendants)
					.await;
			}
			if let Some(subject) = &node.subject {
				state
					.graph
					.lock()
					.unwrap()
					.extend_push(&node.id, subject, &data, node.permissions);
			} else if !state.arg.put.is_empty() {
				state.extend(&node.id, &data)?;
			}
			if node.descendants || (node.subject.is_none() && node.completion.is_some()) {
				let update = crate::graph::UpdateObjectLocalArg {
					data: Some(&data),
					id: &node.id,
					marked: None,
					metadata: None,
					permissions: None,
					put: None,
					requested: None,
					storage: None,
				};
				state.graph.lock().unwrap().update_object_local(update);
			}

			// Release waiting child requests after the graph has learned the parent edges.
			if let Some(completion) = node.completion {
				completion.send(()).ok();
			}

			// Mask the metadata with the permissions already proven by the graph.
			let send = node.send;
			if node.subject.is_none()
				&& send
				&& let Some(metadata) = output.metadata.take()
			{
				let permissions = state
					.graph
					.lock()
					.unwrap()
					.object_local_permissions(&node.id);
				output.metadata =
					tangram_server_object_common::mask_object_metadata_with_permissions(
						metadata,
						permissions,
					);
			}

			// Send the object.
			if send {
				let message = tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Object(
					tg::sync::PutNodeObjectMessage {
						permissions: node.subject.as_ref().and(match node.permissions {
							tg::authorization::permission::Set::Object(set) => Some(set),
							_ => None,
						}),
						subject: node.subject.clone(),
						id: node.id.clone(),
						bytes: output.bytes.clone(),
						metadata: output.metadata,
					},
				));
				state
					.sender
					.send(Ok(message))
					.await
					.map_err(|error| tg::error!(!error, "failed to send the put message"))?;
				if node.subject.is_none() {
					state
						.graph
						.lock()
						.unwrap()
						.update_object_remote_sent(&node.id);
				}
				state.remote_notify.notify_waiters();
			}

			// Enqueue the children.
			if node.descendants && node.eager {
				let mut children = BTreeSet::new();
				data.children(&mut children);
				for child in children {
					let child_node = crate::queue::ObjectNode {
						subject: None,
						descendants: true,
						eager: node.eager,
						id: child,
						kind: node.kind,
						parent: Some(node.id.clone().into()),
					};
					state.queue.enqueue_object(child_node)?;
				}
			}
			if node.descendants {
				state
					.graph
					.lock()
					.unwrap()
					.finish_object_remote_descendants(&node.id, node.eager);
			}
			state.queue.finish_node();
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
		nodes: &[ObjectNode],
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
							if graph.object_remote_available(&object.node) {
								return Ok(None);
							}
							graph.update_node_local_verified(
								&object.node.clone().into(),
								*permissions,
								output.storage,
							)?;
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
					let available =
						state.wait_remote(|graph| graph.object_remote_available(&object.node));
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
		nodes: Vec<ProcessNode>,
	) -> tg::Result<()> {
		// Get the processes.
		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.put.store.process", id = %node.id)
				.await;
		}
		let processes = { nodes.iter().map(|node| node.id.clone()).collect::<Vec<_>>() };
		let permissions = nodes
			.iter()
			.map(|node| node.permissions)
			.collect::<Vec<_>>();
		let outputs = self
			.sync_put_store_get_process_batch(
				session,
				state,
				&processes,
				&permissions,
				state.arg.metadata,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the processes"))?;

		// Handle the processes.
		for (node, output) in std::iter::zip(nodes, outputs) {
			if state
				.graph
				.lock()
				.unwrap()
				.process_remote_available(&node.id)
			{
				state.queue.finish_node();
				continue;
			}
			let Some(mut output) = output else {
				if node.send && !state.graph.lock().unwrap().process_remote_missing(&node.id) {
					state
						.graph
						.lock()
						.unwrap()
						.update_process_remote_missing(&node.id);
					state.remote_notify.notify_waiters();
					let message = tg::sync::PutMessage::Missing(tg::sync::PutMissingMessage {
						ancestors: Vec::new(),
						subject: None,
						selector: tg::Selector::Id(node.id.clone().into()),
					});
					state.sender.send(Ok(message)).await.ok();
				}
				if node.descendants {
					state
						.graph
						.lock()
						.unwrap()
						.finish_process_remote_descendants(&node.id, node.eager);
				}
				state.queue.finish_node();
				continue;
			};

			// Validate the process before waiting for all of its children.
			tangram_server_process_common::validate_process_data(&output.data)?;

			// Read the local children using the node permission already proven by the graph.
			let permission = tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node,
			);
			let indexed = if node.permissions.contains(permission)
				&& let Some(process) = session.server.index.try_get_process(&node.id).await?
			{
				session
					.server
					.components
					.process
					.try_get_process_children_from_index(session, &node.id, process.set.children)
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
					.try_get_process_children(&tg::Either::Right(node.id.clone()), arg)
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

			// Discover the permitted edges once for both scope checks and eager traversal.
			let goal = state
				.graph
				.lock()
				.unwrap()
				.remote_process_goal(&node.id.clone().into());
			let child_goal = Graph::process_availability_for_child(&goal);
			let mut objects = Vec::new();
			let children = if Graph::process_any_available(&child_goal) {
				all_children.as_slice()
			} else {
				&[]
			};
			let child_nodes = children
				.iter()
				.map(|child| tg::Id::from(child.process.node.clone()))
				.collect::<Vec<_>>();
			state.require_children(child_nodes.iter(), &child_goal)?;
			if goal.node_command_objects {
				objects.extend(
					output
						.data
						.command
						.objects()
						.into_iter()
						.map(|object| (object, crate::graph::ObjectKind::Command)),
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
				objects.extend(
					ids.into_iter()
						.map(|id| (id, crate::graph::ObjectKind::Error)),
				);
			}
			if goal.node_log_objects
				&& let Some(log) = &output.data.log
			{
				objects.push((log.clone().into(), crate::graph::ObjectKind::Log));
			}
			if goal.node_output_objects
				&& let Some(output) = &output.data.output
			{
				let mut ids = BTreeSet::new();
				output.children(&mut ids);
				objects.extend(
					ids.into_iter()
						.map(|id| (id, crate::graph::ObjectKind::Output)),
				);
			}
			if !state.arg.put.is_empty() {
				for id in child_nodes {
					state.include(id)?;
				}
				for (id, _) in &objects {
					state.include(id.clone().into())?;
				}
			}
			if node.descendants {
				let update = crate::graph::UpdateProcessLocalArg {
					children: Some(&all_children),
					data: Some(&output.data),
					id: &node.id,
					marked: None,
					metadata: None,
					permissions: None,
					requested: None,
					storage: None,
				};
				state.graph.lock().unwrap().update_process_local(update);
			}

			// Mask the metadata with the permissions already proven by the graph.
			let send = node.send;
			if send && let Some(metadata) = output.metadata.take() {
				let permissions = state
					.graph
					.lock()
					.unwrap()
					.process_local_permissions(&node.id);
				output.metadata =
					tangram_server_process_common::mask_process_metadata_with_permissions(
						&metadata,
						permissions,
					);
			}

			// Keep only the IDs needed to enqueue descendants after sending the process.
			let child_ids = if node.descendants && node.eager {
				children
					.iter()
					.map(|child| child.process.node.clone())
					.collect::<Vec<_>>()
			} else {
				Vec::new()
			};

			// Send the process.
			if send {
				let bytes = tangram_util::json::to_vec(&output.data)
					.map_err(|error| tg::error!(!error, "failed to serialize the process"))?;
				let message = tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Process(
					tg::sync::PutNodeProcessMessage {
						bytes: bytes.into(),
						children: Some(all_children),
						id: node.id.clone(),
						metadata: output.metadata,
					},
				));
				state
					.sender
					.send(Ok(message))
					.await
					.map_err(|error| tg::error!(!error, "failed to send the put message"))?;
				state
					.graph
					.lock()
					.unwrap()
					.update_process_remote_sent(&node.id);
				state.remote_notify.notify_waiters();
			}

			// Enqueue descendants after sending their parent.
			if node.descendants && node.eager {
				for id in child_ids {
					let child = crate::queue::ProcessNode {
						descendants: true,
						eager: true,
						id,
						parent: Some(node.id.clone()),
					};
					state.queue.enqueue_process(child)?;
				}
				for (id, kind) in objects {
					let child = crate::queue::ObjectNode {
						subject: None,
						descendants: true,
						eager: true,
						id,
						kind: Some(kind),
						parent: Some(node.id.clone().into()),
					};
					state.queue.enqueue_object(child)?;
				}
			}
			if node.descendants {
				state
					.graph
					.lock()
					.unwrap()
					.finish_process_remote_descendants(&node.id, node.eager);
			}
			state.queue.finish_node();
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
		metadata: bool,
	) -> tg::Result<Vec<Option<tg::process::get::Output>>> {
		let outputs = std::iter::zip(processes, permissions)
			.map(|(process, permissions)| {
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
							if graph.process_remote_available(process) {
								return Ok(None);
							}
							graph.update_node_local_verified(
								&process.clone().into(),
								*permissions,
								output.storage,
							)?;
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
							.try_get_process_regions(session, arg, *permissions)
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
							.try_get_process_remotes(session, arg, *permissions)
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
					let available =
						state.wait_remote(|graph| graph.process_remote_available(process));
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
