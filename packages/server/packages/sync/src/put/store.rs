use {
	crate::{Component, put::State},
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream::FuturesOrdered},
	std::{collections::BTreeSet, sync::Arc},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::{Session, location::await_first_found_of_local_regions_remotes_futures},
};

pub struct ObjectNode {
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::object::Id,
	pub kind: Option<crate::graph::ObjectKind>,
	pub permissions: tg::authorization::permission::Set,
	pub send: bool,
	pub tokens: tg::authorization::tokens::Entry,
}

pub struct ProcessNode {
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::process::Id,
	pub permissions: tg::authorization::permission::Set,
	pub send: bool,
	pub tokens: tg::authorization::tokens::Entry,
}

impl Component {
	#[tracing::instrument(err, level = "trace", name = "store", ret, skip_all)]
	pub(super) async fn sync_put_store(
		&self,
		session: &Session,
		state: Arc<State>,
		object_receiver: super::priority::Receiver<ObjectNode>,
		process_receiver: super::priority::Receiver<ProcessNode>,
	) -> tg::Result<()> {
		// Create the objects future.
		let object_batch_size = session.server.config.sync.put.store.object_batch_size;
		let object_batch_timeout = session.server.config.sync.put.store.object_batch_timeout;
		let object_concurrency = session.server.config.sync.put.store.object_concurrency;
		let objects_future = object_receiver
			.into_batch_stream(object_batch_size, object_batch_timeout)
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
		let processes_future = process_receiver
			.into_batch_stream(process_batch_size, process_batch_timeout)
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
					let mut tokens = graph.get_node_location_tokens(&node.id.clone().into());
					let local = tg::authorization::Tokens::with_local_entry(node.tokens.clone());
					tokens.inherit(&local);
					tg::Referent::with_node_and_tokens(node.id.clone(), tokens)
				})
				.collect::<Vec<_>>()
		};
		let permissions = nodes
			.iter()
			.map(|node| node.permissions)
			.collect::<Vec<_>>();
		let outputs = self
			.sync_put_store_get_object_batch(
				session,
				state,
				&objects,
				&permissions,
				state.arg.metadata,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the objects"))?;

		// Handle the objects.
		for (node, output) in std::iter::zip(nodes, outputs) {
			if state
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
				if node.send && !state.graph.lock().unwrap().object_remote_missing(&node.id) {
					state
						.graph
						.lock()
						.unwrap()
						.update_object_remote_missing(&node.id);
					state.remote_notify.notify_waiters();
					let message = tg::sync::PutMessage::Missing(tg::sync::PutMissingMessage {
						principal: None,
						selector: tg::Selector::Id(node.id.clone().into()),
						tokens: Vec::new(),
					});
					state.sender.send(Ok(message)).await.ok();
				}
				if node.descendants {
					state
						.graph
						.lock()
						.unwrap()
						.finish_object_remote_descendants(&node.id, node.eager);
				}
				state.queue.finish_node();
				continue;
			};

			// Deserialize the object and update the graph and push scope.
			let data = tg::object::Data::deserialize(node.id.kind(), output.bytes.clone())
				.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;
			if !state.arg.put.is_empty() {
				let mut children = BTreeSet::new();
				data.children(&mut children);
				state
					.put_scope
					.lock()
					.unwrap()
					.extend(children.into_iter().map(tg::Id::from));
			}
			if node.descendants {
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

			// Mask the metadata with the permissions already proven by the graph.
			let send = node.send
				&& state
					.put_sent
					.lock()
					.unwrap()
					.insert(node.id.clone().into());
			if send && let Some(metadata) = output.metadata.take() {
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
						bytes: output.bytes.clone(),
						id: node.id.clone(),
						metadata: output.metadata,
						principal: None,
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
					.update_object_remote_sent(&node.id);
				state.remote_notify.notify_waiters();
			} else if node.send && node.descendants && node.eager {
				// Wait for a concurrent high-priority worker to finish sending this parent before enqueuing children, so graph leaves never arrive before their branch.
				state
					.wait_remote(|graph| {
						graph.object_remote_sent(&node.id)
							|| graph.object_remote_available(&node.id)
							|| graph.object_remote_missing(&node.id)
					})
					.await;
			}

			// Enqueue the children.
			if node.descendants && node.eager {
				let mut children = BTreeSet::new();
				data.children(&mut children);
				for child in children {
					let priority = if state
						.high_priority
						.lock()
						.unwrap()
						.remove(&tg::Id::from(child.clone()))
					{
						tg::sync::Priority::High
					} else {
						tg::sync::Priority::Normal
					};
					let child_node = crate::queue::ObjectNode {
						descendants: true,
						eager: node.eager,
						id: child,
						kind: node.kind,
						local_tokens: node.tokens.clone(),
						parent: Some(node.id.clone().into()),
						principal: None,
						priority,
						remote_tokens: tg::authorization::tokens::Entry::default(),
					};
					state
						.queue
						.enqueue_object_with_priority(child_node, priority)?;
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
		objects: &[tg::Referent<tg::object::Id>],
		permissions: &[tg::authorization::permission::Set],
		metadata: bool,
	) -> tg::Result<Vec<Option<tg::object::get::Output>>> {
		let outputs = session
			.server
			.components
			.object
			.try_get_object_batch_local(session, objects, permissions, metadata)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the objects locally"))?;
		let outputs = std::iter::zip(std::iter::zip(objects, permissions), outputs)
			.map(|((object, permissions), output)| {
				async move {
					if let Some(output) = output {
						return Ok(Some(output));
					}

					// Wait for an incoming sync to supply the missing node.
					self.sync_put_pending(state, object.node.clone().into())
						.await?;
					let local_future = async {
						let required = tg::authorization::permission::Set::Object(
							tg::authorization::permission::object::Set::NODE,
						);
						let storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
						let args = [(object.clone(), required, Some(*permissions), storage)];
						let mut outputs = session
							.verify_batch_inner(
								args,
								None,
								state
									.arg
									.sync
									.as_ref()
									.and_then(tg::sync::Join::sync)
									.map(|sync| &sync.node),
							)
							.await?;
						let output = outputs.pop().unwrap();
						if !output.permissions.contains(required) {
							output.check_exhaustion()?;
							return Ok(None);
						}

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
								output.permissions,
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
					let regions_and_remotes_future = async {
						let (regions, remotes) =
							Self::sync_put_store_sources(session, state).await?;
						if let Some(output) = session
							.server
							.components
							.object
							.try_get_object_regions(
								session,
								&object.node,
								regions,
								metadata,
								false,
								&object.options.tokens,
							)
							.await
							.map_err(|error| {
								tg::error!(!error, id = %object.node, "failed to get the object from another region")
							})?
						{
							return Ok(Some(output));
						}
						session
							.server
							.components
							.object
							.try_get_object_remotes(
								session,
								&object.node,
								remotes,
								metadata,
								false,
								&object.options.tokens,
							)
							.await
							.map_err(
								|error| tg::error!(!error, id = %object.node, "failed to get the object from a remote"),
							)
					};
					let future = await_first_found_of_local_regions_remotes_futures(
						local_future,
						regions_and_remotes_future,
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
		let processes = {
			let graph = state.graph.lock().unwrap();
			nodes
				.iter()
				.map(|node| {
					let mut tokens = graph.get_node_location_tokens(&node.id.clone().into());
					let local = tg::authorization::Tokens::with_local_entry(node.tokens.clone());
					tokens.inherit(&local);
					tg::Referent::with_node_and_tokens(node.id.clone(), tokens)
				})
				.collect::<Vec<_>>()
		};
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
						principal: None,
						selector: tg::Selector::Id(node.id.clone().into()),
						tokens: Vec::new(),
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
			if node.permissions.contains(permission)
				&& let Some(process) = session.server.index.try_get_process(&node.id).await?
			{
				session
					.server
					.components
					.process
					.set_process_children_from_index(
						session,
						&node.id,
						process.set.children,
						&mut output.data,
					)
					.await?;
			}

			// Load any children that are not stored locally.
			if output.data.children.is_none() {
				let mut tokens = state
					.graph
					.lock()
					.unwrap()
					.get_node_location_tokens(&node.id.clone().into());
				let local = tg::authorization::Tokens::with_local_entry(node.tokens.clone());
				tokens.inherit(&local);
				let arg = tg::process::children::get::Arg {
					location: output.location.clone().map(Into::into),
					tokens,
					..Default::default()
				};
				let children = session
					.try_get_process_children(&node.id, arg)
					.await?
					.ok_or_else(
						|| tg::error!(process = %node.id, "failed to get the process children"),
					)?
					.map_ok(|chunk| futures::stream::iter(chunk.data).map(Ok::<_, tg::Error>))
					.try_flatten()
					.try_collect()
					.await?;
				output.data.children = Some(children);
			}
			tangram_server_process_common::validate_process_data(&output.data)?;

			// Update the push scope (respecting the configured process aspects) and the graph.
			if !state.arg.put.is_empty() {
				let mut scope = state.put_scope.lock().unwrap();
				if state.arg.process_children
					&& let Some(children) = &output.data.children
				{
					scope.extend(
						children
							.iter()
							.map(|child| tg::Id::from(child.process.node.clone())),
					);
				}
				if state.arg.process_command_objects {
					scope.extend(
						output
							.data
							.command
							.objects()
							.into_iter()
							.map(|object| tg::Id::from(object.node)),
					);
				}
				if state.arg.process_error_objects
					&& let Some(error) = &output.data.error
				{
					match &error.node {
						tg::Either::Left(error) => {
							let mut objects = BTreeSet::new();
							error.children(&mut objects);
							scope.extend(objects.into_iter().map(tg::Id::from));
						},
						tg::Either::Right(id) => {
							scope.insert(tg::Id::from(id.clone()));
						},
					}
				}
				if state.arg.process_log_objects
					&& let Some(log) = &output.data.log
				{
					scope.insert(tg::Id::from(log.node.clone()));
				}
				if state.arg.process_output_objects
					&& let Some(output) = &output.data.output
				{
					let mut objects = BTreeSet::new();
					output.node.children(&mut objects);
					scope.extend(objects.into_iter().map(tg::Id::from));
				}
			}
			if node.descendants {
				let update = crate::graph::UpdateProcessLocalArg {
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
			let send = node.send
				&& state
					.put_sent
					.lock()
					.unwrap()
					.insert(node.id.clone().into());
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

			// Send the process.
			if send {
				let bytes = serde_json::to_string(&output.data)
					.map_err(|error| tg::error!(!error, "failed to serialize the process"))?;
				let message = tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Process(
					tg::sync::PutNodeProcessMessage {
						bytes: bytes.into(),
						id: node.id.clone(),
						metadata: output.metadata,
						principal: None,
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
			} else if node.send && node.descendants && node.eager {
				state
					.wait_remote(|graph| {
						graph.process_remote_sent(&node.id)
							|| graph.process_remote_available(&node.id)
							|| graph.process_remote_missing(&node.id)
					})
					.await;
			}

			// Enqueue the children.
			if node.descendants && state.arg.process_children && node.eager {
				let children = output
					.data
					.children
					.as_ref()
					.ok_or_else(|| tg::error!("expected the children to be set"))?;
				for child in children {
					let id = child.process.node.clone();
					let priority = if state
						.high_priority
						.lock()
						.unwrap()
						.remove(&tg::Id::from(id.clone()))
					{
						tg::sync::Priority::High
					} else {
						tg::sync::Priority::Normal
					};
					let child_node = crate::queue::ProcessNode {
						availability: None,
						descendants: true,
						eager: node.eager,
						id,
						local_tokens: node.tokens.clone(),
						parent: Some(node.id.clone()),
						principal: None,
						priority: tg::sync::Priority::Normal,
						remote_tokens: tg::authorization::tokens::Entry::default(),
					};
					state
						.queue
						.enqueue_process_with_priority(child_node, priority)?;
				}
			}

			// Enqueue the command.
			if node.descendants && node.eager && state.arg.process_command_objects {
				for command in output.data.command.objects() {
					let priority = if state
						.high_priority
						.lock()
						.unwrap()
						.remove(&tg::Id::from(command.node.clone()))
					{
						tg::sync::Priority::High
					} else {
						tg::sync::Priority::Normal
					};
					let child_node = crate::queue::ObjectNode {
						descendants: true,
						eager: node.eager,
						id: command.node,
						kind: Some(crate::graph::ObjectKind::Command),
						local_tokens: node.tokens.clone(),
						parent: Some(node.id.clone().into()),
						principal: None,
						priority: tg::sync::Priority::Normal,
						remote_tokens: tg::authorization::tokens::Entry::default(),
					};
					state
						.queue
						.enqueue_object_with_priority(child_node, priority)?;
				}
			}

			// Enqueue the error.
			if node.descendants
				&& node.eager
				&& state.arg.process_error_objects
				&& let Some(error) = &output.data.error
			{
				match &error.node {
					tg::Either::Left(data) => {
						let mut children = BTreeSet::new();
						data.children(&mut children);
						for child in children {
							let priority = if state
								.high_priority
								.lock()
								.unwrap()
								.remove(&tg::Id::from(child.clone()))
							{
								tg::sync::Priority::High
							} else {
								tg::sync::Priority::Normal
							};
							let child_node = crate::queue::ObjectNode {
								descendants: true,
								eager: node.eager,
								id: child,
								kind: Some(crate::graph::ObjectKind::Error),
								local_tokens: node.tokens.clone(),
								parent: Some(node.id.clone().into()),
								principal: None,
								priority,
								remote_tokens: tg::authorization::tokens::Entry::default(),
							};
							state
								.queue
								.enqueue_object_with_priority(child_node, priority)?;
						}
					},
					tg::Either::Right(id) => {
						let id = tg::object::Id::from(id.clone());
						let priority = if state
							.high_priority
							.lock()
							.unwrap()
							.remove(&tg::Id::from(id.clone()))
						{
							tg::sync::Priority::High
						} else {
							tg::sync::Priority::Normal
						};
						let child_node = crate::queue::ObjectNode {
							descendants: true,
							eager: node.eager,
							id,
							kind: Some(crate::graph::ObjectKind::Error),
							local_tokens: node.tokens.clone(),
							parent: Some(node.id.clone().into()),
							principal: None,
							priority: tg::sync::Priority::Normal,
							remote_tokens: tg::authorization::tokens::Entry::default(),
						};
						state
							.queue
							.enqueue_object_with_priority(child_node, priority)?;
					},
				}
			}

			// Enqueue the log.
			if node.descendants
				&& node.eager
				&& state.arg.process_log_objects
				&& let Some(log) = output.data.log.clone()
			{
				let id = tg::object::Id::from(log.node);
				let priority = if state
					.high_priority
					.lock()
					.unwrap()
					.remove(&tg::Id::from(id.clone()))
				{
					tg::sync::Priority::High
				} else {
					tg::sync::Priority::Normal
				};
				let child_node = crate::queue::ObjectNode {
					descendants: true,
					eager: node.eager,
					id,
					kind: Some(crate::graph::ObjectKind::Log),
					local_tokens: node.tokens.clone(),
					parent: Some(node.id.clone().into()),
					principal: None,
					priority: tg::sync::Priority::Normal,
					remote_tokens: tg::authorization::tokens::Entry::default(),
				};
				state
					.queue
					.enqueue_object_with_priority(child_node, priority)?;
			}

			// Enqueue the outputs.
			if node.descendants
				&& node.eager
				&& state.arg.process_output_objects
				&& let Some(output) = &output.data.output
			{
				let mut children = BTreeSet::new();
				output.node.children(&mut children);
				for child in children {
					let priority = if state
						.high_priority
						.lock()
						.unwrap()
						.remove(&tg::Id::from(child.clone()))
					{
						tg::sync::Priority::High
					} else {
						tg::sync::Priority::Normal
					};
					let child_node = crate::queue::ObjectNode {
						descendants: true,
						eager: node.eager,
						id: child,
						kind: Some(crate::graph::ObjectKind::Output),
						local_tokens: node.tokens.clone(),
						parent: Some(node.id.clone().into()),
						principal: None,
						priority,
						remote_tokens: tg::authorization::tokens::Entry::default(),
					};
					state
						.queue
						.enqueue_object_with_priority(child_node, priority)?;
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
		processes: &[tg::Referent<tg::process::Id>],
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
							&process.node,
							*permissions,
							metadata,
						)
						.await?
					{
						return Ok(Some(output));
					}
					self.sync_put_pending(state, process.node.clone().into())
						.await?;
					let local_future = async {
						let required = tg::authorization::permission::Set::Process(
							tg::authorization::permission::process::Set::NODE,
						);
						let storage = tg::storage::Set::Process(tg::process::storage::Set::NODE);
						let args = [(process.clone(), required, Some(*permissions), storage)];
						let mut outputs = session
							.verify_batch_inner(
								args,
								None,
								state
									.arg
									.sync
									.as_ref()
									.and_then(tg::sync::Join::sync)
									.map(|sync| &sync.node),
							)
							.await?;
						let output = outputs.pop().unwrap();
						if !output.permissions.contains(required) {
							output.check_exhaustion()?;
							return Ok(None);
						}

						// The destination can supply the node if local sync discovery exhausts.
						if output.outcome != tangram_server_core::authorization::Outcome::Satisfied
						{
							return Ok(None);
						}
						{
							let mut graph = state.graph.lock().unwrap();
							if graph.process_remote_available(&process.node) {
								return Ok(None);
							}
							graph.update_node_local_verified(
								&process.node.clone().into(),
								output.permissions,
								output.storage,
							)?;
						}
						session
							.server
							.components
							.process
							.try_get_process_local_with_permissions(
								session,
								&process.node,
								*permissions,
								metadata,
							)
							.await
					};
					let regions_and_remotes_future = async {
						let (regions, remotes) =
							Self::sync_put_store_sources(session, state).await?;
						let arg = tangram_server_core::process::TryGetProcessRegionsArg {
							availability: false,
							id: &process.node,
							metadata,
							regions,
							tokens: &process.options.tokens,
						};
						if let Some(output) = session
							.server
							.components
							.process
							.try_get_process_regions(session, arg)
							.await
							.map_err(|error| {
								tg::error!(!error, id = %process.node, "failed to get the process from another region")
							})?
						{
							return Ok(Some(output));
						}
						let arg = tangram_server_core::process::TryGetProcessRemotesArg {
							availability: false,
							id: &process.node,
							metadata,
							remotes,
							tokens: &process.options.tokens,
						};
						session
							.server
							.components
							.process
							.try_get_process_remotes(session, arg)
							.await
							.map_err(
								|error| tg::error!(!error, id = %process.node, "failed to get the process from a remote"),
							)
					};
					let future = await_first_found_of_local_regions_remotes_futures(
						local_future,
						regions_and_remotes_future,
					);
					let available =
						state.wait_remote(|graph| graph.process_remote_available(&process.node));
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
