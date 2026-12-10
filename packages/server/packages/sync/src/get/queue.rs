use {
	crate::{
		Component,
		get::{Requester, State},
		graph::{Graph, Requested, UpdateObjectLocalArg, UpdateProcessLocalArg},
		progress::Progress,
		queue::{DatabaseNode, ObjectNode, ProcessNode, SandboxNode},
	},
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _},
	std::{
		collections::{BTreeMap, BTreeSet},
		sync::Arc,
	},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

pub(super) struct SyncGetQueueArg {
	pub(super) checkout_sender: tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
	pub(super) queue_database_receiver: async_channel::Receiver<DatabaseNode>,
	pub(super) queue_object_receiver: async_channel::Receiver<ObjectNode>,
	pub(super) queue_process_receiver: async_channel::Receiver<ProcessNode>,
	pub(super) queue_sandbox_receiver: async_channel::Receiver<SandboxNode>,
	pub(super) state: Arc<State>,
}

impl Component {
	pub(super) async fn sync_get_queue(
		&self,
		session: &Session,
		arg: SyncGetQueueArg,
	) -> tg::Result<()> {
		let SyncGetQueueArg {
			checkout_sender,
			queue_database_receiver,
			queue_object_receiver,
			queue_process_receiver,
			queue_sandbox_receiver,
			state,
		} = arg;

		// Create the database future.
		let database_future = queue_database_receiver.map(Ok).try_for_each(|node| {
			let state = state.clone();
			async move {
				Self::sync_get_queue_node(
					&state,
					node.eager,
					node.id,
					node.local_tokens,
					node.remote_tokens,
				)
				.await
			}
		});

		// Create the objects future.
		let object_batch_size = session.server.config.sync.get.queue.object_batch_size;
		let object_batch_timeout = session.server.config.sync.get.queue.object_batch_timeout;
		let object_concurrency = session.server.config.sync.get.queue.object_concurrency;
		let objects_future = tokio_stream::StreamExt::chunks_timeout(
			queue_object_receiver,
			object_batch_size,
			object_batch_timeout,
		)
		.map(Ok)
		.try_for_each_concurrent(object_concurrency, |nodes| {
			let checkout_sender = checkout_sender.clone();
			let component = self.clone();
			let session = session.clone();
			let state = state.clone();
			async move {
				component
					.sync_get_queue_object_batch(&session, &state, &checkout_sender, nodes)
					.await
			}
		});

		// Create the processes future.
		let process_batch_size = session.server.config.sync.get.queue.process_batch_size;
		let process_batch_timeout = session.server.config.sync.get.queue.process_batch_timeout;
		let process_concurrency = session.server.config.sync.get.queue.process_concurrency;
		let processes_future = tokio_stream::StreamExt::chunks_timeout(
			queue_process_receiver,
			process_batch_size,
			process_batch_timeout,
		)
		.map(Ok)
		.try_for_each_concurrent(process_concurrency, |nodes| {
			let component = self.clone();
			let session = session.clone();
			let state = state.clone();
			async move {
				component
					.sync_get_queue_process_batch(&session, &state, nodes)
					.boxed()
					.await
			}
		});

		// Create the sandboxes future.
		let sandboxes_future = queue_sandbox_receiver.map(Ok).try_for_each(|node| {
			let state = state.clone();
			async move {
				let id = node.id.into();
				Self::sync_get_queue_node(
					&state,
					node.eager,
					id,
					node.local_tokens,
					node.remote_tokens,
				)
				.await
			}
		});

		// Join the futures.
		futures::try_join!(
			database_future,
			objects_future,
			processes_future,
			sandboxes_future
		)?;

		// Send the get end message.
		Self::sync_get_pending_available(&state).await?;
		state.get_sender.lock().unwrap().take();
		state
			.sender
			.send(Ok(tg::sync::GetMessage::End))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the get end message"))?;

		Ok(())
	}

	async fn sync_get_queue_node(
		state: &State,
		eager: bool,
		id: tg::Id,
		local_tokens: tg::authorization::tokens::Entry,
		remote_tokens: tg::authorization::tokens::Entry,
	) -> tg::Result<()> {
		let requested = state.graph.lock().unwrap().update_node_local_requested(
			&id,
			&local_tokens,
			&remote_tokens,
		);
		if !requested {
			return Ok(());
		}
		let selector = tg::Selector::Id(id);
		let message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
			descendants: true,
			eager,
			principal: None,
			priority: tg::sync::Priority::Normal,
			selector,
			stored: false,
			tokens: tg::authorization::Tokens::with_local_entry(remote_tokens),
		});
		state
			.sender
			.send(Ok(message))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the message"))?;

		Ok(())
	}

	async fn sync_get_queue_object_batch(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		nodes: Vec<ObjectNode>,
	) -> tg::Result<()> {
		if state.runner.is_some() {
			return self
				.sync_get_queue_runner_object_batch(session, state, nodes)
				.await;
		}

		// Store the provided tokens.
		{
			let mut graph = state.graph.lock().unwrap();
			for node in &nodes {
				graph.update_object_tokens(&node.id, &node.local_tokens, &node.remote_tokens);
			}
		}

		// Get the ids.
		let ids = nodes.iter().map(|node| node.id.clone()).collect::<Vec<_>>();

		// Authorize and touch the objects, then get their storage and metadata.
		let (outputs, permissions) = self
			.sync_get_touch_authorized_objects(session, &state.graph, &state.id, &ids)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch the objects"))?;

		// Handle each node and output.
		for ((node, output), permissions) in
			std::iter::zip(std::iter::zip(nodes, outputs), permissions)
		{
			match output {
				// If the object is absent, then send a get node message.
				None => {
					// Determine if the object has been requested.
					let requested = {
						let mut graph = state.graph.lock().unwrap();
						let requested = graph.get_object_requested(&node.id);
						if requested.is_some() {
							true
						} else {
							let requested = Requested { eager: node.eager };
							let arg = UpdateObjectLocalArg {
								data: None,
								id: &node.id,
								marked: None,
								metadata: None,
								permissions: None,
								put: None,
								requested: Some(requested),
								storage: None,
							};
							graph.update_object_local(arg);
							false
						}
					};
					if requested {
						continue;
					}
					let message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
						descendants: true,
						eager: node.eager,
						principal: None,
						priority: tg::sync::Priority::Normal,
						selector: tg::Selector::Id(node.id.clone().into()),
						stored: false,
						tokens: tg::authorization::Tokens::with_local_entry(node.remote_tokens),
					});
					state
						.sender
						.send(Ok(message))
						.await
						.map_err(|error| tg::error!(!error, "failed to send the message"))?;
				},

				Some(object) => {
					let storage = object.storage;
					let metadata = object.metadata;

					// Update the graph with the storage and metadata.
					let arg = UpdateObjectLocalArg {
						data: None,
						id: &node.id,
						marked: None,
						metadata: Some(metadata.clone()),
						permissions,
						put: None,
						requested: None,
						storage: Some(storage),
					};
					state.graph.lock().unwrap().update_object_local(arg);
					let availability = state
						.graph
						.lock()
						.unwrap()
						.get_object_local_availability(&node.id);

					if availability.subtree {
						if Self::sync_get_checkout_pointers_enabled(session, false) {
							self.sync_get_queue_checkout_object(
								session,
								state,
								checkout_sender,
								node.id.clone(),
							)
							.await?;
						}

						// Send the object's availability.
						let message =
							tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(
								tg::sync::GetAvailableObjectMessage {
									id: node.id.clone(),
								},
							));
						state
							.sender
							.send(Ok(message))
							.await
							.map_err(|error| tg::error!(!error, "failed to send the message"))?;

						// Increment the progress.
						let objects = metadata.subtree.count.unwrap_or(1);
						let bytes = metadata.subtree.size.unwrap_or(metadata.node.size);
						state.progress.increment_skipped(0, objects, bytes);
					} else {
						// If the subtree is unavailable, then enqueue the children.
						let bytes = session
							.server
							.components
							.object
							.try_get_object_local_with_server(&session.server, &node.id, false)
							.await
							.map_err(|error| tg::error!(!error, "failed to get the object"))?
							.ok_or_else(|| tg::error!("expected the object to exist"))?
							.bytes;
						let data = tg::object::Data::deserialize(node.id.kind(), bytes).map_err(
							|error| tg::error!(!error, "failed to deserialize the object"),
						)?;

						// Update the graph with data.
						let arg = UpdateObjectLocalArg {
							data: Some(&data),
							id: &node.id,
							marked: None,
							metadata: None,
							permissions: None,
							put: None,
							requested: None,
							storage: None,
						};
						{
							let mut graph = state.graph.lock().unwrap();
							graph.update_object_local(arg);
							graph.update_checkout_object(&node.id, &data)?;
						}
						if Self::sync_get_checkout_pointers_enabled(session, false)
							&& matches!(data, tg::object::Data::Blob(_))
						{
							let id = node.id.unwrap_blob_ref().clone();
							let node = super::checkout::ObjectNode {
								bytes: None,
								id,
								metadata: Some(metadata.clone()),
							};
							checkout_sender.send(node).await.map_err(|_| {
								tg::error!("failed to send the blob to the checkout task")
							})?;
						}

						Self::sync_get_enqueue_object_children(
							state,
							&node.id,
							&data,
							node.kind,
							&node.local_tokens,
							&node.remote_tokens,
						);

						// Increment the progress.
						state.progress.increment_skipped(0, 1, metadata.node.size);
					}
				},
			}
		}

		let end = state.graph.lock().unwrap().end_local();
		if end {
			state.queue.close();
		}

		Ok(())
	}

	async fn sync_get_queue_runner_object_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ObjectNode>,
	) -> tg::Result<()> {
		// Group unresolved nodes by principal so authorization and index touches are batched per principal.
		let mut by_principal = BTreeMap::<tg::Principal, Vec<ObjectNode>>::new();
		for node in nodes {
			let principal = node
				.principal
				.clone()
				.unwrap_or_else(|| session.context.principal.clone());
			let subject = Graph::principal_subject(&principal);
			let required = tg::object::Availability {
				subtree: node.descendants,
			};

			// Check if the graph already proves this object's availability for this principal, or via a verified same-sync token naming another principal in this graph, or already has its bytes and children when this principal already proved the node.
			let (available, marked_children) = {
				let mut graph = state.graph.lock().unwrap();
				Self::sync_get_try_verify_same_sync_object_tokens(
					session,
					state,
					&mut graph,
					&node.id,
					&principal,
					&node.local_tokens,
				);
				if graph.is_object_available_for_subject(&node.id, subject.as_ref(), &required) {
					(true, None)
				} else if graph.node_local_received_for_principal(
					&tg::Id::from(node.id.clone()),
					Some(&principal),
				) && let Some(children) = graph.object_marked_with_children(&node.id)
				{
					if required.subtree {
						(false, Some(children))
					} else {
						(false, None)
					}
				} else {
					(false, None)
				}
			};
			if available {
				if required.subtree {
					let message =
						tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(
							tg::sync::GetAvailableObjectMessage { id: node.id },
						));
					state
						.sender
						.send(Ok(message))
						.await
						.map_err(|error| tg::error!(!error, "failed to send the message"))?;
				}
				state.flush_notify.notify_one();
				continue;
			}
			if let Some(children) = marked_children {
				for child in children {
					let child_node = ObjectNode {
						descendants: true,
						eager: false,
						id: child,
						kind: None,
						local_tokens: node.local_tokens.clone(),
						parent: Some(node.id.clone().into()),
						principal: Some(principal.clone()),
						priority: node.priority,
						remote_tokens: node.remote_tokens.clone(),
					};
					state.queue.enqueue_object(child_node);
				}
				continue;
			}
			by_principal.entry(principal).or_default().push(node);
		}

		// Authorize and touch each principal's batch against the index.
		let mut requested_permissions = tg::authorization::permission::object::Set::empty();
		requested_permissions.insert(tg::authorization::permission::object::Set::NODE);
		requested_permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
		let requested_set = tg::authorization::permission::Set::Object(requested_permissions);
		let required_set = tg::authorization::permission::Set::from_permission(
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			),
		);
		for (principal, group) in by_principal {
			let subject = Graph::principal_subject(&principal);
			let mut context = session.context.clone();
			context.principal = principal.clone();
			let root_session = session.server.session(&context);
			let resources = group
				.iter()
				.map(|node| {
					let tokens =
						tg::authorization::Tokens::with_local_entry(node.local_tokens.clone());
					let resource =
						tg::Referent::with_node_and_tokens(tg::Id::from(node.id.clone()), tokens);
					(resource, requested_set)
				})
				.collect::<Vec<_>>();
			let auth_outputs = root_session
				.authorize_batch_with_required_without_search(
					resources,
					required_set,
					Some(&state.id),
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to authorize the sync objects"))?;
			let mut authorized_indices = Vec::new();
			let mut authorized_ids = Vec::new();
			let mut authorized_permissions = Vec::new();
			for (index, (node, output)) in group.iter().zip(auth_outputs).enumerate() {
				if output.permissions.contains(required_set) {
					authorized_indices.push(index);
					authorized_ids.push(node.id.clone());
					authorized_permissions.push(output.permissions);
				}
			}
			let mut touched_by_index = vec![None; group.len()];
			if !authorized_ids.is_empty() {
				let touched = session
					.server
					.components
					.object
					.touch_authorized_objects(
						&root_session,
						&authorized_ids,
						&authorized_permissions,
					)
					.await?;
				for ((index, permissions), object) in authorized_indices
					.into_iter()
					.zip(authorized_permissions)
					.zip(touched)
				{
					if let Some(object) = object {
						touched_by_index[index] = Some((object, permissions));
					}
				}
			}

			for (node, object) in group.into_iter().zip(touched_by_index) {
				let required = tg::object::Availability {
					subtree: node.descendants,
				};
				match object {
					None => {
						let id = tg::Id::from(node.id.clone());
						let availability = tg::Availability::Object(required.clone());
						let already_stored = {
							let graph = state.graph.lock().unwrap();
							graph.node_stored(&id) || graph.node_received(&id)
						};
						let send_stored = Self::sync_get_register_runner_requester(
							session,
							state,
							&id,
							availability,
							&node.local_tokens,
							&principal,
							node.priority,
							already_stored,
						);
						if let Some(stored) = send_stored {
							let message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
								descendants: node.descendants,
								eager: false,
								principal: Some(principal.clone()),
								priority: node.priority,
								selector: tg::Selector::Id(id),
								stored,
								tokens: tg::authorization::Tokens::with_local_entry(
									node.remote_tokens,
								),
							});
							state.sender.send(Ok(message)).await.map_err(|error| {
								tg::error!(!error, "failed to send the message")
							})?;
						}
					},
					Some((object, permissions)) => {
						let storage = object.storage;
						let metadata = object.metadata;
						let available = {
							let mut graph = state.graph.lock().unwrap();
							let arg = UpdateObjectLocalArg {
								data: None,
								id: &node.id,
								marked: None,
								metadata: Some(metadata.clone()),
								permissions: None,
								put: None,
								requested: None,
								storage: Some(storage),
							};
							graph.update_object_local(arg);
							if let (
								Some(subject),
								tg::authorization::permission::Set::Object(object_permissions),
							) = (&subject, permissions)
							{
								graph.update_object_subject_permissions(
									&node.id,
									subject,
									object_permissions,
								);
							}
							graph.is_object_available_for_subject(
								&node.id,
								subject.as_ref(),
								&required,
							)
						};
						if available {
							if required.subtree {
								let message = tg::sync::GetMessage::Available(
									tg::sync::GetAvailableMessage::Object(
										tg::sync::GetAvailableObjectMessage {
											id: node.id.clone(),
										},
									),
								);
								state.sender.send(Ok(message)).await.map_err(|error| {
									tg::error!(!error, "failed to send the message")
								})?;
							}
							let objects = if required.subtree {
								metadata.subtree.count.unwrap_or(1)
							} else {
								1
							};
							let bytes = if required.subtree {
								metadata.subtree.size.unwrap_or(metadata.node.size)
							} else {
								metadata.node.size
							};
							state.progress.increment_skipped(0, objects, bytes);
							state.flush_notify.notify_one();
						} else if required.subtree {
							let bytes = session
								.server
								.components
								.object
								.try_get_object_local_with_server(&session.server, &node.id, false)
								.await
								.map_err(|error| tg::error!(!error, "failed to get the object"))?
								.ok_or_else(|| tg::error!("expected the object to exist"))?
								.bytes;
							let data = tg::object::Data::deserialize(node.id.kind(), bytes)
								.map_err(|error| {
									tg::error!(!error, "failed to deserialize the object")
								})?;
							let arg = UpdateObjectLocalArg {
								data: Some(&data),
								id: &node.id,
								marked: None,
								metadata: None,
								permissions: None,
								put: None,
								requested: None,
								storage: None,
							};
							state.graph.lock().unwrap().update_object_local(arg);
							Self::sync_get_enqueue_object_children_with_principal(
								state,
								&node.id,
								&data,
								None,
								&node.local_tokens,
								&node.remote_tokens,
								Some(&principal),
								node.priority,
							);
						}
					},
				}
			}
		}

		Ok(())
	}

	pub(super) async fn sync_get_queue_checkout_object(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		id: tg::object::Id,
	) -> tg::Result<()> {
		let mut stack = vec![id];
		let batch_size = session.server.config.sync.get.queue.checkout_batch_size;
		while !stack.is_empty() {
			let mut ids = Vec::with_capacity(batch_size);
			while ids.len() < batch_size
				&& let Some(id) = stack.pop()
			{
				let queued = state.graph.lock().unwrap().queue_checkout_object(&id);
				if queued {
					ids.push(id);
				}
			}
			let (blobs, objects): (Vec<_>, Vec<_>) = ids
				.into_iter()
				.partition(|id| id.kind() == tg::object::Kind::Blob);
			for id in blobs {
				let node = super::checkout::ObjectNode {
					bytes: None,
					id: id.unwrap_blob_ref().clone(),
					metadata: None,
				};
				checkout_sender
					.send(node)
					.await
					.map_err(|_| tg::error!("failed to send the blob to the checkout task"))?;
			}
			if objects.is_empty() {
				continue;
			}
			let outputs = session
				.server
				.components
				.object
				.try_get_object_batch_local_with_server(&session.server, &objects, false)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the existing objects"))?;
			for (id, output) in std::iter::zip(objects, outputs) {
				let Some(output) = output else {
					state.graph.lock().unwrap().unqueue_checkout_object(&id);
					continue;
				};
				let bytes = output.bytes;
				let data = tg::object::Data::deserialize(id.kind(), bytes).map_err(|error| {
					tg::error!(!error, "failed to deserialize the existing object")
				})?;
				let arg = UpdateObjectLocalArg {
					data: Some(&data),
					id: &id,
					marked: None,
					metadata: None,
					permissions: None,
					put: None,
					requested: None,
					storage: None,
				};
				{
					let mut graph = state.graph.lock().unwrap();
					graph.update_object_local(arg);
					graph.update_checkout_object(&id, &data)?;
				}
				let mut children = BTreeSet::new();
				data.children(&mut children);
				stack.extend(children);
			}
		}

		Ok(())
	}

	async fn sync_get_queue_process_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ProcessNode>,
	) -> tg::Result<()> {
		if state.runner.is_some() {
			return self
				.sync_get_queue_runner_process_batch(session, state, nodes)
				.await;
		}

		// Store the provided tokens.
		{
			let mut graph = state.graph.lock().unwrap();
			for node in &nodes {
				graph.update_process_tokens(&node.id, &node.local_tokens, &node.remote_tokens);
			}
		}

		// Get the ids.
		let ids = nodes.iter().map(|node| node.id.clone()).collect::<Vec<_>>();

		// Authorize and touch the processes, then get their storage and metadata.
		let arg = super::SyncGetTouchAuthorizedProcessesArg {
			graph: &state.graph,
			ids: &ids,
			sync: &state.id,
			sync_arg: &state.arg,
		};
		let (outputs, permissions) = self
			.sync_get_touch_authorized_processes(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch the processes"))?;

		// Handle each node and output.
		for ((node, output), permissions) in
			std::iter::zip(std::iter::zip(nodes, outputs), permissions)
		{
			match &output {
				// If the process is absent, then send a get node message.
				None => {
					// Determine if the object has been requested.
					let requested = {
						let mut graph = state.graph.lock().unwrap();
						let requested = graph.get_process_requested(&node.id);
						if requested.is_some() {
							true
						} else {
							let requested = Requested { eager: node.eager };
							let arg = UpdateProcessLocalArg {
								data: None,
								id: &node.id,
								marked: None,
								metadata: None,
								permissions: None,
								requested: Some(requested),
								storage: None,
							};
							graph.update_process_local(arg);
							false
						}
					};
					if requested {
						continue;
					}
					let message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
						descendants: true,
						eager: node.eager,
						principal: None,
						priority: tg::sync::Priority::Normal,
						selector: tg::Selector::Id(node.id.clone().into()),
						stored: false,
						tokens: tg::authorization::Tokens::with_local_entry(node.remote_tokens),
					});
					state
						.sender
						.send(Ok(message))
						.await
						.map_err(|error| tg::error!(!error, "failed to send the message"))?;
				},

				// If the process is present, enqueue its dependencies and send its availability.
				Some(process) => {
					let storage = &process.storage;
					let metadata = &process.metadata;
					// Get the process.
					let mut data = session
						.server
						.components
						.process
						.get_process_local(session, &node.id, false)
						.await
						.map_err(|error| tg::error!(!error, "failed to get the process"))?
						.data;
					if state.arg.process_children {
						session
							.server
							.components
							.process
							.set_process_children_from_index(
								session,
								&node.id,
								process.set.children,
								&mut data,
							)
							.await?;
					}

					// Update the graph with the storage, metadata, and data.
					let availability = {
						let mut graph = state.graph.lock().unwrap();
						let arg = UpdateProcessLocalArg {
							data: Some(&data),
							id: &node.id,
							marked: None,
							metadata: Some(metadata.clone()),
							permissions,
							requested: None,
							storage: Some(*storage),
						};
						graph.update_process_local(arg);
						graph.get_process_local_availability(&node.id)
					};

					// Enqueue the children as necessary.
					Self::sync_get_enqueue_process_children(
						state,
						&node.id,
						&data,
						Some(&availability),
						&node.local_tokens,
						&node.remote_tokens,
					);

					// Increment the progress.
					Self::sync_get_increment_skipped_process(state, &availability, metadata);

					// Send the available portions of the process.
					if Graph::process_any_available(&availability) {
						let message = tg::sync::GetMessage::Available(
							tg::sync::GetAvailableMessage::Process(
								tg::sync::GetAvailableProcessMessage {
									id: node.id.clone(),
									node_command_available: availability.node_command_objects,
									node_error_available: availability.node_error_objects,
									node_log_available: availability.node_log_objects,
									node_output_available: availability.node_output_objects,
									subtree_available: availability.subtree,
									subtree_command_available: availability.subtree_command_objects,
									subtree_error_available: availability.subtree_error_objects,
									subtree_log_available: availability.subtree_log_objects,
									subtree_output_available: availability.subtree_output_objects,
								},
							),
						);
						state.sender.send(Ok(message)).await.map_err(|error| {
							tg::error!(!error, "failed to send the available message")
						})?;
					}
				},
			}
		}

		let end = state.graph.lock().unwrap().end_local();
		if end {
			state.queue.close();
		}

		Ok(())
	}

	async fn sync_get_queue_runner_process_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ProcessNode>,
	) -> tg::Result<()> {
		// Group unresolved nodes by principal so authorization and index touches are batched per principal.
		let mut by_principal = BTreeMap::<tg::Principal, Vec<ProcessNode>>::new();
		for node in nodes {
			let principal = node
				.principal
				.clone()
				.unwrap_or_else(|| session.context.principal.clone());
			let subject = Graph::principal_subject(&principal);
			let required = node
				.availability
				.clone()
				.unwrap_or_else(|| Self::sync_get_default_process_availability(&state.arg));

			// Check if the graph already proves this process's required availability for this principal, or via a verified same-sync token naming another principal in this graph, or already has its data stored.
			let (available, current_availability, marked_data) = {
				let mut graph = state.graph.lock().unwrap();
				Self::sync_get_try_verify_same_sync_process_tokens(
					session,
					state,
					&mut graph,
					&node.id,
					&principal,
					&node.local_tokens,
				);
				if let Some(current) =
					graph.process_availability_for_subject(&node.id, subject.as_ref())
					&& Graph::process_availability_satisfies(&current, &required)
				{
					(true, Some(current), None)
				} else if graph.node_local_received_for_principal(
					&tg::Id::from(node.id.clone()),
					Some(&principal),
				) && let Some(data) = graph.process_marked_with_data(&node.id)
				{
					let current =
						graph.process_availability_for_subject(&node.id, subject.as_ref());
					(false, current, Some(data))
				} else {
					(false, None, None)
				}
			};
			if available {
				if let Some(availability) = current_availability {
					Self::sync_get_index_send_process_available(state, &node.id, &availability)
						.await?;
				}
				state.flush_notify.notify_one();
				continue;
			}
			if let Some(data) = marked_data {
				Self::sync_get_enqueue_process_children_with_principal(
					state,
					&node.id,
					&data,
					current_availability.as_ref(),
					&required,
					&node.local_tokens,
					&node.remote_tokens,
					Some(&principal),
					node.priority,
				);
				continue;
			}
			by_principal.entry(principal).or_default().push(node);
		}

		let required_set = tg::authorization::permission::Set::from_permission(
			tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node,
			),
		);
		for (principal, group) in by_principal {
			let subject = Graph::principal_subject(&principal);
			let mut context = session.context.clone();
			context.principal = principal.clone();
			let root_session = session.server.session(&context);
			let resources = group
				.iter()
				.map(|node| {
					let required = node
						.availability
						.clone()
						.unwrap_or_else(|| Self::sync_get_default_process_availability(&state.arg));
					let requested_set =
						Self::sync_get_process_permissions_for_availability(&required);
					let tokens =
						tg::authorization::Tokens::with_local_entry(node.local_tokens.clone());
					let resource =
						tg::Referent::with_node_and_tokens(tg::Id::from(node.id.clone()), tokens);
					(resource, requested_set)
				})
				.collect::<Vec<_>>();
			let auth_outputs = root_session
				.authorize_batch_with_required_without_search(
					resources,
					required_set,
					Some(&state.id),
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to authorize the sync processes"))?;
			let mut authorized_indices = Vec::new();
			let mut authorized_ids = Vec::new();
			let mut authorized_permissions = Vec::new();
			for (index, (node, output)) in group.iter().zip(auth_outputs).enumerate() {
				if output.permissions.contains(required_set) {
					authorized_indices.push(index);
					authorized_ids.push(node.id.clone());
					authorized_permissions.push(output.permissions);
				}
			}
			let mut touched_by_index = vec![None; group.len()];
			if !authorized_ids.is_empty() {
				let touched = session
					.server
					.components
					.process
					.touch_authorized_processes_with_data(
						&root_session,
						&authorized_ids,
						&authorized_permissions,
					)
					.await?;
				for ((index, permissions), output) in authorized_indices
					.into_iter()
					.zip(authorized_permissions)
					.zip(touched)
				{
					if let Some((process, Some(data))) = output {
						touched_by_index[index] = Some((process, data, permissions));
					}
				}
			}

			for (node, output) in group.into_iter().zip(touched_by_index) {
				let required = node
					.availability
					.clone()
					.unwrap_or_else(|| Self::sync_get_default_process_availability(&state.arg));
				match output {
					None => {
						let id = tg::Id::from(node.id.clone());
						let availability = tg::Availability::Process(required.clone());
						let descendants = Self::sync_get_availability_descendants(&availability);
						let already_stored = {
							let graph = state.graph.lock().unwrap();
							graph.node_stored(&id) || graph.node_received(&id)
						};
						let send_stored = Self::sync_get_register_runner_requester(
							session,
							state,
							&id,
							availability,
							&node.local_tokens,
							&principal,
							node.priority,
							already_stored,
						);
						if let Some(stored) = send_stored {
							let message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
								descendants,
								eager: false,
								principal: Some(principal.clone()),
								priority: node.priority,
								selector: tg::Selector::Id(id),
								stored,
								tokens: tg::authorization::Tokens::with_local_entry(
									node.remote_tokens,
								),
							});
							state.sender.send(Ok(message)).await.map_err(|error| {
								tg::error!(!error, "failed to send the message")
							})?;
						}
					},
					Some((process, mut data, permissions)) => {
						let needs_children = required.subtree
							|| required.subtree_command_objects
							|| required.subtree_error_objects
							|| required.subtree_log_objects
							|| required.subtree_output_objects;
						if needs_children {
							session
								.server
								.components
								.process
								.set_process_children_from_index(
									&root_session,
									&node.id,
									process.set.children,
									&mut data,
								)
								.await?;
						}
						let current = {
							let mut graph = state.graph.lock().unwrap();
							let arg = UpdateProcessLocalArg {
								data: Some(&data),
								id: &node.id,
								marked: None,
								metadata: Some(process.metadata.clone()),
								permissions: None,
								requested: None,
								storage: Some(process.storage),
							};
							graph.update_process_local(arg);
							if let (
								Some(subject),
								tg::authorization::permission::Set::Process(process_permissions),
							) = (&subject, permissions)
							{
								graph.update_process_subject_permissions(
									&node.id,
									subject,
									process_permissions,
								);
							}
							graph.process_availability_for_subject(&node.id, subject.as_ref())
						};
						if let Some(availability) = &current {
							Self::sync_get_index_send_process_available(
								state,
								&node.id,
								availability,
							)
							.await?;
						}
						let available = current.as_ref().is_some_and(|current| {
							Graph::process_availability_satisfies(current, &required)
						});
						if available {
							state.flush_notify.notify_one();
						} else {
							Self::sync_get_enqueue_process_children_with_principal(
								state,
								&node.id,
								&data,
								current.as_ref(),
								&required,
								&node.local_tokens,
								&node.remote_tokens,
								Some(&principal),
								node.priority,
							);
						}
					},
				}
			}
		}

		Ok(())
	}

	pub(super) fn sync_get_increment_skipped_process(
		state: &State,
		availability: &tg::process::Availability,
		metadata: &tg::process::Metadata,
	) {
		let available = state.graph.lock().unwrap().process_available(availability);
		let (processes, objects, bytes) = if available {
			Progress::process_amounts(&state.arg, metadata)
		} else {
			(1, 0, 0)
		};
		state
			.progress
			.increment_skipped(processes.max(1), objects, bytes);
	}

	pub(super) fn sync_get_enqueue_object_children(
		state: &State,
		id: &tg::object::Id,
		data: &tg::object::Data,
		kind: Option<crate::graph::ObjectKind>,
		local_tokens: &tg::authorization::tokens::Entry,
		remote_tokens: &tg::authorization::tokens::Entry,
	) {
		Self::sync_get_enqueue_object_children_with_principal(
			state,
			id,
			data,
			kind,
			local_tokens,
			remote_tokens,
			None,
			tg::sync::Priority::Normal,
		);
	}

	#[allow(clippy::too_many_arguments)]
	pub(super) fn sync_get_enqueue_object_children_with_principal(
		state: &State,
		id: &tg::object::Id,
		data: &tg::object::Data,
		kind: Option<crate::graph::ObjectKind>,
		local_tokens: &tg::authorization::tokens::Entry,
		remote_tokens: &tg::authorization::tokens::Entry,
		principal: Option<&tg::Principal>,
		priority: tg::sync::Priority,
	) {
		let mut children = BTreeSet::new();
		data.children(&mut children);
		state
			.queue
			.enqueue_objects(children.into_iter().map(|object| ObjectNode {
				descendants: true,
				eager: state.arg.eager,
				id: object,
				kind,
				local_tokens: local_tokens.clone(),
				parent: Some(id.clone().into()),
				principal: principal.cloned(),
				priority,
				remote_tokens: remote_tokens.clone(),
			}));
	}

	pub(super) fn sync_get_enqueue_process_children(
		state: &State,
		id: &tg::process::Id,
		data: &tg::process::Data,
		availability: Option<&tg::process::Availability>,
		local_tokens: &tg::authorization::tokens::Entry,
		remote_tokens: &tg::authorization::tokens::Entry,
	) {
		let required = Self::sync_get_default_process_availability(&state.arg);
		Self::sync_get_enqueue_process_children_with_principal(
			state,
			id,
			data,
			availability,
			&required,
			local_tokens,
			remote_tokens,
			None,
			tg::sync::Priority::Normal,
		);
	}

	#[allow(clippy::too_many_arguments)]
	pub(super) fn sync_get_enqueue_process_children_with_principal(
		state: &State,
		id: &tg::process::Id,
		data: &tg::process::Data,
		availability: Option<&tg::process::Availability>,
		required: &tg::process::Availability,
		local_tokens: &tg::authorization::tokens::Entry,
		remote_tokens: &tg::authorization::tokens::Entry,
		principal: Option<&tg::Principal>,
		priority: tg::sync::Priority,
	) {
		// Enqueue the children if necessary.
		let needs_children = (required.subtree
			&& !availability.is_some_and(|availability| availability.subtree))
			|| (required.subtree_command_objects
				&& !availability.is_some_and(|availability| availability.subtree_command_objects))
			|| (required.subtree_error_objects
				&& !availability.is_some_and(|availability| availability.subtree_error_objects))
			|| (required.subtree_log_objects
				&& !availability.is_some_and(|availability| availability.subtree_log_objects))
			|| (required.subtree_output_objects
				&& !availability.is_some_and(|availability| availability.subtree_output_objects));
		if needs_children && let Some(children) = &data.children {
			let child_availability = Self::sync_get_process_availability_for_child(required);
			let descendants = Self::sync_get_availability_descendants(&tg::Availability::Process(
				child_availability.clone(),
			));
			for child in children {
				let child_node = ProcessNode {
					availability: principal.map(|_| child_availability.clone()),
					descendants,
					eager: state.arg.eager,
					id: child.process.node.clone(),
					local_tokens: local_tokens.clone(),
					parent: Some(id.clone()),
					principal: principal.cloned(),
					priority,
					remote_tokens: remote_tokens.clone(),
				};
				state.queue.enqueue_process(child_node);
			}
		}

		// Enqueue the command if necessary.
		if (required.node_command_objects || required.subtree_command_objects)
			&& !availability.is_some_and(|availability| availability.node_command_objects)
		{
			for command in data.command.objects() {
				let node = ObjectNode {
					descendants: true,
					eager: state.arg.eager,
					id: command.node,
					kind: Some(crate::graph::ObjectKind::Command),
					local_tokens: local_tokens.clone(),
					parent: Some(id.clone().into()),
					principal: principal.cloned(),
					priority,
					remote_tokens: remote_tokens.clone(),
				};
				state.queue.enqueue_object(node);
			}
		}

		// Enqueue the error if necessary.
		if (required.node_error_objects || required.subtree_error_objects)
			&& !availability.is_some_and(|availability| availability.node_error_objects)
			&& let Some(error) = &data.error
		{
			match &error.node {
				tg::Either::Left(data) => {
					let mut children = BTreeSet::new();
					data.children(&mut children);
					state
						.queue
						.enqueue_objects(children.into_iter().map(|object| ObjectNode {
							descendants: true,
							eager: state.arg.eager,
							id: object,
							kind: Some(crate::graph::ObjectKind::Error),
							local_tokens: local_tokens.clone(),
							parent: Some(id.clone().into()),
							principal: principal.cloned(),
							priority,
							remote_tokens: remote_tokens.clone(),
						}));
				},
				tg::Either::Right(error) => {
					let node = ObjectNode {
						descendants: true,
						eager: state.arg.eager,
						id: error.clone().into(),
						kind: Some(crate::graph::ObjectKind::Error),
						local_tokens: local_tokens.clone(),
						parent: Some(id.clone().into()),
						principal: principal.cloned(),
						priority,
						remote_tokens: remote_tokens.clone(),
					};
					state.queue.enqueue_object(node);
				},
			}
		}

		// Enqueue the log if necessary.
		if (required.node_log_objects || required.subtree_log_objects)
			&& !availability.is_some_and(|availability| availability.node_log_objects)
			&& let Some(log) = data.log.clone()
		{
			let node = ObjectNode {
				descendants: true,
				eager: state.arg.eager,
				id: log.node.into(),
				kind: Some(crate::graph::ObjectKind::Log),
				local_tokens: local_tokens.clone(),
				parent: Some(id.clone().into()),
				principal: principal.cloned(),
				priority,
				remote_tokens: remote_tokens.clone(),
			};
			state.queue.enqueue_object(node);
		}

		// Enqueue the output if necessary.
		if (required.node_output_objects || required.subtree_output_objects)
			&& !availability.is_some_and(|availability| availability.node_output_objects)
			&& let Some(output) = &data.output
		{
			let mut children = BTreeSet::new();
			output.node.children(&mut children);
			state
				.queue
				.enqueue_objects(children.into_iter().map(|object| ObjectNode {
					descendants: true,
					eager: state.arg.eager,
					id: object,
					kind: Some(crate::graph::ObjectKind::Output),
					local_tokens: local_tokens.clone(),
					parent: Some(id.clone().into()),
					principal: principal.cloned(),
					priority,
					remote_tokens: remote_tokens.clone(),
				}));
		}
	}

	/// Register a principal requesting a node on a runner sync and return `Some(stored)` if a `GetNodeMessage` should be sent.
	#[allow(clippy::too_many_arguments)]
	fn sync_get_register_runner_requester(
		session: &Session,
		state: &State,
		id: &tg::Id,
		availability: tg::Availability,
		local_tokens: &tg::authorization::tokens::Entry,
		principal: &tg::Principal,
		priority: tg::sync::Priority,
		already_stored: bool,
	) -> Option<bool> {
		let mut requesters = state.requested_principals.lock().unwrap();
		let list = requesters.entry(id.clone()).or_default();
		let any_sent_bytes = list
			.iter()
			.any(|existing| existing.sent && !existing.stored);

		// If a verified same-sync token names another principal already requesting this node's bytes in flight, piggyback directly without sending a message to the runner.
		let token_authorized = if any_sent_bytes {
			Self::sync_get_same_sync_token_in_flight_availability(
				session,
				state,
				id,
				principal,
				local_tokens,
				list,
			)
		} else {
			None
		};

		let want_stored = already_stored || any_sent_bytes;
		if let Some(existing) = list
			.iter_mut()
			.find(|existing| &existing.principal == principal)
		{
			Self::sync_get_merge_availability(&mut existing.availability, &availability);
			existing.local_tokens.inherit(local_tokens);
			if let Some(authorized) = token_authorized {
				match &mut existing.authorized {
					Some(existing_authorized) => {
						Self::sync_get_merge_availability(existing_authorized, &authorized);
					},
					None => existing.authorized = Some(authorized),
				}
			}
			let upgrade_high = priority.is_high() && !existing.priority.is_high();
			if priority.is_high() {
				existing.priority = tg::sync::Priority::High;
			}
			if existing.authorized.is_some() && any_sent_bytes && !upgrade_high {
				return None;
			}
			let send_stored = existing.stored && want_stored;
			let need_bytes_upgrade = existing.stored && !send_stored;
			if !existing.sent || upgrade_high || need_bytes_upgrade {
				existing.sent = true;
				existing.stored = send_stored;
				return Some(send_stored);
			}
			return None;
		}

		if let Some(authorized) = token_authorized {
			let requester = Requester {
				authorized: Some(authorized),
				availability,
				local_tokens: local_tokens.clone(),
				principal: principal.clone(),
				priority,
				sent: true,
				stored: true,
			};
			list.push(requester);
			if priority.is_high() {
				return Some(true);
			}
			return None;
		}

		let requester = Requester {
			authorized: None,
			availability,
			local_tokens: local_tokens.clone(),
			principal: principal.clone(),
			priority,
			sent: true,
			stored: want_stored,
		};
		list.push(requester);
		Some(want_stored)
	}

	fn sync_get_same_sync_token_in_flight_availability(
		session: &Session,
		state: &State,
		id: &tg::Id,
		principal: &tg::Principal,
		local_tokens: &tg::authorization::tokens::Entry,
		list: &[Requester],
	) -> Option<tg::Availability> {
		for token in &local_tokens.authorization {
			if token.body.sync.as_ref() != Some(&state.id) {
				continue;
			}
			let Some(token_principal) = token.body.principal.as_ref() else {
				continue;
			};
			if token_principal == principal {
				continue;
			}
			if !list.iter().any(|existing| {
				&existing.principal == token_principal && existing.sent && !existing.stored
			}) {
				continue;
			}
			if token.body.resource != *id {
				continue;
			}
			if !session
				.server
				.components
				.authorization
				.verify_token(session, token)
			{
				continue;
			}
			match id.kind() {
				tg::id::Kind::Process => {
					let permissions = Self::sync_get_token_process_permissions(&token.body);
					if permissions.contains(tg::authorization::permission::process::Set::NODE) {
						return Some(tg::Availability::Process(
							Self::sync_get_process_availability_from_permissions(permissions),
						));
					}
				},
				kind if kind.is_object() => {
					let permissions = Self::sync_get_token_object_permissions(&token.body);
					if permissions.contains(tg::authorization::permission::object::Set::NODE) {
						let subtree = permissions
							.contains(tg::authorization::permission::object::Set::SUBTREE);
						return Some(tg::Availability::Object(tg::object::Availability {
							subtree,
						}));
					}
				},
				_ => {},
			}
		}
		None
	}

	/// Check any verified same-sync tokens on `id` directly against `graph` for the token's principal, granting any proven permissions to `principal`.
	pub(super) fn sync_get_try_verify_same_sync_object_tokens(
		session: &Session,
		state: &State,
		graph: &mut Graph,
		id: &tg::object::Id,
		principal: &tg::Principal,
		local_tokens: &tg::authorization::tokens::Entry,
	) -> bool {
		let Some(subject) = Graph::principal_subject(principal) else {
			return false;
		};
		let node_id = tg::Id::from(id.clone());
		let mut granted_any = false;
		for token in &local_tokens.authorization {
			if token.body.sync.as_ref() != Some(&state.id) {
				continue;
			}
			let Some(token_principal) = token.body.principal.as_ref() else {
				continue;
			};
			if token_principal == principal {
				continue;
			}
			let (implied, root, root_permissions) = if token.body.resource == node_id {
				let implied = Self::sync_get_token_object_permissions(&token.body);
				(implied, None, None)
			} else if token.body.resource.kind().is_object() {
				let root_perms = Self::sync_get_token_object_permissions(&token.body);
				if !root_perms.contains(tg::authorization::permission::object::Set::SUBTREE) {
					continue;
				}
				let mut implied = tg::authorization::permission::object::Set::NODE;
				implied.insert(tg::authorization::permission::object::Set::SUBTREE);
				(
					implied,
					Some(token.body.resource.clone()),
					Some(tg::authorization::permission::Set::Object(root_perms)),
				)
			} else if token.body.resource.kind() == tg::id::Kind::Process {
				let root_perms = Self::sync_get_token_process_permissions(&token.body);
				if root_perms.is_empty() {
					continue;
				}
				let mut implied = tg::authorization::permission::object::Set::NODE;
				implied.insert(tg::authorization::permission::object::Set::SUBTREE);
				(
					implied,
					Some(token.body.resource.clone()),
					Some(tg::authorization::permission::Set::Process(root_perms)),
				)
			} else {
				continue;
			};
			if implied.is_empty() {
				continue;
			}
			if !session
				.server
				.components
				.authorization
				.verify_token(session, token)
			{
				continue;
			}
			let arg = tg::sync::service::VerifyArg {
				node: node_id.clone(),
				permissions: tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::NODE,
				),
				principal: Some(token_principal.clone()),
				root,
				root_permissions,
				storage: tg::storage::Set::Object(tg::object::storage::Set::NODE),
			};
			let Ok(Some(tg::sync::service::Output::Object(output))) =
				graph.try_verify_node_local_service_output_for_principal(&arg)
			else {
				continue;
			};
			let mut granted = tg::authorization::permission::object::Set::empty();
			if implied.contains(tg::authorization::permission::object::Set::NODE)
				&& output
					.permissions
					.contains(tg::authorization::permission::object::Set::NODE)
			{
				granted.insert(tg::authorization::permission::object::Set::NODE);
			}
			if implied.contains(tg::authorization::permission::object::Set::SUBTREE)
				&& output
					.permissions
					.contains(tg::authorization::permission::object::Set::SUBTREE)
			{
				granted.insert(tg::authorization::permission::object::Set::SUBTREE);
			}
			if !granted.is_empty() {
				graph.update_object_subject_permissions(id, &subject, granted);
				granted_any = true;
			}
		}
		granted_any
	}

	/// Check any verified same-sync tokens on process `id` directly against `graph` for the token's principal, granting any proven permissions to `principal`.
	pub(super) fn sync_get_try_verify_same_sync_process_tokens(
		session: &Session,
		state: &State,
		graph: &mut Graph,
		id: &tg::process::Id,
		principal: &tg::Principal,
		local_tokens: &tg::authorization::tokens::Entry,
	) -> bool {
		let Some(subject) = Graph::principal_subject(principal) else {
			return false;
		};
		let node_id = tg::Id::from(id.clone());
		let mut granted_any = false;
		for token in &local_tokens.authorization {
			if token.body.sync.as_ref() != Some(&state.id) {
				continue;
			}
			let Some(token_principal) = token.body.principal.as_ref() else {
				continue;
			};
			if token_principal == principal {
				continue;
			}
			if token.body.resource.kind() != tg::id::Kind::Process {
				continue;
			}
			let root_perms = Self::sync_get_token_process_permissions(&token.body);
			let (implied, root, root_permissions) = if token.body.resource == node_id {
				(root_perms, None, None)
			} else {
				let mut implied = tg::authorization::permission::process::Set::empty();
				for (subtree_flag, node_flag) in [
					(
						tg::authorization::permission::process::Set::SUBTREE,
						tg::authorization::permission::process::Set::NODE,
					),
					(
						tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS,
						tg::authorization::permission::process::Set::NODE_COMMAND_OBJECTS,
					),
					(
						tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS,
						tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS,
					),
					(
						tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS,
						tg::authorization::permission::process::Set::NODE_LOG_OBJECTS,
					),
					(
						tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS,
						tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS,
					),
				] {
					if root_perms.contains(subtree_flag) {
						implied.insert(subtree_flag);
						implied.insert(node_flag);
					}
				}
				(
					implied,
					Some(token.body.resource.clone()),
					Some(tg::authorization::permission::Set::Process(root_perms)),
				)
			};
			if implied.is_empty() {
				continue;
			}
			if !session
				.server
				.components
				.authorization
				.verify_token(session, token)
			{
				continue;
			}
			let arg = tg::sync::service::VerifyArg {
				node: node_id.clone(),
				permissions: tg::authorization::permission::Set::Process(
					tg::authorization::permission::process::Set::NODE,
				),
				principal: Some(token_principal.clone()),
				root,
				root_permissions,
				storage: tg::storage::Set::Process(tg::process::storage::Set::NODE),
			};
			let Ok(Some(tg::sync::service::Output::Process(output))) =
				graph.try_verify_node_local_service_output_for_principal(&arg)
			else {
				continue;
			};
			let mut granted = tg::authorization::permission::process::Set::empty();
			for flag in [
				tg::authorization::permission::process::Set::NODE,
				tg::authorization::permission::process::Set::NODE_COMMAND_OBJECTS,
				tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS,
				tg::authorization::permission::process::Set::NODE_LOG_OBJECTS,
				tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS,
				tg::authorization::permission::process::Set::SUBTREE,
				tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS,
				tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS,
				tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS,
				tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS,
			] {
				if implied.contains(flag) && output.permissions.contains(flag) {
					granted.insert(flag);
				}
			}
			if !granted.is_empty() {
				graph.update_process_subject_permissions(id, &subject, granted);
				granted_any = true;
			}
		}
		granted_any
	}

	fn sync_get_token_object_permissions(
		body: &tg::authorization::Body,
	) -> tg::authorization::permission::object::Set {
		let mut set = tg::authorization::permission::object::Set::empty();
		for permission in &body.permissions {
			if let tg::authorization::Permission::Object(permission) = *permission {
				match permission {
					tg::authorization::permission::object::Permission::Node => {
						set.insert(tg::authorization::permission::object::Set::NODE);
					},
					tg::authorization::permission::object::Permission::Subtree => {
						set.insert(tg::authorization::permission::object::Set::NODE);
						set.insert(tg::authorization::permission::object::Set::SUBTREE);
					},
				}
			}
		}
		set
	}

	fn sync_get_token_process_permissions(
		body: &tg::authorization::Body,
	) -> tg::authorization::permission::process::Set {
		let mut set = tg::authorization::permission::process::Set::empty();
		for permission in &body.permissions {
			if let tg::authorization::Permission::Process(permission) = *permission {
				set.insert(
					tg::authorization::permission::process::Set::from_permission(permission),
				);
			}
		}
		if set.contains(tg::authorization::permission::process::Set::PARENT) {
			set.insert(tg::authorization::permission::process::Set::all());
		}
		if set.contains(tg::authorization::permission::process::Set::SUBTREE) {
			set.insert(tg::authorization::permission::process::Set::NODE);
		}
		if set.contains(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS) {
			set.insert(tg::authorization::permission::process::Set::NODE_COMMAND_OBJECTS);
		}
		if set.contains(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS) {
			set.insert(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS);
		}
		if set.contains(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS) {
			set.insert(tg::authorization::permission::process::Set::NODE_LOG_OBJECTS);
		}
		if set.contains(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS) {
			set.insert(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS);
		}
		set
	}

	fn sync_get_process_availability_from_permissions(
		permissions: tg::authorization::permission::process::Set,
	) -> tg::process::Availability {
		use tg::authorization::permission::process::Set;
		tg::process::Availability {
			node_command_objects: permissions.contains(Set::NODE_COMMAND_OBJECTS),
			node_error_objects: permissions.contains(Set::NODE_ERROR_OBJECTS),
			node_log_objects: permissions.contains(Set::NODE_LOG_OBJECTS),
			node_output_objects: permissions.contains(Set::NODE_OUTPUT_OBJECTS),
			subtree: permissions.contains(Set::SUBTREE),
			subtree_command_objects: permissions.contains(Set::SUBTREE_COMMAND_OBJECTS),
			subtree_error_objects: permissions.contains(Set::SUBTREE_ERROR_OBJECTS),
			subtree_log_objects: permissions.contains(Set::SUBTREE_LOG_OBJECTS),
			subtree_output_objects: permissions.contains(Set::SUBTREE_OUTPUT_OBJECTS),
		}
	}
}
