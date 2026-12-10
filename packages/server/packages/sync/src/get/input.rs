use {
	crate::{
		Component,
		get::State,
		graph::{Graph, Root, UpdateObjectLocalArg, UpdateProcessLocalArg},
		queue::{ObjectNode, ProcessNode},
	},
	futures::{
		FutureExt as _, StreamExt as _,
		stream::{BoxStream, FuturesUnordered},
	},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::Session,
};

pub(super) struct SyncGetInputArg {
	pub checkout_sender: tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
	pub index_object_sender: tokio::sync::mpsc::Sender<super::index::ObjectNode>,
	pub index_process_sender: tokio::sync::mpsc::Sender<super::index::ProcessNode>,
	pub state: std::sync::Arc<State>,
	pub store_object_sender: tokio::sync::mpsc::Sender<super::store::ObjectNode>,
	pub store_process_sender: tokio::sync::mpsc::Sender<super::store::ProcessNode>,
	pub stream: BoxStream<'static, tg::sync::PutMessage>,
	pub trust: bool,
}

impl Component {
	#[tracing::instrument(level = "trace", name = "input", skip_all)]
	pub(super) async fn sync_get_input(
		&self,
		session: &Session,
		arg: SyncGetInputArg,
	) -> tg::Result<()> {
		let SyncGetInputArg {
			checkout_sender,
			index_object_sender,
			index_process_sender,
			state,
			store_object_sender,
			store_process_sender,
			mut stream,
			trust,
		} = arg;
		let mut pending = super::pending::Pending::default();
		let mut pending_roots = FuturesUnordered::new();
		let is_runner = state.runner.is_some();
		let state = &state;
		loop {
			let message = tokio::select! {
				output = pending.next(), if !pending.is_empty() => {
					output?;
					continue;
				},
				Some(result) = pending_roots.next(), if !pending_roots.is_empty() => {
					result?;
					continue;
				},
				message = stream.next() => {
					let Some(message) = message else { break; };
					message
				},
			};
			match &message {
				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Object(message)) => {
					pending.remove(&message.id.clone().into());
				},
				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Process(message)) => {
					pending.remove(&message.id.clone().into());
				},
				_ => {},
			}
			match message {
				tg::sync::PutMessage::Available(message) => {
					self.sync_get_input_available(session, state, message)
						.await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Group(message)) => {
					let message = tg::sync::PutNodeMessage::Group(message);
					self.sync_get_input_node(session, state, message).await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Object(message)) => {
					tangram_server_core::checkpoint!(session.server, "sync.get.input.object", id = %message.id)
						.await;

					// On a runner sync, verify the principal before storing or updating the graph.
					let runner_principal = if let Some(runner) = state.runner.as_ref() {
						let principal = message
							.principal
							.clone()
							.unwrap_or_else(|| session.context.principal.clone());
						let object_key = tg::Id::from(message.id.clone());
						let is_requested = state
							.requested_principals
							.lock()
							.unwrap()
							.get(&object_key)
							.is_some_and(|list| {
								list.iter()
									.any(|requester| requester.principal == principal)
							});
						if !is_requested
							&& Self::sync_get_authorize_runner_root(session, runner, &principal)
								.await
								.is_err()
						{
							continue;
						}
						Some(principal)
					} else {
						None
					};

					// Deserialize the object.
					let data = if Self::sync_get_checkout_pointers_enabled(session, is_runner)
						&& message.id.kind() == tg::object::Kind::Blob
						&& message.bytes.first() == Some(&0)
					{
						let leaf = tg::blob::data::Leaf {
							bytes: bytes::Bytes::new(),
						};
						tg::object::Data::Blob(tg::blob::Data::Leaf(leaf))
					} else {
						tg::object::Data::deserialize(message.id.kind(), message.bytes.as_ref())?
					};

					// Check the object's limits.
					data.check_limits(message.bytes.len())
						.map_err(|error| tg::error!(!error, id = %message.id, "invalid object"))?;

					if !trust {
						// Validate the ID.
						let actual = tg::object::Id::new(message.id.kind(), &message.bytes);
						if message.id != actual {
							return Err(tg::error!(
								expected = %message.id,
								actual = %actual,
								"invalid object id"
							));
						}
					}

					let eager = {
						let graph = state.graph.lock().unwrap();
						let requested = graph.get_object_requested(&message.id);
						requested.map_or(state.arg.eager, |requested| requested.eager)
					};

					// Update the graph with data and metadata.
					let checkout = Self::sync_get_checkout_pointers_enabled(session, is_runner)
						&& matches!(data, tg::object::Data::Blob(_));
					let metadata = message.metadata.clone();
					let arg = UpdateObjectLocalArg {
						data: Some(&data),
						id: &message.id,
						marked: None,
						metadata,
						permissions: None,
						put: None,
						requested: None,
						storage: None,
					};
					{
						let mut graph = state.graph.lock().unwrap();
						graph.update_object_local(arg);
						if is_runner {
							graph.mark_node_received(&tg::Id::from(message.id.clone()));
						} else {
							graph.update_checkout_object(&message.id, &data)?;
						}
					}

					// Close the queue if necessary.
					if state.graph.lock().unwrap().end_local() {
						state.queue.close();
					}

					let store_principals = if let Some(principal) = runner_principal {
						let object_key = tg::Id::from(message.id.clone());
						let mut matched = Vec::new();
						{
							let mut requesters = state.requested_principals.lock().unwrap();
							if let Some(list) = requesters.get_mut(&object_key) {
								let mut remaining = Vec::new();
								for requester in list.drain(..) {
									if requester.principal == principal
										|| requester.authorized.is_some()
									{
										matched.push(requester);
									} else {
										remaining.push(requester);
									}
								}
								if remaining.is_empty() {
									requesters.remove(&object_key);
								} else {
									*list = remaining;
								}
							}
						}
						let mut principals = matched
							.iter()
							.map(|requester| requester.principal.clone())
							.collect::<Vec<_>>();
						if !principals.contains(&principal) {
							principals.push(principal);
						}
						if !eager {
							let empty_remote = tg::authorization::tokens::Entry::default();
							for requester in matched {
								if !matches!(
									requester.availability,
									tg::Availability::Object(availability) if availability.subtree
								) {
									continue;
								}
								Self::sync_get_enqueue_object_children_with_principal(
									state,
									&message.id,
									&data,
									None,
									&requester.local_tokens,
									&empty_remote,
									Some(&requester.principal),
									requester.priority,
								);
							}
						}
						principals
					} else {
						if eager {
							// Send to the index task.
							let node = super::index::ObjectNode {
								id: message.id.clone(),
								missing: false,
								requesters: Vec::new(),
							};
							index_object_sender.send(node).await.map_err(|_| {
								tg::error!("failed to send the object to the index task")
							})?;
						} else {
							// Enqueue the children.
							let id = tg::Id::from(message.id.clone());
							let (local_tokens, remote_tokens) = {
								let graph = state.graph.lock().unwrap();
								(
									graph.get_node_local_tokens(&id),
									graph.get_node_remote_tokens(&id),
								)
							};
							Self::sync_get_enqueue_object_children(
								state,
								&message.id,
								&data,
								None,
								&local_tokens,
								&remote_tokens,
							);
						}
						Vec::new()
					};

					if checkout {
						// Send the blob to the checkout task.
						let id = message.id.unwrap_blob_ref().clone();
						let node = super::checkout::ObjectNode {
							bytes: Some(message.bytes),
							id,
							metadata: message.metadata,
						};
						checkout_sender.send(node).await.map_err(|_| {
							tg::error!("failed to send the blob to the checkout task")
						})?;
					} else {
						// Send the object directly to the store task.
						let transferred_bytes = u64::try_from(message.bytes.len()).unwrap();
						let node = super::store::ObjectNode {
							bytes: Some(message.bytes),
							checkout_pointer: None,
							id: message.id,
							length: None,
							metadata: message.metadata,
							principals: store_principals,
							put: uuid::Uuid::now_v7().into_bytes(),
							storage: tg::object::storage::Set::empty(),
							transferred_bytes,
						};
						store_object_sender.send(node).await.map_err(|_| {
							tg::error!("failed to send the object to the store task")
						})?;
					}
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Organization(message)) => {
					let message = tg::sync::PutNodeMessage::Organization(message);
					self.sync_get_input_node(session, state, message).await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Process(message)) => {
					// On a runner sync, verify the principal before storing or updating the graph.
					let runner_principal = if let Some(runner) = state.runner.as_ref() {
						let principal = message
							.principal
							.clone()
							.unwrap_or_else(|| session.context.principal.clone());
						let process_key = tg::Id::from(message.id.clone());
						let is_requested = state
							.requested_principals
							.lock()
							.unwrap()
							.get(&process_key)
							.is_some_and(|list| {
								list.iter()
									.any(|requester| requester.principal == principal)
							});
						if !is_requested
							&& Self::sync_get_authorize_runner_root(session, runner, &principal)
								.await
								.is_err()
						{
							continue;
						}
						Some(principal)
					} else {
						None
					};

					let eager = {
						let graph = state.graph.lock().unwrap();
						let requested = graph.get_process_requested(&message.id);
						requested.map_or(state.arg.eager, |requested| requested.eager)
					};
					let data: tg::process::Data = serde_json::from_slice(&message.bytes)
						.map_err(|error| tg::error!(!error, "failed to deserialize the process"))?;
					let data = data.without_location_and_tokens();
					let bytes = serde_json::to_vec(&data)
						.map_err(|error| tg::error!(!error, "failed to serialize the process"))?;

					// Update the graph with data and metadata.
					let metadata = message.metadata.clone();
					let arg = UpdateProcessLocalArg {
						data: Some(&data),
						id: &message.id,
						marked: None,
						metadata,
						permissions: None,
						requested: None,
						storage: None,
					};
					{
						let mut graph = state.graph.lock().unwrap();
						graph.update_process_local(arg);
						if is_runner {
							graph.mark_node_received(&tg::Id::from(message.id.clone()));
						}
					}

					// Check if all roots are available and close the queue if so.
					if state.graph.lock().unwrap().end_local() {
						state.queue.close();
					}

					let store_principals = if let Some(principal) = runner_principal {
						let process_key = tg::Id::from(message.id.clone());
						let mut matched = Vec::new();
						{
							let mut requesters = state.requested_principals.lock().unwrap();
							if let Some(list) = requesters.get_mut(&process_key) {
								let mut remaining = Vec::new();
								for requester in list.drain(..) {
									if requester.principal == principal
										|| requester.authorized.is_some()
									{
										matched.push(requester);
									} else {
										remaining.push(requester);
									}
								}
								if remaining.is_empty() {
									requesters.remove(&process_key);
								} else {
									*list = remaining;
								}
							}
						}
						let mut principals = matched
							.iter()
							.map(|requester| requester.principal.clone())
							.collect::<Vec<_>>();
						if !principals.contains(&principal) {
							principals.push(principal);
						}
						if !eager {
							let empty_remote = tg::authorization::tokens::Entry::default();
							for requester in matched {
								let tg::Availability::Process(required) = &requester.availability
								else {
									continue;
								};
								let subject = Graph::principal_subject(&requester.principal);
								let current = state
									.graph
									.lock()
									.unwrap()
									.process_availability_for_subject(
										&message.id,
										subject.as_ref(),
									);
								Self::sync_get_enqueue_process_children_with_principal(
									state,
									&message.id,
									&data,
									current.as_ref(),
									required,
									&requester.local_tokens,
									&empty_remote,
									Some(&requester.principal),
									requester.priority,
								);
							}
						}
						principals
					} else {
						if eager {
							// Send to the index task.
							let node = super::index::ProcessNode {
								id: message.id.clone(),
								missing: false,
								requesters: Vec::new(),
							};
							index_process_sender.send(node).await.map_err(|_| {
								tg::error!("failed to send the process to the index task")
							})?;
						} else {
							// Enqueue the children as necessary.
							let availability = state
								.graph
								.lock()
								.unwrap()
								.get_process_local_availability(&message.id);
							let id = tg::Id::from(message.id.clone());
							let (local_tokens, remote_tokens) = {
								let graph = state.graph.lock().unwrap();
								(
									graph.get_node_local_tokens(&id),
									graph.get_node_remote_tokens(&id),
								)
							};
							Self::sync_get_enqueue_process_children(
								state,
								&message.id,
								&data,
								Some(&availability),
								&local_tokens,
								&remote_tokens,
							);
						}
						Vec::new()
					};

					// Send to the store task.
					let node = super::store::ProcessNode {
						bytes: bytes.into(),
						id: message.id,
						metadata: message.metadata,
						principals: store_principals,
					};
					store_process_sender
						.send(node)
						.await
						.map_err(|_| tg::error!("failed to send the process to the store task"))?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Sandbox(message)) => {
					let mut message = message;
					if message.data.data.id != message.id {
						return Err(tg::error!(
							expected = %message.id,
							actual = %message.data.data.id,
							"invalid sandbox id"
						));
					}
					if !message.data.data.status.is_destroyed() {
						return Err(tg::error!(id = %message.id, "cannot sync a started sandbox"));
					}
					message.data.location =
						Some(tg::Location::Local(tg::location::Local::default()));
					message.data.tokens.clear();
					let message = tg::sync::PutNodeMessage::Sandbox(message);
					self.sync_get_input_node(session, state, message).await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Secret(message)) => {
					let message = tg::sync::PutNodeMessage::Secret(message);
					self.sync_get_input_node(session, state, message).await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Tag(message)) => {
					let message = tg::sync::PutNodeMessage::Tag(message);
					self.sync_get_input_node(session, state, message).await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::User(message)) => {
					let message = tg::sync::PutNodeMessage::User(message);
					self.sync_get_input_node(session, state, message).await?;
				},

				tg::sync::PutMessage::Missing(message) => match message.selector {
					tg::Selector::Specifier(specifier) => {
						state
							.graph
							.lock()
							.unwrap()
							.resolve_local_selector_missing(&specifier);
						if state.graph.lock().unwrap().end_local() {
							state.queue.close();
						}
					},
					tg::Selector::Id(id) => match id.kind() {
						tg::id::Kind::Process => {
							let process_id: tg::process::Id = id.clone().try_into()?;
							if is_runner {
								let principal = message
									.principal
									.unwrap_or_else(|| session.context.principal.clone());
								let matched =
									Self::sync_get_input_runner_missing(state, &id, &principal)
										.await?;
								if !matched.is_empty() {
									let node = super::index::ProcessNode {
										id: process_id,
										missing: true,
										requesters: matched,
									};
									index_process_sender.send(node).await.map_err(|_| {
										tg::error!("failed to send the process to the index task")
									})?;
								}
								continue;
							}
							let tokens = tg::authorization::tokens::Entry {
								authorization: message.tokens,
							};
							state.graph.lock().unwrap().update_process_tokens(
								&process_id,
								&tokens,
								&tg::authorization::tokens::Entry::default(),
							);
							if pending.missing(&id)? {
								continue;
							}
							let node = super::index::ProcessNode {
								id: process_id,
								missing: true,
								requesters: Vec::new(),
							};
							index_process_sender.send(node).await.map_err(|_| {
								tg::error!("failed to send the process to the index task")
							})?;
						},
						kind if kind.is_object() => {
							let object_id: tg::object::Id = id.clone().try_into()?;
							if is_runner {
								let principal = message
									.principal
									.unwrap_or_else(|| session.context.principal.clone());
								let matched =
									Self::sync_get_input_runner_missing(state, &id, &principal)
										.await?;
								if !matched.is_empty() {
									let node = super::index::ObjectNode {
										id: object_id,
										missing: true,
										requesters: matched,
									};
									index_object_sender.send(node).await.map_err(|_| {
										tg::error!("failed to send the object to the index task")
									})?;
								}
								continue;
							}
							let tokens = tg::authorization::tokens::Entry {
								authorization: message.tokens,
							};
							state.graph.lock().unwrap().update_object_tokens(
								&object_id,
								&tokens,
								&tg::authorization::tokens::Entry::default(),
							);
							if pending.missing(&id)? {
								continue;
							}
							let node = super::index::ObjectNode {
								id: object_id,
								missing: true,
								requesters: Vec::new(),
							};
							index_object_sender.send(node).await.map_err(|_| {
								tg::error!("failed to send the object to the index task")
							})?;
						},
						_ => {
							return Err(tg::error!(%id, "failed to find the node"));
						},
					},
				},

				tg::sync::PutMessage::Pending(id) => {
					pending.insert(self, session, state, &checkout_sender, id);
				},

				tg::sync::PutMessage::Progress(_) => (),

				tg::sync::PutMessage::Root(message) => {
					let component = self.clone();
					let session = session.clone();
					let state = state.clone();
					pending_roots.push(
						async move {
							component
								.sync_get_input_root(&session, &state, message)
								.await
						}
						.boxed(),
					);
				},

				tg::sync::PutMessage::End => {
					while let Some(result) = pending_roots.next().await {
						result?;
					}
					pending.finish().await?;
					if is_runner {
						state.queue.close();
					}
					tracing::trace!("received end");
					return Ok(());
				},
			}
		}
		if state.runner.is_some() {
			state.queue.close();
		}
		Err(tg::error!(
			code = tg::error::Code::Cancellation,
			"failed to receive the put end message"
		))
	}

	async fn sync_get_input_available(
		&self,
		session: &Session,
		state: &State,
		message: tg::sync::PutAvailableMessage,
	) -> tg::Result<()> {
		if state.runner.is_none() {
			return Err(tg::error!("put available messages require a runner sync"));
		}
		let tg::sync::PutAvailableMessage {
			availability,
			id,
			principal,
		} = message;
		let principal = principal.unwrap_or_else(|| session.context.principal.clone());
		let subject = Graph::principal_subject(&principal);

		match availability {
			tg::Availability::Object(reported) => {
				let object_id = tg::object::Id::try_from(id.clone())
					.map_err(|_| tg::error!(argument, %id, "expected an object id"))?;
				let (stored_subtree, stored_or_received) = {
					let graph = state.graph.lock().unwrap();
					(
						graph.object_stored_subtree(&object_id),
						graph.node_stored(&id) || graph.node_received(&id),
					)
				};
				if !stored_or_received {
					// If bytes are still in flight for another principal, mark this requester authorized so it piggybacks when PutNodeObjectMessage arrives; otherwise upgrade to requesting bytes.
					let upgrade = {
						let mut requesters = state.requested_principals.lock().unwrap();
						let Some(list) = requesters.get_mut(&id) else {
							return Ok(());
						};
						let any_sent_bytes = list
							.iter()
							.any(|existing| existing.sent && !existing.stored);
						let Some(existing) = list
							.iter_mut()
							.find(|existing| existing.principal == principal)
						else {
							return Ok(());
						};
						existing.authorized = Some(tg::Availability::Object(reported));
						if any_sent_bytes {
							None
						} else {
							existing.sent = true;
							existing.stored = false;
							Some((
								Self::sync_get_availability_descendants(&existing.availability),
								existing.priority,
							))
						}
					};
					if let Some((descendants, priority)) = upgrade {
						let get_message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
							descendants,
							eager: false,
							principal: Some(principal),
							priority,
							selector: tg::Selector::Id(id),
							stored: false,
							tokens: tg::authorization::Tokens::default(),
						});
						state
							.sender
							.send(Ok(get_message))
							.await
							.map_err(|error| tg::error!(!error, "failed to send the message"))?;
					}
					return Ok(());
				}

				// Pop the matching requester for this principal.
				let Some(requester) = Self::sync_get_input_pop_requester(state, &id, &principal)
				else {
					return Ok(());
				};
				let required = match &requester.availability {
					tg::Availability::Object(availability) => availability.clone(),
					tg::Availability::Process(_) => tg::object::Availability { subtree: true },
				};
				let (available, children_to_enqueue) = {
					let mut graph = state.graph.lock().unwrap();
					if reported.subtree && stored_subtree {
						if let Some(subject) = &subject {
							let mut permissions = tg::authorization::permission::object::Set::NODE;
							permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
							graph.update_object_subject_permissions(
								&object_id,
								subject,
								permissions,
							);
						}
					} else if let Some(subject) = &subject {
						graph.update_object_subject_permissions(
							&object_id,
							subject,
							tg::authorization::permission::object::Set::NODE,
						);
					}
					if graph.is_object_available_for_subject(
						&object_id,
						subject.as_ref(),
						&required,
					) {
						(true, None)
					} else if required.subtree {
						(false, graph.object_children(&object_id))
					} else {
						(false, None)
					}
				};
				if available {
					if required.subtree {
						let message =
							tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(
								tg::sync::GetAvailableObjectMessage { id: object_id },
							));
						state.sender.send(Ok(message)).await.map_err(|error| {
							tg::error!(!error, "failed to send the available message")
						})?;
					}
					state.flush_notify.notify_one();
				} else if required.subtree {
					if let Some(children) = children_to_enqueue {
						let empty_remote = tg::authorization::tokens::Entry::default();
						for child in children {
							let child_node = ObjectNode {
								descendants: true,
								eager: false,
								id: child,
								kind: None,
								local_tokens: requester.local_tokens.clone(),
								parent: Some(object_id.clone().into()),
								principal: Some(principal.clone()),
								priority: requester.priority,
								remote_tokens: empty_remote.clone(),
							};
							state.queue.enqueue_object(child_node);
						}
					} else {
						let bytes = session
							.server
							.components
							.object
							.try_get_object_local_with_server(&session.server, &object_id, false)
							.await
							.map_err(
								|error| tg::error!(!error, id = %object_id, "failed to get the object locally"),
							)?
							.ok_or_else(
								|| tg::error!(id = %object_id, "expected the object to exist"),
							)?
							.bytes;
						let data = tg::object::Data::deserialize(object_id.kind(), bytes).map_err(
							|error| tg::error!(!error, id = %object_id, "failed to deserialize the object"),
						)?;
						let arg = UpdateObjectLocalArg {
							data: Some(&data),
							id: &object_id,
							marked: None,
							metadata: None,
							permissions: None,
							put: None,
							requested: None,
							storage: None,
						};
						state.graph.lock().unwrap().update_object_local(arg);
						let empty_remote = tg::authorization::tokens::Entry::default();
						Self::sync_get_enqueue_object_children_with_principal(
							state,
							&object_id,
							&data,
							None,
							&requester.local_tokens,
							&empty_remote,
							Some(&principal),
							requester.priority,
						);
					}
				}
			},
			tg::Availability::Process(reported) => {
				let process_id = tg::process::Id::try_from(id.clone())
					.map_err(|_| tg::error!(argument, %id, "expected a process id"))?;
				let stored_or_received = {
					let graph = state.graph.lock().unwrap();
					graph.node_stored(&id) || graph.node_received(&id)
				};
				if !stored_or_received {
					let upgrade = {
						let mut requesters = state.requested_principals.lock().unwrap();
						let Some(list) = requesters.get_mut(&id) else {
							return Ok(());
						};
						let any_sent_bytes = list
							.iter()
							.any(|existing| existing.sent && !existing.stored);
						let Some(existing) = list
							.iter_mut()
							.find(|existing| existing.principal == principal)
						else {
							return Ok(());
						};
						existing.authorized = Some(tg::Availability::Process(reported));
						if any_sent_bytes {
							None
						} else {
							existing.sent = true;
							existing.stored = false;
							Some((
								Self::sync_get_availability_descendants(&existing.availability),
								existing.priority,
							))
						}
					};
					if let Some((descendants, priority)) = upgrade {
						let get_message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
							descendants,
							eager: false,
							principal: Some(principal),
							priority,
							selector: tg::Selector::Id(id),
							stored: false,
							tokens: tg::authorization::Tokens::default(),
						});
						state
							.sender
							.send(Ok(get_message))
							.await
							.map_err(|error| tg::error!(!error, "failed to send the message"))?;
					}
					return Ok(());
				}
				let Some(requester) = Self::sync_get_input_pop_requester(state, &id, &principal)
				else {
					return Ok(());
				};
				let required = match &requester.availability {
					tg::Availability::Process(availability) => availability.clone(),
					tg::Availability::Object(_) => {
						Self::sync_get_default_process_availability(&state.arg)
					},
				};
				let (current, data) = {
					let mut graph = state.graph.lock().unwrap();
					if let Some(subject) = &subject {
						graph.update_process_subject_permissions(
							&process_id,
							subject,
							tg::authorization::permission::process::Set::NODE,
						);
					}
					(
						graph.process_availability_for_subject(&process_id, subject.as_ref()),
						graph.process_data(&process_id),
					)
				};
				let available = current.as_ref().is_some_and(|current| {
					Graph::process_availability_satisfies(current, &required)
				});
				if available {
					if let Some(availability) = current {
						Self::sync_get_index_send_process_available(
							state,
							&process_id,
							&availability,
						)
						.await?;
					}
					state.flush_notify.notify_one();
				} else if let Some(data) = data {
					let empty_remote = tg::authorization::tokens::Entry::default();
					Self::sync_get_enqueue_process_children_with_principal(
						state,
						&process_id,
						&data,
						current.as_ref(),
						&required,
						&requester.local_tokens,
						&empty_remote,
						Some(&principal),
						requester.priority,
					);
				}
			},
		}

		Ok(())
	}

	fn sync_get_input_pop_requester(
		state: &State,
		id: &tg::Id,
		principal: &tg::Principal,
	) -> Option<super::Requester> {
		let mut requesters = state.requested_principals.lock().unwrap();
		let list = requesters.get_mut(id)?;
		let position = list
			.iter()
			.position(|requester| &requester.principal == principal)?;
		let requester = list.remove(position);
		if list.is_empty() {
			requesters.remove(id);
		}
		Some(requester)
	}

	async fn sync_get_input_runner_missing(
		state: &State,
		id: &tg::Id,
		principal: &tg::Principal,
	) -> tg::Result<Vec<super::Requester>> {
		let already_stored = {
			let graph = state.graph.lock().unwrap();
			graph.node_stored(id) || graph.node_received(id)
		};
		let (matched, promote) = {
			let mut requesters = state.requested_principals.lock().unwrap();
			let mut matched = Vec::new();
			let mut promote = None;
			if let Some(list) = requesters.get_mut(id) {
				let mut remaining = Vec::new();
				for requester in list.drain(..) {
					if &requester.principal == principal {
						matched.push(requester);
					} else {
						remaining.push(requester);
					}
				}
				if !already_stored
					&& !remaining.is_empty()
					&& !remaining
						.iter()
						.any(|requester| requester.sent && !requester.stored)
				{
					remaining[0].sent = true;
					remaining[0].stored = false;
					promote = Some((
						Self::sync_get_availability_descendants(&remaining[0].availability),
						remaining[0].principal.clone(),
						remaining[0].priority,
					));
				}
				if remaining.is_empty() {
					requesters.remove(id);
				} else {
					*list = remaining;
				}
			}
			(matched, promote)
		};
		if let Some((descendants, next_principal, next_priority)) = promote {
			let get_message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
				descendants,
				eager: false,
				principal: Some(next_principal),
				priority: next_priority,
				selector: tg::Selector::Id(id.clone()),
				stored: false,
				tokens: tg::authorization::Tokens::default(),
			});
			state
				.sender
				.send(Ok(get_message))
				.await
				.map_err(|error| tg::error!(!error, "failed to send the message"))?;
		}

		Ok(matched)
	}

	async fn sync_get_input_root(
		&self,
		session: &Session,
		state: &State,
		message: tg::sync::PutRootMessage,
	) -> tg::Result<()> {
		let Some(runner) = state.runner.as_ref() else {
			return Err(tg::error!("root messages require a runner sync"));
		};
		let tg::sync::PutRootMessage {
			availability,
			id,
			principal,
			priority,
			public,
			sequence,
			tokens,
		} = message;
		let principal = principal.unwrap_or_else(|| session.context.principal.clone());

		// Authorize the runner to push for this root's principal, failing only this root on error.
		let authorized = Self::sync_get_authorize_runner_root(session, runner, &principal).await;
		let target = authorized.and_then(|()| match &availability {
			tg::Availability::Object(availability) => tg::object::Id::try_from(id.clone())
				.map(|id| tg::Either::Left((id, availability.clone())))
				.map_err(|_| tg::error!(argument, %id, "expected an object root")),
			tg::Availability::Process(availability) => tg::process::Id::try_from(id.clone())
				.map(|id| tg::Either::Right((id, availability.clone())))
				.map_err(|_| tg::error!(argument, %id, "expected a process root")),
		});
		let target = match target {
			Ok(target) => target,
			Err(error) => {
				let tg::Either::Left(error) = error.to_data_or_id() else {
					unreachable!()
				};
				let message = tg::sync::GetMessage::Root(tg::sync::GetRootMessage {
					error: Some(error),
					id,
					sequence,
				});
				state
					.sender
					.send(Ok(message))
					.await
					.map_err(|error| tg::error!(!error, "failed to send the root message"))?;
				return Ok(());
			},
		};

		let local_tokens = tokens.local_entry();
		let subject = Graph::principal_subject(&principal);
		let (already_complete, process_availability) = {
			let mut graph = state.graph.lock().unwrap();
			match &target {
				tg::Either::Left((object_id, _)) => {
					Self::sync_get_try_verify_same_sync_object_tokens(
						session,
						state,
						&mut graph,
						object_id,
						&principal,
						&local_tokens,
					);
				},
				tg::Either::Right((process_id, _)) => {
					Self::sync_get_try_verify_same_sync_process_tokens(
						session,
						state,
						&mut graph,
						process_id,
						&principal,
						&local_tokens,
					);
				},
			}
			let root = Root {
				availability: availability.clone(),
				flushing: false,
				id: id.clone(),
				principal: principal.clone(),
				public,
				sequence,
			};
			let complete = graph.is_root_complete(&root);
			graph.insert_root(root);
			let process_availability = match &target {
				tg::Either::Left(_) => None,
				tg::Either::Right((process_id, _)) => {
					graph.process_availability_for_subject(process_id, subject.as_ref())
				},
			};
			(complete, process_availability)
		};
		if already_complete {
			match target {
				tg::Either::Left((object_id, object_availability)) => {
					if object_availability.subtree {
						let message =
							tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(
								tg::sync::GetAvailableObjectMessage { id: object_id },
							));
						state.sender.send(Ok(message)).await.map_err(|error| {
							tg::error!(!error, "failed to send the available message")
						})?;
					}
				},
				tg::Either::Right((process_id, _)) => {
					if let Some(availability) = process_availability {
						Self::sync_get_index_send_process_available(
							state,
							&process_id,
							&availability,
						)
						.await?;
					}
				},
			}
			state.flush_notify.notify_one();
		} else {
			match target {
				tg::Either::Left((object_id, object_availability)) => {
					let node = ObjectNode {
						descendants: object_availability.subtree,
						eager: false,
						id: object_id,
						kind: None,
						local_tokens,
						parent: None,
						principal: Some(principal),
						priority,
						remote_tokens: tg::authorization::tokens::Entry::default(),
					};
					state.queue.enqueue_object(node);
				},
				tg::Either::Right((process_id, process_availability)) => {
					let descendants = Self::sync_get_availability_descendants(&availability);
					let node = ProcessNode {
						availability: Some(process_availability),
						descendants,
						eager: false,
						id: process_id,
						local_tokens,
						parent: None,
						principal: Some(principal),
						priority,
						remote_tokens: tg::authorization::tokens::Entry::default(),
					};
					state.queue.enqueue_process(node);
				},
			}
		}

		Ok(())
	}

	async fn sync_get_authorize_runner_root(
		session: &Session,
		runner: &tg::runner::Id,
		principal: &tg::Principal,
	) -> tg::Result<()> {
		if session.context.principal.is_root() {
			return Ok(());
		}
		match principal {
			tg::Principal::Runner(id) if id == runner => Ok(()),
			tg::Principal::Process(process) => {
				if let Some(entry) = session.server.index.try_get_process(process).await?
					&& let Some(sandbox) = entry.sandbox
					&& let Some(sandbox) = session.server.index.try_get_sandbox(&sandbox).await?
				{
					if sandbox.runner.as_ref() == Some(runner) {
						return Ok(());
					}
					if sandbox.runner.is_some() {
						return Err(tg::error!(unauthorized, ?principal, "unauthorized"));
					}
				}
				session
					.server
					.components
					.process
					.authorize_with_process_control_service(
						session,
						process,
						&session.context.principal,
					)
					.await
			},
			_ => Err(tg::error!(unauthorized, ?principal, "unauthorized")),
		}
	}

	async fn sync_get_input_node(
		&self,
		session: &Session,
		state: &State,
		message: tg::sync::PutNodeMessage,
	) -> tg::Result<()> {
		let (ancestor, id): (Option<(Option<tg::Id>, tg::Specifier)>, tg::Id) = match &message {
			tg::sync::PutNodeMessage::Group(message) => (
				Some((message.parent.clone(), message.specifier.clone())),
				message.id.clone().into(),
			),
			tg::sync::PutNodeMessage::Object(_) | tg::sync::PutNodeMessage::Process(_) => {
				return Err(tg::error!("invalid sync node kind"));
			},
			tg::sync::PutNodeMessage::Organization(message) => (
				Some((None, message.specifier.clone())),
				message.id.clone().into(),
			),
			tg::sync::PutNodeMessage::Sandbox(message) => (None, message.id.clone().into()),
			tg::sync::PutNodeMessage::Secret(message) => (
				Some((message.parent.clone(), message.specifier.clone())),
				message.id.clone().into(),
			),
			tg::sync::PutNodeMessage::Tag(message) => (
				Some((message.parent.clone(), message.specifier.clone())),
				message.id.clone().into(),
			),
			tg::sync::PutNodeMessage::User(message) => (
				Some((None, message.specifier.clone())),
				message.id.clone().into(),
			),
		};
		if let Some((parent, specifier)) = &ancestor {
			tangram_server_core::checkpoint!(
				session.server,
				"sync.get.input.node.ancestor",
				id = %id,
				specifier = %specifier,
			)
			.await;
			self.sync_get_input_node_ancestor(session, state, parent.as_ref(), specifier)
				.await?;
		}
		let children = if state.arg.eager {
			Vec::new()
		} else {
			match &message {
				tg::sync::PutNodeMessage::Group(message) => message.children.clone(),
				tg::sync::PutNodeMessage::Object(_)
				| tg::sync::PutNodeMessage::Process(_)
				| tg::sync::PutNodeMessage::Secret(_) => Vec::new(),
				tg::sync::PutNodeMessage::Organization(message) => message.children.clone(),
				tg::sync::PutNodeMessage::Sandbox(message) => {
					if state.arg.sandbox_processes {
						message
							.processes
							.iter()
							.cloned()
							.map(tg::Id::from)
							.collect()
					} else {
						Vec::new()
					}
				},
				tg::sync::PutNodeMessage::Tag(message) => {
					if message.target_included {
						vec![message.target.clone()]
					} else {
						Vec::new()
					}
				},
				tg::sync::PutNodeMessage::User(message) => message.children.clone(),
			}
		};
		let enqueue = {
			let mut graph = state.graph.lock().unwrap();
			if let Some((_, specifier)) = &ancestor {
				graph.resolve_local_selector(specifier, id.clone());
			}
			let mut enqueue = Vec::new();
			if !children.is_empty() {
				let mut local_tokens = graph.get_node_local_tokens(&id);
				let mut remote_tokens = graph.get_node_remote_tokens(&id);
				if let Some((_, specifier)) = &ancestor {
					let selector = tg::Selector::Specifier(specifier.clone());
					local_tokens.inherit(&state.arg.root_tokens(&selector).local_entry());
					if let Some(root) = state.arg.get.iter().find(|node| node.node == selector) {
						remote_tokens.inherit(&root.options.tokens.local_entry());
					}
				}
				for child in children {
					graph.insert_local_root(child.clone());
					graph.update_root_tokens(&child, &local_tokens, &remote_tokens);
					enqueue.push((child, local_tokens.clone(), remote_tokens.clone()));
				}
			}
			graph.update_node_local_message(message)?;
			enqueue
		};
		for (child, local_tokens, remote_tokens) in enqueue {
			state
				.queue
				.enqueue(false, child, local_tokens, remote_tokens)?;
		}
		state.progress.increment_transferred_node(&id);
		if state.graph.lock().unwrap().end_local() {
			state.queue.close();
		}

		Ok(())
	}

	async fn sync_get_input_node_ancestor(
		&self,
		session: &Session,
		state: &State,
		parent: Option<&tg::Id>,
		specifier: &tg::Specifier,
	) -> tg::Result<()> {
		let (parent, parent_specifier) = match (parent, specifier.parent()) {
			(None, None) => return Ok(()),
			(None, Some(_)) => return Err(tg::error!("the parent is missing")),
			(Some(_), None) => return Err(tg::error!("the parent is unexpected")),
			(Some(parent), Some(parent_specifier)) => (parent, parent_specifier),
		};
		if parent.kind() == tg::id::Kind::Secret {
			return Err(tg::error!("a secret cannot be a parent"));
		}
		if parent.kind() == tg::id::Kind::Tag {
			return Err(tg::error!("a tag cannot be a parent"));
		}
		if state.graph.lock().unwrap().has_local_node(parent)
			|| state
				.graph
				.lock()
				.unwrap()
				.has_local_selector(&parent_specifier)
		{
			return Ok(());
		}
		let ancestor_specifiers = specifier.ancestors().collect::<Vec<_>>();

		// Apply the ancestor policy to the immediate parent.
		match state.arg.ancestors {
			tg::node::AncestorsPull::Always => {},
			tg::node::AncestorsPull::Missing => {
				let ids = session
					.server
					.components
					.node
					.try_get_ids_for_specifiers_from_index(session, &ancestor_specifiers)
					.await?;
				let local = ids.last().cloned().flatten();
				match local {
					None => {},
					Some(local) if local == *parent => return Ok(()),
					Some(_) => return Err(tg::error!("the parent has a different ID")),
				}
			},
			tg::node::AncestorsPull::Never => {
				let mut ids = session
					.server
					.components
					.node
					.try_get_ids_for_specifiers_from_index(
						session,
						std::slice::from_ref(&parent_specifier),
					)
					.await?;
				match ids.pop().unwrap() {
					None => return Err(tg::error!("the parent does not exist")),
					Some(local) if local == *parent => return Ok(()),
					Some(_) => return Err(tg::error!("the parent has a different ID")),
				}
			},
		}

		// Request all ancestors together through the existing sync stream.
		for specifier in ancestor_specifiers {
			let inserted = state
				.graph
				.lock()
				.unwrap()
				.insert_local_selector(specifier.clone());
			if !inserted {
				continue;
			}
			let selector = tg::Selector::Specifier(specifier);
			let message = tg::sync::GetMessage::Node(tg::sync::GetNodeMessage {
				descendants: false,
				eager: state.arg.eager,
				principal: None,
				priority: tg::sync::Priority::Normal,
				selector,
				stored: false,
				tokens: tg::authorization::Tokens::default(),
			});
			state
				.sender
				.send(Ok(message))
				.await
				.map_err(|error| tg::error!(!error, "failed to send the message"))?;
		}

		Ok(())
	}
}
