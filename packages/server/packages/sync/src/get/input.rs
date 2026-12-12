use {
	crate::{
		Component,
		{get::State, graph::UpdateObjectLocalArg, graph::UpdateProcessLocalArg},
	},
	futures::{StreamExt as _, stream::BoxStream},
	tangram_client::prelude::*,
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
		let accepts_roots = crate::accepts_roots(&state.arg);
		let mut ended = false;
		let state = &state;
		loop {
			let message = tokio::select! {
				output = pending.next(), if !pending.is_empty() => {
					output?;
					continue;
				},
				message = stream.next() => {
					let Some(message) = message else { break; };
					message
				},
			};
			if state.roots.individual {
				let roots = &state.roots;
				use super::roots::Event;
				match message {
					tg::sync::PutMessage::Missing(message) => {
						let tg::Selector::Id(id) = message.selector else {
							return Err(tg::error!("expected an object"));
						};
						let id = id.try_into()?;
						for subject in roots.receive(&id, message.subject)? {
							roots
								.events
								.send(Event::MissingObject(
									(id.clone(), subject),
									message.tokens.clone(),
								))
								.ok();
						}
						continue;
					},
					tg::sync::PutMessage::Pending(_) => continue,
					tg::sync::PutMessage::End
					| tg::sync::PutMessage::EndRoots
					| tg::sync::PutMessage::Progress(_)
					| tg::sync::PutMessage::Root(_)
					| tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Object(_)) => {},
					tg::sync::PutMessage::Node(_) => return Err(tg::error!("expected an object")),
				}
			}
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
				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Group(message)) => {
					let message = tg::sync::PutNodeMessage::Group(message);
					self.sync_get_input_node(session, state, message).await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Object(mut message)) => {
					let subjects = state
						.roots
						.try_receive(&message.id, message.subject.take())
						.unwrap_or_default();
					if state.roots.individual && subjects.is_empty() {
						return Err(tg::error!("unsolicited object"));
					}
					let permissions = if matches!(state.arg.sync, Some(tg::sync::Join::Runner(_))) {
						message.metadata = None;
						message.permissions.unwrap_or_default()
					} else {
						tg::authorization::permission::object::Set::empty()
					};
					tangram_server_core::checkpoint!(session.server, "sync.get.input.object", id = %message.id)
						.await;

					// Deserialize the object.
					let data = if state.checkout_pointers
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
					let checkout =
						state.checkout_pointers && matches!(data, tg::object::Data::Blob(_));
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
						graph.update_checkout_object(&message.id, &data)?;
					}

					// Close the queue if necessary.
					if state.graph.lock().unwrap().end_local() {
						state.queue.close();
					}

					if eager {
						// Send to the index task.
						let node = super::index::ObjectNode {
							id: message.id.clone(),
							missing: false,
						};
						index_object_sender.send(node).await.map_err(|_| {
							tg::error!("failed to send the object to the index task")
						})?;
					} else if subjects.is_empty() || checkout {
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
							permissions,
							put: uuid::Uuid::now_v7().into_bytes(),
							storage: tg::object::storage::Set::empty(),
							subjects,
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
						if eager && let Some(children) = &data.children {
							let goal = graph.local_process_goal(&message.id.clone().into());
							let goal = crate::Graph::process_availability_for_child(&goal);
							for child in children {
								graph.require_local_process(
									&child.process.node.clone().into(),
									&goal,
								);
							}
						}
					}

					// Check if all roots are available and close the queue if so.
					if state.graph.lock().unwrap().end_local() {
						state.queue.close();
					}

					if eager {
						// Send to the index task.
						let node = super::index::ProcessNode {
							id: message.id.clone(),
							missing: false,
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
							&availability,
							&local_tokens,
							&remote_tokens,
						);
					}

					// Send to the store task.
					let node = super::store::ProcessNode {
						id: message.id,
						bytes: bytes.into(),
						metadata: message.metadata,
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
							let id = id.try_into()?;
							let tokens = tg::authorization::tokens::Entry {
								authorization: message.tokens,
							};
							state.graph.lock().unwrap().update_process_tokens(
								&id,
								&tokens,
								&tg::authorization::tokens::Entry::default(),
							);
							if pending.missing(&id.clone().into())? {
								continue;
							}
							let node = super::index::ProcessNode { id, missing: true };
							index_process_sender.send(node).await.map_err(|_| {
								tg::error!("failed to send the process to the index task")
							})?;
						},
						kind if kind.is_object() => {
							let id = id.try_into()?;
							let tokens = tg::authorization::tokens::Entry {
								authorization: message.tokens,
							};
							state.graph.lock().unwrap().update_object_tokens(
								&id,
								&tokens,
								&tg::authorization::tokens::Entry::default(),
							);
							if pending.missing(&id.clone().into())? {
								continue;
							}
							if let Some(subjects) = state.roots.try_receive(&id, message.subject) {
								for subject in subjects {
									state
										.roots
										.events
										.send(super::roots::Event::MissingObject(
											(id.clone(), subject),
											tokens.authorization.clone(),
										))
										.ok();
								}
								continue;
							}
							let node = super::index::ObjectNode { id, missing: true };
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

				tg::sync::PutMessage::Root(root) => {
					if ended || !accepts_roots {
						return Err(tg::error!("unexpected sync root"));
					}
					state
						.roots
						.events
						.send(super::roots::Event::Add(root))
						.map_err(|_| tg::error!("the roots closed"))?;
				},
				tg::sync::PutMessage::EndRoots => {
					if ended {
						return Err(tg::error!("unexpected end of roots"));
					}
					ended = true;
					state
						.roots
						.events
						.send(super::roots::Event::End)
						.map_err(|_| tg::error!("the roots closed"))?;
				},
				tg::sync::PutMessage::End => {
					if !ended {
						return Err(tg::error!("expected the end of roots"));
					}
					if state.roots.individual && state.get_sender.lock().unwrap().is_some() {
						return Err(tg::error!(
							"received the put end message before the roots completed"
						));
					}
					pending.finish().await?;
					tracing::trace!("received end");
					return Ok(());
				},
			}
		}
		Err(tg::error!(
			code = tg::error::Code::Cancellation,
			"failed to receive the put end message"
		))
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
		let children = |message: &tg::sync::PutNodeMessage| match message {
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
		};
		let mut pending = std::collections::VecDeque::from(children(&message));
		let enqueue = {
			let mut graph = state.graph.lock().unwrap();
			if let Some((_, specifier)) = &ancestor {
				graph.resolve_local_selector(specifier, id.clone());
			}
			let mut enqueue = Vec::new();
			if !pending.is_empty() {
				let mut local_tokens = graph.get_node_local_tokens(&id);
				let mut remote_tokens = graph.get_node_remote_tokens(&id);
				if let Some((_, specifier)) = &ancestor {
					let selector = tg::Selector::Specifier(specifier.clone());
					local_tokens.inherit(&state.arg.root_tokens(&selector).local_entry());
					for root in state
						.arg
						.get
						.iter()
						.filter(|root| root.node.node == selector)
					{
						if let tg::Availability::Process(goal) = &root.availability {
							graph.require_local_process(&id, goal);
						}
						local_tokens.inherit(&root.tokens.local_entry());
						remote_tokens.inherit(&root.node.options.tokens.local_entry());
					}
				}
				let goal = graph.local_process_goal(&id);
				while let Some(child) = pending.pop_front() {
					if let Some(message) = graph.require_local_process(&child, &goal) {
						pending.extend(children(message));
					}
					if state.arg.eager {
						continue;
					}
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
				process: tg::process::Availability::default(),
				kind: None,
				subject: None,
				descendants: false,
				eager: state.arg.eager,
				priority: tg::sync::Priority::Normal,
				selector,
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
