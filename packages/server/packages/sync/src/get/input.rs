use {
	super::{Completion, State},
	crate::{
		Component, Graph,
		graph::{Permissions, UpdateObjectLocalArg},
	},
	futures::{
		StreamExt as _,
		stream::{BoxStream, FuturesUnordered},
	},
	std::collections::BTreeMap,
	tangram_client::{prelude::*, sync::PutRootMessage},
	tangram_index::prelude::*,
	tangram_server_core::{Session, ancestors::Paths, sync::Submission},
};

/// The initial roots that name their nodes with each specifier, and their sequence numbers.
type Selectors<'a> = BTreeMap<
	&'a tg::Specifier,
	Vec<(u64, &'a tg::sync::Root<tg::node::Arg<tg::Selector<tg::Id>>>)>,
>;

pub(super) struct SyncGetInputArg {
	/// Whether the peer can add roots.
	pub accepts_roots: bool,

	pub checkout_sender: tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
	pub index_object_sender: tokio::sync::mpsc::Sender<tg::Id>,
	pub index_process_sender: tokio::sync::mpsc::Sender<tg::Id>,
	pub source_remote: Option<String>,
	pub state: std::sync::Arc<State>,
	pub store_object_sender: tokio::sync::mpsc::Sender<super::store::ObjectNode>,
	pub store_process_sender: tokio::sync::mpsc::Sender<super::store::ProcessNode>,
	pub stream: BoxStream<'static, tg::sync::PutMessage>,
	pub trust: bool,
}

pub(super) struct SyncGetInputRootsArg<'a> {
	pub checks: async_channel::Receiver<PutRootMessage>,
	pub completions: async_channel::Receiver<(u64, tg::Result<()>)>,
	pub state: &'a State,
	pub submissions: Option<tokio::sync::mpsc::Receiver<Submission>>,
}

impl Component {
	#[tracing::instrument(level = "trace", name = "input", skip_all)]
	pub(super) async fn sync_get_input(
		&self,
		session: &Session,
		arg: SyncGetInputArg,
	) -> tg::Result<()> {
		let SyncGetInputArg {
			accepts_roots,
			checkout_sender,
			index_object_sender,
			index_process_sender,
			source_remote,
			state,
			store_object_sender,
			store_process_sender,
			mut stream,
			trust,
		} = arg;
		let clock = &session.server.clock;
		let mut ended = false;
		let mut retries = BTreeMap::new();
		let state = &state;

		// Add the initial roots before reading any messages.
		let selectors = Self::sync_get_input_initial_roots(session, state);
		while let Some(mut message) = stream.next().await {
			if let tg::sync::PutMessage::Missing(missing) = &mut message
				&& missing.ancestors.len()
					> session
						.server
						.config
						.verification
						.permissions
						.max_ancestor_hints
			{
				missing.ancestors = Vec::new();
			}
			match message {
				tg::sync::PutMessage::Node(
					message @ (tg::sync::PutNodeMessage::Group(_)
					| tg::sync::PutNodeMessage::Organization(_)
					| tg::sync::PutNodeMessage::Secret(_)
					| tg::sync::PutNodeMessage::Tag(_)
					| tg::sync::PutNodeMessage::User(_)),
				) => {
					self.sync_get_input_node(session, state, &selectors, message)
						.await?;
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Object(mut message)) => {
					retries.remove(&message.id);
					let subject = message.subject.take();
					let permissions = if state.arg.runner.is_some() {
						message.metadata = None;
						message.permissions.unwrap_or_default()
					} else {
						tg::authorization::permission::object::Set::empty()
					};
					let permissions = tg::authorization::permission::Set::Object(permissions);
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

					// Check the object's dependency keys and limits.
					data.check_dependency_keys()?;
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

					// Update the graph with data and metadata.
					let checkout =
						state.checkout_pointers && matches!(data, tg::object::Data::Blob(_));
					let metadata = message.metadata.clone();
					let arg = UpdateObjectLocalArg {
						data: Some(&data),
						metadata,
						..Default::default()
					};
					let name = (tg::Id::from(message.id.clone()), subject.clone());
					let now = clock.unix_timestamp();
					state.queue.update(|graph| {
						graph.update_object_local(&message.id, arg);
						graph.update_checkout_object(&message.id, &data)?;

						// Enqueue the children before the object is stored.
						graph.update_node_local_input(&name, permissions, now)
					})?;

					if state.arg.eager {
						// Send to the index task.
						index_object_sender.send(name.0).await.map_err(|_| {
							tg::error!("failed to send the object to the index task")
						})?;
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
							subject,
							transferred: true,
							transferred_bytes,
						};
						store_object_sender.send(node).await.map_err(|_| {
							tg::error!("failed to send the object to the store task")
						})?;
					}
				},

				tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Process(mut message)) => {
					let permissions = if state.arg.runner.is_some() {
						message.metadata = None;
						message.permissions.unwrap_or_default()
					} else {
						tg::authorization::permission::process::Set::empty()
					};
					let permissions = tg::authorization::permission::Set::Process(permissions);
					let data: tg::process::Data = deser_json::from_slice(&message.bytes)
						.map_err(|error| tg::error!(!error, "failed to deserialize the process"))?;
					data.validate_id(&message.id)?;
					let data = data.without_location();
					tangram_server_process_common::validate_process_data(&data)?;
					if let Some(children) = &message.children {
						tangram_server_process_common::validate_process_children(children)?;
					} else if message.subject.is_some() {
						// The subject would otherwise get permission on children that this side does not know about.
						return Err(tg::error!(id = %message.id, "expected the process children"));
					}
					let children = message.children.map(|children| {
						children
							.into_iter()
							.map(tg::process::data::Child::without_location)
							.collect()
					});
					let name = (tg::Id::from(message.id), message.subject.clone());
					let now = clock.unix_timestamp();
					state
						.queue
						.update(|graph| graph.update_node_local_input(&name, permissions, now))?;

					if state.arg.eager {
						// Send to the index task.
						index_process_sender.send(name.0).await.map_err(|_| {
							tg::error!("failed to send the process to the index task")
						})?;
					}

					// Let the store task publish the process to the graph after the index accepts it.
					let node = super::store::ProcessNode {
						children,
						data,
						metadata: message.metadata,
						permissions,
						subject: message.subject,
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

					let message = tg::sync::PutNodeMessage::Sandbox(message);
					self.sync_get_input_node(session, state, &selectors, message)
						.await?;
				},

				tg::sync::PutMessage::Missing(message) => match message.selector {
					tg::Selector::Specifier(specifier) => {
						state
							.queue
							.update(|graph| graph.resolve_local_selector(&specifier, None));
					},
					tg::Selector::Id(id) => {
						if let Some(remote) = &source_remote
							&& message.subject.is_none()
							&& let Ok(id) = tg::object::Id::try_from(id.clone())
							&& Self::sync_get_retry_object(
								session,
								state,
								remote,
								&id,
								&mut retries,
							)
							.await?
						{
							continue;
						}
						let name = (id, message.subject);
						let now = clock.unix_timestamp();
						state.queue.update(|graph| {
							graph.update_node_local_missing(&name, &message.ancestors, now);
						});
					},
				},

				tg::sync::PutMessage::Pending(id) => {
					let now = clock.unix_timestamp();
					state
						.queue
						.update(|graph| graph.update_node_local_pending(&id, now));
				},

				tg::sync::PutMessage::Progress(_) => (),

				tg::sync::PutMessage::Root(root) => {
					if ended || !accepts_roots {
						return Err(tg::error!("unexpected sync root"));
					}
					state.queue.update(|graph| {
						if root.sequence != graph.next_local_root() {
							return Err(tg::error!("unexpected sync root"));
						}
						graph.insert_local_root(root, false);
						Ok(())
					})?;
				},
				tg::sync::PutMessage::EndRoots => {
					if ended {
						return Err(tg::error!("unexpected end of roots"));
					}
					ended = true;
					state.queue.update(Graph::end_local_roots);
				},
				tg::sync::PutMessage::End => {
					if !ended {
						return Err(tg::error!("expected the end of roots"));
					}
					tracing::trace!("received end");
					let now = clock.unix_timestamp();
					state.queue.update(|graph| graph.end_local_input(now))?;
					return Ok(());
				},
			}
		}
		Err(tg::error!(
			code = tg::error::Code::Cancellation,
			"failed to receive the put end message"
		))
	}

	/// Add the initial roots whose nodes are known, and ask the peer for the nodes of the others.
	fn sync_get_input_initial_roots<'a>(session: &Session, state: &'a State) -> Selectors<'a> {
		let arg = &state.arg;
		let principal = &session.context.principal;
		let mut goals = BTreeMap::<_, tg::process::Availability>::new();
		let mut selectors = Selectors::new();
		state.queue.update(|graph| {
			for (sequence, root) in (0..).zip(&arg.get) {
				match &root.node.node {
					tg::Selector::Id(id) => {
						let id = id.clone();
						let root = crate::root::initial(arg, root, id, principal, sequence);
						graph.insert_local_root(root, false);
					},
					tg::Selector::Specifier(specifier) => {
						let goal = goals.entry(specifier).or_default();
						if let tg::Availability::Process(availability) = &root.availability {
							goal.merge(availability);
						}
						let roots = selectors.entry(specifier).or_default();
						roots.push((sequence, root));
					},
				}
			}
			for (specifier, goal) in goals {
				graph.insert_local_selector(specifier.clone(), true, goal);
			}
		});

		selectors
	}

	/// Add the submitted roots, check the principals of every root, and complete the submitted ones. Return the ones that complete once the rest of the sync is indexed.
	pub(super) async fn sync_get_input_roots(
		session: &Session,
		arg: SyncGetInputRootsArg<'_>,
	) -> tg::Result<BTreeMap<u64, Completion>> {
		let SyncGetInputRootsArg {
			checks,
			completions: results,
			state,
			mut submissions,
		} = arg;
		let clock = &session.server.clock;
		let mut completions = BTreeMap::<u64, Completion>::new();

		// Keep polling every check, because a pending check can hold the next slot in the read channel of LMDB.
		let mut checking = FuturesUnordered::new();
		loop {
			tokio::select! {
				Ok(root) = checks.recv() => {
					checking.push(async move {
						let result = Self::sync_get_input_check_root(session, state, &root).await;
						(root.sequence, result)
					});
				},
				Some((sequence, result)) = checking.next() => {
					let now = clock.unix_timestamp();
					state
						.queue
						.update(|graph| graph.update_local_root_checked(sequence, result, now));
				},
				result = results.recv() => {
					let Ok((sequence, result)) = result else {
						break;
					};
					if let Some(completion) = completions.remove(&sequence) {
						completion.send(result).ok();
					}
				},
				submission = async { submissions.as_mut().unwrap().recv().await }, if submissions.is_some() => {
					let Some(Submission { completion, root }) = submission else {
						submissions = None;
						state.queue.update(Graph::end_local_roots);
						continue;
					};
					let sequence = state.queue.update(|graph| {
						let sequence = graph.next_local_root();
						graph.insert_local_root(crate::root::submitted(root, sequence), true);
						sequence
					});
					completions.insert(sequence, completion);
				},
			}
		}

		Ok(completions)
	}

	/// Check that the sync can get the root for its principal. Return the permissions that the principal has on the root once other nodes of this sync arrive.
	async fn sync_get_input_check_root(
		session: &Session,
		state: &State,
		root: &PutRootMessage,
	) -> tg::Result<Permissions> {
		let server = &session.server;
		let object = root.id.kind().is_object();
		if object != matches!(root.availability, tg::Availability::Object(_)) {
			return Err(tg::error!("the availability does not match the root"));
		}
		if let Some(runner) = &state.arg.runner {
			if root.public {
				return Err(tg::error!(unauthorized, "unexpected public root"));
			}
			let principal = tg::Principal::Runner(runner.clone());
			match &root.principal {
				tg::Principal::Process(id) => {
					let mut matched = false;
					if let Some(entry) = server.index.try_get_process(id).await?
						&& let Some(sandbox) = entry.sandbox
						&& let Some(sandbox) = server.index.try_get_sandbox(&sandbox).await?
						&& let Some(holder) = sandbox.runner
					{
						if &holder != runner {
							return Err(tg::error!(unauthorized, "invalid process runner"));
						}
						matched = true;
					}
					if !matched {
						server
							.components
							.process
							.authorize_with_process_control_service(session, id, &principal)
							.await?;
					}
				},
				tg::Principal::Sandbox(id) => {
					server
						.components
						.sandbox
						.authorize_with_sandbox_control_service(session, id, &principal)
						.await?;
				},
				_ => return Err(tg::error!(unauthorized, "unexpected root principal")),
			}
		}
		if session.context.principal == root.principal {
			return Ok(Vec::new());
		}
		if state.arg.runner.is_none() && !session.context.principal.is_root() {
			return Err(tg::error!(unauthorized, "invalid pull principal"));
		}
		if !crate::names_subject(&root.id) {
			return Err(tg::error!("expected an object root or a process root"));
		}
		let permissions = match &root.availability {
			tg::Availability::Object(goal) => Graph::goal_permissions(&root.id, goal.subtree),
			tg::Availability::Process(goal) => Graph::process_goal_permissions(goal),
		};
		let subject = root.principal.to_subject();
		let permissions =
			Self::sync_get_index_permissions(session, state, &subject, &root.id, permissions).await;

		Ok(permissions)
	}

	/// Retry an outstanding object request on the same stream with the next eligible path.
	async fn sync_get_retry_object<'a>(
		session: &'a Session,
		state: &State,
		remote: &'a str,
		id: &tg::object::Id,
		retries: &mut BTreeMap<tg::object::Id, Paths<'a>>,
	) -> tg::Result<bool> {
		let mut paths = if let Some(paths) = retries.remove(id) {
			paths
		} else {
			let ancestors = {
				let graph = state.graph.lock().unwrap();
				if graph.get_object_local_availability(id).subtree {
					return Ok(false);
				}
				graph.ancestors(&id.clone().into()).to_vec()
			};
			let Some(paths) =
				Paths::try_for_remote(session, id, remote, ancestors, Some(&state.id)).await?
			else {
				return Ok(false);
			};
			paths
		};
		let Some(path) = paths.try_next().await? else {
			return Ok(false);
		};
		retries.insert(id.clone(), paths);
		let request = tg::node::Arg::new(id.clone(), path);
		let message = tg::sync::GetMessage::RetryObject(request);
		state
			.sender
			.send(Ok(message))
			.await
			.map_err(|error| tg::error!(!error, "failed to retry the object"))?;

		Ok(true)
	}

	async fn sync_get_input_node(
		&self,
		session: &Session,
		state: &State,
		selectors: &Selectors<'_>,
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
		let children = match &message {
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
		let now = session.server.clock.unix_timestamp();
		let permissions = Graph::empty_permissions(&id);
		state.progress.increment_transferred_node(&id);
		state.queue.update(|graph| {
			graph.update_node_local_message(message, &children)?;
			if let Some((_, specifier)) = &ancestor
				&& graph.resolve_local_selector(specifier, Some(&id))
			{
				let principal = &session.context.principal;
				for (sequence, root) in selectors.get(specifier).into_iter().flatten() {
					let id = id.clone();
					let root = crate::root::initial(&state.arg, root, id, principal, *sequence);
					graph.insert_local_root(root, false);
				}
			}
			graph.update_node_local_stored(&(id, None), permissions, now)
		})?;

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
			let goal = tg::process::Availability::default();
			state
				.queue
				.update(|graph| graph.insert_local_selector(specifier, false, goal));
		}

		Ok(())
	}
}
