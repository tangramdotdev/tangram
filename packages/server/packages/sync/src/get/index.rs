use {
	crate::{
		Component,
		get::{Requester, State},
		graph::{Graph, Node, NodeKey, Root, UpdateObjectLocalArg, UpdateProcessLocalArg},
	},
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _},
	num::ToPrimitive as _,
	std::{
		collections::{BTreeSet, HashMap, HashSet},
		ops::ControlFlow,
		sync::{Arc, Mutex},
		time::{Duration, Instant},
	},
	tangram_cache::prelude::*,
	tangram_client::prelude::*,
	tangram_futures::{stream::TryExt as _, task::Stopper},
	tangram_index::prelude::*,
	tangram_server_core::Session,
	tokio_stream::wrappers::ReceiverStream,
};

pub struct ObjectNode {
	pub id: tg::object::Id,
	pub missing: bool,
	pub requesters: Vec<Requester>,
}

pub struct ProcessNode {
	pub id: tg::process::Id,
	pub missing: bool,
	pub requesters: Vec<Requester>,
}

#[derive(Clone, Copy)]
struct IndexCreateArgs<'a> {
	per_subject: bool,
	principal: &'a tg::Principal,
	public: bool,
	roots: Option<&'a [tg::Id]>,
}

impl Component {
	pub(super) async fn sync_get_index(
		&self,
		session: &Session,
		state: Arc<State>,
		checkout_sender: tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		index_object_receiver: tokio::sync::mpsc::Receiver<ObjectNode>,
		index_process_receiver: tokio::sync::mpsc::Receiver<ProcessNode>,
	) -> tg::Result<()> {
		// Create the retry queue.
		let capacity = session.server.config.sync.get.channel_capacity;
		let (retry_sender, mut retry_receiver) =
			tokio::sync::mpsc::channel::<tg::Either<ObjectNode, ProcessNode>>(capacity);

		// Create the objects future.
		let object_batch_size = session.server.config.sync.get.index.object_batch_size;
		let object_batch_timeout = session.server.config.sync.get.index.object_batch_timeout;
		let object_concurrency = session.server.config.sync.get.index.object_concurrency;
		let object_retry_sender = retry_sender.clone();
		let object_checkout_sender = checkout_sender.clone();
		let object_component = self.clone();
		let object_session = session.clone();
		let object_state = state.clone();
		let objects_future = tokio_stream::StreamExt::chunks_timeout(
			ReceiverStream::new(index_object_receiver),
			object_batch_size,
			object_batch_timeout,
		)
		.map(Ok)
		.try_for_each_concurrent(object_concurrency, move |nodes| {
			let checkout_sender = object_checkout_sender.clone();
			let retry_sender = object_retry_sender.clone();
			let component = object_component.clone();
			let session = object_session.clone();
			let state = object_state.clone();
			async move {
				component
					.sync_get_index_object_batch(
						&session,
						&state,
						&checkout_sender,
						nodes,
						Some(&retry_sender),
					)
					.await
			}
		});

		// Create the processes future.
		let process_batch_size = session.server.config.sync.get.index.process_batch_size;
		let process_batch_timeout = session.server.config.sync.get.index.process_batch_timeout;
		let process_concurrency = session.server.config.sync.get.index.process_concurrency;
		let process_retry_sender = retry_sender.clone();
		let process_component = self.clone();
		let process_session = session.clone();
		let process_state = state.clone();
		let processes_future = tokio_stream::StreamExt::chunks_timeout(
			ReceiverStream::new(index_process_receiver),
			process_batch_size,
			process_batch_timeout,
		)
		.map(Ok)
		.try_for_each_concurrent(process_concurrency, move |nodes| {
			let retry_sender = process_retry_sender.clone();
			let component = process_component.clone();
			let session = process_session.clone();
			let state = process_state.clone();
			async move {
				component
					.sync_get_index_process_batch(&session, &state, nodes, Some(&retry_sender))
					.await
			}
		});

		// Create the retries future.
		drop(retry_sender);
		let retries_future = async {
			while let Some(node) = retry_receiver.recv().await {
				// Drain the retry queue.
				let mut objects = Vec::new();
				let mut processes = Vec::new();
				match node {
					tg::Either::Left(node) => objects.push(node),
					tg::Either::Right(node) => processes.push(node),
				}
				while let Ok(node) = retry_receiver.try_recv() {
					match node {
						tg::Either::Left(node) => objects.push(node),
						tg::Either::Right(node) => processes.push(node),
					}
				}

				// Index before retrying the nodes.
				for node in &objects {
					tangram_server_core::checkpoint!(session.server, "sync.get.index.object.retry", id = %node.id)
						.await;
				}
				for node in &processes {
					tangram_server_core::checkpoint!(session.server, "sync.get.index.process.retry", id = %node.id)
						.await;
				}
				session
					.server
					.components
					.indexer
					.index(session, tg::index::Arg::default())
					.await
					.map_err(|error| tg::error!(!error, "failed to index"))?
					.try_last()
					.await
					.map_err(|error| tg::error!(!error, "failed to index"))?;

				// Retry the nodes.
				let objects_future = async {
					if objects.is_empty() {
						return Ok(());
					}
					self.sync_get_index_object_batch(
						session,
						&state,
						&checkout_sender,
						objects,
						None,
					)
					.await
				};
				let processes_future = async {
					if processes.is_empty() {
						return Ok(());
					}
					self.sync_get_index_process_batch(session, &state, processes, None)
						.await
				};
				futures::try_join!(objects_future, processes_future)?;
			}

			Ok(())
		};

		// Join the objects, processes, and retries futures.
		futures::try_join!(objects_future, processes_future, retries_future)?;

		Ok(())
	}

	pub(super) async fn sync_get_index_object_batch(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		nodes: Vec<ObjectNode>,
		retry_sender: Option<&tokio::sync::mpsc::Sender<tg::Either<ObjectNode, ProcessNode>>>,
	) -> tg::Result<()> {
		if state.runner.is_some() {
			return self
				.sync_get_index_runner_object_batch(session, state, nodes, retry_sender)
				.await;
		}
		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.get.index.object.filter", id = %node.id).await;
		}

		// Separate the available nodes. Missing nodes still need the local index as a fallback.
		let (available_nodes, nodes): (Vec<_>, Vec<_>) = {
			let graph = state.graph.lock().unwrap();
			nodes.into_iter().partition(|node| {
				!node.missing && graph.get_object_local_availability(&node.id).subtree
			})
		};
		for node in available_nodes {
			if Self::sync_get_checkout_pointers_enabled(session, false) {
				self.sync_get_queue_checkout_object(
					session,
					state,
					checkout_sender,
					node.id.clone(),
				)
				.await?;
			}
			Self::sync_get_index_send_object_available(state, &node.id).await?;
		}
		if nodes.is_empty() {
			Self::sync_get_index_close_queue_if_end(state);

			return Ok(());
		}

		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.get.index.object", id = %node.id)
				.await;
		}

		// Get the ids.
		let ids = nodes.iter().map(|node| node.id.clone()).collect::<Vec<_>>();

		// Authorize and touch the objects, then get their storage and metadata.
		let (outputs, permissions) = self
			.sync_get_touch_authorized_objects(session, &state.graph, &state.id, &ids)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch and get object metadata"))?;

		for ((node, output), permissions) in
			std::iter::zip(std::iter::zip(nodes, outputs), permissions)
		{
			// Send a missing object to the retry queue.
			if node.missing
				&& output.is_none()
				&& let Some(retry_sender) = retry_sender
			{
				retry_sender
					.send(tg::Either::Left(node))
					.await
					.map_err(|_| tg::error!("failed to send the object to the retry queue"))?;
				continue;
			}

			// Update the graph.
			let arg = UpdateObjectLocalArg {
				data: None,
				id: &node.id,
				marked: None,
				metadata: output.as_ref().map(|object| object.metadata.clone()),
				permissions,
				put: None,
				requested: None,
				storage: output.as_ref().map(|object| object.storage),
			};
			state.graph.lock().unwrap().update_object_local(arg);
			let mut availability = state
				.graph
				.lock()
				.unwrap()
				.get_object_local_availability(&node.id);

			// Send the object's availability.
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
				Self::sync_get_index_send_object_available(state, &node.id).await?;
			}

			if node.missing {
				// Wait for an incoming sync to supply the missing object.
				let entry = state
					.graph
					.lock()
					.unwrap()
					.get_node_local_tokens(&tg::Id::from(node.id.clone()));
				let stored = if output.is_none() {
					tangram_server_core::checkpoint!(session.server, "sync.get.index.object.wait", id = %node.id)
						.await;
					let tokens = tg::authorization::Tokens::with_local_entry(entry.clone());
					let resource = tg::Referent::with_node_and_tokens(node.id.clone(), tokens);
					let permissions = tg::authorization::permission::Set::Object(
						tg::authorization::permission::object::Set::NODE,
					);
					let storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
					let output = session
						.verify(resource, permissions, storage, Some(&state.id))
						.await?
						.check_exhaustion()?;
					if output.outcome == tangram_server_core::authorization::Outcome::Satisfied {
						state.graph.lock().unwrap().update_node_local_verified(
							&node.id.clone().into(),
							output.permissions,
							output.storage,
						)?;
						self.sync_get_index_touch_object(session, state, &node.id)
							.await?
					} else {
						false
					}
				} else {
					false
				};

				// If the object is not stored, then error.
				if output.is_none() && !stored {
					return Err(tg::error!(id = %node.id, "failed to find the object"));
				}
				availability = state
					.graph
					.lock()
					.unwrap()
					.get_object_local_availability(&node.id);

				if availability.subtree {
					Self::sync_get_index_send_object_available(state, &node.id).await?;
				}

				// Increment the progress, because the sender did not transfer the verified object.
				let metadata = state
					.graph
					.lock()
					.unwrap()
					.get_object_local_metadata(&node.id);
				let (objects, bytes) = metadata.map_or((1, 0), |metadata| {
					if availability.subtree {
						let objects = metadata.subtree.count.unwrap_or(1);
						let bytes = metadata.subtree.size.unwrap_or(metadata.node.size);
						(objects, bytes)
					} else {
						(1, metadata.node.size)
					}
				});
				state.progress.increment_skipped(0, objects, bytes);

				// If the object's subtree is unavailable, then enqueue the children.
				if !availability.subtree {
					// Get the object.
					let bytes = session
						.server
						.components
						.object
						.try_get_object_local_with_server(&session.server, &node.id, false)
						.await
						.map_err(
							|error| tg::error!(!error, id = %node.id, "failed to get the object locally"),
						)?
						.ok_or_else(|| tg::error!(id = %node.id, "expected the object to exist"))?
						.bytes;
					let data = tg::object::Data::deserialize(node.id.kind(), bytes).map_err(
						|error| tg::error!(!error, id = %node.id, "failed to deserialize the object"),
					)?;

					// Update the graph.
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
						&& matches!(&data, tg::object::Data::Blob(_))
					{
						let node = super::checkout::ObjectNode {
							bytes: None,
							id: node.id.unwrap_blob_ref().clone(),
							metadata: output.as_ref().map(|object| object.metadata.clone()),
						};
						checkout_sender.send(node).await.map_err(|_| {
							tg::error!("failed to send the blob to the checkout task")
						})?;
					}

					// Enqueue the children.
					let remote_tokens = state
						.graph
						.lock()
						.unwrap()
						.get_node_remote_tokens(&tg::Id::from(node.id.clone()));
					Self::sync_get_enqueue_object_children(
						state,
						&node.id,
						&data,
						None,
						&entry,
						&remote_tokens,
					);
					if state
						.graph
						.lock()
						.unwrap()
						.get_object_local_availability(&node.id)
						.subtree
					{
						Self::sync_get_index_send_object_available(state, &node.id).await?;
					}
				}
			}
		}

		Self::sync_get_index_close_queue_if_end(state);

		Ok(())
	}

	async fn sync_get_index_runner_object_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ObjectNode>,
		retry_sender: Option<&tokio::sync::mpsc::Sender<tg::Either<ObjectNode, ProcessNode>>>,
	) -> tg::Result<()> {
		for node in nodes {
			let mut retry_requesters = Vec::new();
			for requester in node.requesters {
				let result = self
					.sync_get_index_runner_object_requester(session, state, &node.id, &requester)
					.await;
				match result {
					Ok(true) => {},
					Ok(false) => {
						if retry_sender.is_some() {
							retry_requesters.push(requester);
						} else {
							let error =
								tg::error!(missing, id = %node.id, "failed to find the object");
							self.sync_get_index_fail_roots(
								state,
								&node.id.clone().into(),
								&requester.principal,
								error,
							)
							.await;
						}
					},
					Err(error) => {
						self.sync_get_index_fail_roots(
							state,
							&node.id.clone().into(),
							&requester.principal,
							error,
						)
						.await;
					},
				}
			}
			if !retry_requesters.is_empty()
				&& let Some(retry_sender) = retry_sender
			{
				let retry_node = ObjectNode {
					id: node.id,
					missing: node.missing,
					requesters: retry_requesters,
				};
				retry_sender
					.send(tg::Either::Left(retry_node))
					.await
					.map_err(|_| tg::error!("failed to send the object to the retry queue"))?;
			}
		}

		Ok(())
	}

	async fn sync_get_index_runner_object_requester(
		&self,
		session: &Session,
		state: &State,
		id: &tg::object::Id,
		requester: &Requester,
	) -> tg::Result<bool> {
		let required = match &requester.availability {
			tg::Availability::Object(availability) => availability.clone(),
			tg::Availability::Process(_) => tg::object::Availability { subtree: true },
		};
		let subject = Graph::principal_subject(&requester.principal);
		let available = {
			let mut graph = state.graph.lock().unwrap();
			Self::sync_get_try_verify_same_sync_object_tokens(
				session,
				state,
				&mut graph,
				id,
				&requester.principal,
				&requester.local_tokens,
			);
			graph.is_object_available_for_subject(id, subject.as_ref(), &required)
		};
		if available {
			if required.subtree {
				Self::sync_get_index_send_object_available(state, id).await?;
			}
			state.flush_notify.notify_one();
			return Ok(true);
		}
		let context = tangram_server_core::context::Context {
			principal: requester.principal.clone(),
			..session.context.clone()
		};
		let root_session = session.server.session(&context);
		let tokens = tg::authorization::Tokens::with_local_entry(requester.local_tokens.clone());
		let resource = tg::Referent::with_node_and_tokens(id.clone(), tokens);
		let permissions = tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		);
		let storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
		let verified = root_session
			.verify(resource, permissions, storage, Some(&state.id))
			.await?
			.check_exhaustion()?;
		if verified.outcome != tangram_server_core::authorization::Outcome::Satisfied {
			return Ok(false);
		}
		let mut touched_objects = session
			.server
			.components
			.object
			.touch_authorized_objects(
				&root_session,
				std::slice::from_ref(id),
				std::slice::from_ref(&verified.permissions),
			)
			.await?;
		let touched = touched_objects.pop().flatten();
		let verified_storage = match verified.storage {
			tg::storage::Set::Object(storage) => storage,
			tg::storage::Set::Process(_) => return Err(tg::error!("expected object storage")),
		};
		let available = {
			let mut graph = state.graph.lock().unwrap();
			let storage = touched
				.as_ref()
				.map_or(verified_storage, |object| object.storage | verified_storage);
			let arg = UpdateObjectLocalArg {
				data: None,
				id,
				marked: None,
				metadata: touched.map(|object| object.metadata),
				permissions: None,
				put: None,
				requested: None,
				storage: Some(storage),
			};
			graph.update_object_local(arg);
			if let (Some(subject), tg::authorization::permission::Set::Object(object_permissions)) =
				(&subject, verified.permissions)
			{
				graph.update_object_subject_permissions(id, subject, object_permissions);
			}
			graph.is_object_available_for_subject(id, subject.as_ref(), &required)
		};
		if available {
			if required.subtree {
				Self::sync_get_index_send_object_available(state, id).await?;
			}
			state.flush_notify.notify_one();
		} else if required.subtree {
			let bytes = session
				.server
				.components
				.object
				.try_get_object_local_with_server(&session.server, id, false)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to get the object locally"))?
				.ok_or_else(|| tg::error!(%id, "expected the object to exist"))?
				.bytes;
			let data = tg::object::Data::deserialize(id.kind(), bytes)
				.map_err(|error| tg::error!(!error, %id, "failed to deserialize the object"))?;
			let arg = UpdateObjectLocalArg {
				data: Some(&data),
				id,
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
				id,
				&data,
				None,
				&requester.local_tokens,
				&empty_remote,
				Some(&requester.principal),
				requester.priority,
			);
		}
		Ok(true)
	}

	async fn sync_get_index_runner_process_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ProcessNode>,
		retry_sender: Option<&tokio::sync::mpsc::Sender<tg::Either<ObjectNode, ProcessNode>>>,
	) -> tg::Result<()> {
		for node in nodes {
			let mut retry_requesters = Vec::new();
			for requester in node.requesters {
				let result = self
					.sync_get_index_runner_process_requester(session, state, &node.id, &requester)
					.await;
				match result {
					Ok(true) => {},
					Ok(false) => {
						if retry_sender.is_some() {
							retry_requesters.push(requester);
						} else {
							let error =
								tg::error!(missing, id = %node.id, "failed to find the process");
							self.sync_get_index_fail_roots(
								state,
								&node.id.clone().into(),
								&requester.principal,
								error,
							)
							.await;
						}
					},
					Err(error) => {
						self.sync_get_index_fail_roots(
							state,
							&node.id.clone().into(),
							&requester.principal,
							error,
						)
						.await;
					},
				}
			}
			if !retry_requesters.is_empty()
				&& let Some(retry_sender) = retry_sender
			{
				let retry_node = ProcessNode {
					id: node.id,
					missing: node.missing,
					requesters: retry_requesters,
				};
				retry_sender
					.send(tg::Either::Right(retry_node))
					.await
					.map_err(|_| tg::error!("failed to send the process to the retry queue"))?;
			}
		}

		Ok(())
	}

	async fn sync_get_index_runner_process_requester(
		&self,
		session: &Session,
		state: &State,
		id: &tg::process::Id,
		requester: &Requester,
	) -> tg::Result<bool> {
		let required = match &requester.availability {
			tg::Availability::Process(availability) => availability.clone(),
			tg::Availability::Object(_) => Self::sync_get_default_process_availability(&state.arg),
		};
		let subject = Graph::principal_subject(&requester.principal);
		let current = {
			let mut graph = state.graph.lock().unwrap();
			Self::sync_get_try_verify_same_sync_process_tokens(
				session,
				state,
				&mut graph,
				id,
				&requester.principal,
				&requester.local_tokens,
			);
			graph.process_availability_for_subject(id, subject.as_ref())
		};
		if let Some(availability) = current
			&& Graph::process_availability_satisfies(&availability, &required)
		{
			Self::sync_get_index_send_process_available(state, id, &availability).await?;
			state.flush_notify.notify_one();
			return Ok(true);
		}
		let context = tangram_server_core::context::Context {
			principal: requester.principal.clone(),
			..session.context.clone()
		};
		let root_session = session.server.session(&context);
		let tokens = tg::authorization::Tokens::with_local_entry(requester.local_tokens.clone());
		let resource = tg::Referent::with_node_and_tokens(id.clone(), tokens);
		let permissions = Self::sync_get_process_permissions_for_availability(&required);
		let storage = tg::storage::Set::Process(tg::process::storage::Set::NODE);
		let verified = root_session
			.verify(resource, permissions, storage, Some(&state.id))
			.await?
			.check_exhaustion()?;
		if verified.outcome != tangram_server_core::authorization::Outcome::Satisfied {
			return Ok(false);
		}
		let mut touched_processes = session
			.server
			.components
			.process
			.touch_authorized_processes_with_data(
				&root_session,
				std::slice::from_ref(id),
				std::slice::from_ref(&verified.permissions),
			)
			.await?;
		let Some((process, Some(mut data))) = touched_processes.pop().flatten() else {
			return Ok(false);
		};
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
				.set_process_children_from_index(&root_session, id, process.set.children, &mut data)
				.await?;
		}
		let verified_storage = match verified.storage {
			tg::storage::Set::Process(storage) => storage,
			tg::storage::Set::Object(_) => return Err(tg::error!("expected process storage")),
		};
		let current = {
			let mut graph = state.graph.lock().unwrap();
			let arg = UpdateProcessLocalArg {
				data: Some(&data),
				id,
				marked: None,
				metadata: Some(process.metadata.clone()),
				permissions: None,
				requested: None,
				storage: Some(process.storage | verified_storage),
			};
			graph.update_process_local(arg);
			if let (
				Some(subject),
				tg::authorization::permission::Set::Process(process_permissions),
			) = (&subject, verified.permissions)
			{
				graph.update_process_subject_permissions(id, subject, process_permissions);
			}
			graph.process_availability_for_subject(id, subject.as_ref())
		};
		if let Some(availability) = &current {
			Self::sync_get_index_send_process_available(state, id, availability).await?;
		}
		let available = current
			.as_ref()
			.is_some_and(|current| Graph::process_availability_satisfies(current, &required));
		if available {
			state.flush_notify.notify_one();
		} else {
			let empty_remote = tg::authorization::tokens::Entry::default();
			Self::sync_get_enqueue_process_children_with_principal(
				state,
				id,
				&data,
				current.as_ref(),
				&required,
				&requester.local_tokens,
				&empty_remote,
				Some(&requester.principal),
				requester.priority,
			);
		}
		Ok(true)
	}

	async fn sync_get_index_fail_roots(
		&self,
		state: &State,
		id: &tg::Id,
		principal: &tg::Principal,
		error: tg::Error,
	) {
		let tg::Either::Left(error) = error.to_data_or_id() else {
			unreachable!()
		};
		let failed = state
			.graph
			.lock()
			.unwrap()
			.fail_roots_depending_on(id, Some(principal));
		for root in failed {
			let message = tg::sync::GetMessage::Root(tg::sync::GetRootMessage {
				error: Some(error.clone()),
				id: root.id,
				sequence: root.sequence,
			});
			state.sender.send(Ok(message)).await.ok();
		}
	}

	async fn sync_get_index_touch_object(
		&self,
		session: &Session,
		state: &State,
		id: &tg::object::Id,
	) -> tg::Result<bool> {
		let (mut objects, mut permissions) = self
			.sync_get_touch_authorized_objects(
				session,
				&state.graph,
				&state.id,
				std::slice::from_ref(id),
			)
			.await?;
		let Some(permissions) = permissions.pop().flatten() else {
			return Ok(false);
		};
		let required = tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		);
		if !permissions.contains(required) {
			return Ok(false);
		}
		if let Some(object) = objects.pop().flatten() {
			let arg = UpdateObjectLocalArg {
				data: None,
				id,
				marked: None,
				metadata: Some(object.metadata),
				permissions: Some(permissions),
				put: None,
				requested: None,
				storage: Some(object.storage),
			};
			state.graph.lock().unwrap().update_object_local(arg);
		}
		let stored = session
			.server
			.components
			.object
			.try_get_object_local_with_server(&session.server, id, false)
			.await?
			.is_some();
		Ok(stored)
	}

	pub(super) async fn sync_get_index_send_object_available(
		state: &State,
		id: &tg::object::Id,
	) -> tg::Result<()> {
		let message = tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Object(
			tg::sync::GetAvailableObjectMessage { id: id.clone() },
		));
		state
			.sender
			.send(Ok(message))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the available message"))?;

		Ok(())
	}

	pub(super) async fn sync_get_index_process_batch(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ProcessNode>,
		retry_sender: Option<&tokio::sync::mpsc::Sender<tg::Either<ObjectNode, ProcessNode>>>,
	) -> tg::Result<()> {
		if state.runner.is_some() {
			return self
				.sync_get_index_runner_process_batch(session, state, nodes, retry_sender)
				.await;
		}
		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.get.index.process.filter", id = %node.id).await;
		}

		// Separate the available nodes. Missing nodes still need the local index as a fallback.
		let (available_nodes, nodes): (Vec<_>, Vec<_>) = {
			let graph = state.graph.lock().unwrap();
			nodes.into_iter().partition(|node| {
				if node.missing {
					return false;
				}
				let availability = graph.get_process_local_availability(&node.id);

				graph.process_available(&availability)
			})
		};
		for node in available_nodes {
			let availability = state
				.graph
				.lock()
				.unwrap()
				.get_process_local_availability(&node.id);
			Self::sync_get_index_send_process_available(state, &node.id, &availability).await?;
		}
		if nodes.is_empty() {
			Self::sync_get_index_close_queue_if_end(state);

			return Ok(());
		}

		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.get.index.process", id = %node.id)
				.await;
		}

		// Get the ids.
		let ids = nodes.iter().map(|node| node.id.clone()).collect::<Vec<_>>();

		// Authorize and touch the processes, then get their storage and metadata.
		let arg = super::SyncGetTouchAuthorizedProcessesWithDataArg {
			graph: &state.graph,
			ids: &ids,
			sync: &state.id,
			sync_arg: &state.arg,
		};
		let (mut outputs, permissions) = self
			.sync_get_touch_authorized_processes_with_data(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch and get process metadata"))?;
		if state.arg.process_children {
			for (id, output) in std::iter::zip(&ids, &mut outputs) {
				let Some((process, data)) = output else {
					continue;
				};
				let children_set = process.set.children;
				session
					.server
					.components
					.process
					.set_process_children_from_index(session, id, children_set, data)
					.await?;
			}
		}

		for ((node, output), permissions) in
			std::iter::zip(std::iter::zip(nodes, outputs), permissions)
		{
			// Send a missing process to the retry queue.
			if node.missing
				&& output.is_none()
				&& let Some(retry_sender) = retry_sender
			{
				retry_sender
					.send(tg::Either::Right(node))
					.await
					.map_err(|_| tg::error!("failed to send the process to the retry queue"))?;
				continue;
			}

			// Update the graph.
			let arg = UpdateProcessLocalArg {
				data: output.as_ref().map(|(_, data)| data),
				id: &node.id,
				marked: None,
				metadata: output.as_ref().map(|(process, _)| process.metadata.clone()),
				permissions,
				requested: None,
				storage: output.as_ref().map(|(process, _)| process.storage),
			};
			state.graph.lock().unwrap().update_process_local(arg);
			let mut availability = state
				.graph
				.lock()
				.unwrap()
				.get_process_local_availability(&node.id);

			// Send the process's availability.
			Self::sync_get_index_send_process_available(state, &node.id, &availability).await?;

			if node.missing {
				// Wait for an incoming sync to supply the missing process.
				let output = if output.is_none() {
					tangram_server_core::checkpoint!(session.server, "sync.get.index.process.wait", id = %node.id)
						.await;
					let entry = state
						.graph
						.lock()
						.unwrap()
						.get_node_local_tokens(&tg::Id::from(node.id.clone()));
					let tokens = tg::authorization::Tokens::with_local_entry(entry);
					let resource = tg::Referent::with_node_and_tokens(node.id.clone(), tokens);
					let permissions = Self::sync_get_process_permissions(&state.arg);
					let storage = tg::storage::Set::Process(tg::process::storage::Set::NODE);
					let output = session
						.verify(resource, permissions, storage, Some(&state.id))
						.await?
						.check_exhaustion()?;
					if output.outcome == tangram_server_core::authorization::Outcome::Satisfied {
						state.graph.lock().unwrap().update_node_local_verified(
							&node.id.clone().into(),
							output.permissions,
							output.storage,
						)?;
						self.sync_get_index_touch_process(session, state, &node.id)
							.await?
					} else {
						None
					}
				} else {
					output
				};

				// If the process is not stored, then error.
				let Some((process, data)) = &output else {
					return Err(tg::error!(id = %node.id, "failed to find the process"));
				};
				availability = state
					.graph
					.lock()
					.unwrap()
					.get_process_local_availability(&node.id);
				Self::sync_get_index_send_process_available(state, &node.id, &availability).await?;

				// Increment the progress, because the sender did not transfer the verified process.
				Self::sync_get_increment_skipped_process(state, &availability, &process.metadata);

				// Update the graph.
				let arg = UpdateProcessLocalArg {
					data: Some(data),
					id: &node.id,
					marked: None,
					metadata: None,
					permissions: None,
					requested: None,
					storage: None,
				};
				state.graph.lock().unwrap().update_process_local(arg);

				// Enqueue the children.
				let id = tg::Id::from(node.id.clone());
				let (local_tokens, remote_tokens) = {
					let graph = state.graph.lock().unwrap();
					(
						graph.get_node_local_tokens(&id),
						graph.get_node_remote_tokens(&id),
					)
				};
				Self::sync_get_enqueue_process_children(
					state,
					&node.id,
					data,
					Some(&availability),
					&local_tokens,
					&remote_tokens,
				);
			}
		}

		Self::sync_get_index_close_queue_if_end(state);

		Ok(())
	}

	async fn sync_get_index_touch_process(
		&self,
		session: &Session,
		state: &State,
		id: &tg::process::Id,
	) -> tg::Result<Option<(tangram_index::process::Process, tg::process::Data)>> {
		let arg = super::SyncGetTouchAuthorizedProcessesWithDataArg {
			graph: &state.graph,
			ids: std::slice::from_ref(id),
			sync: &state.id,
			sync_arg: &state.arg,
		};
		let (mut outputs, mut permissions) = self
			.sync_get_touch_authorized_processes_with_data(session, arg)
			.await?;
		let permissions = permissions.pop().flatten();
		let Some((process, mut data)) = outputs.pop().flatten() else {
			return Ok(None);
		};
		if state.arg.process_children {
			session
				.server
				.components
				.process
				.set_process_children_from_index(session, id, process.set.children, &mut data)
				.await?;
		}
		let arg = UpdateProcessLocalArg {
			data: Some(&data),
			id,
			marked: None,
			metadata: Some(process.metadata.clone()),
			permissions,
			requested: None,
			storage: Some(process.storage),
		};
		state.graph.lock().unwrap().update_process_local(arg);
		let output = (process, data);

		Ok(Some(output))
	}

	pub(super) async fn sync_get_index_send_process_available(
		state: &State,
		id: &tg::process::Id,
		availability: &tg::process::Availability,
	) -> tg::Result<()> {
		if !Graph::process_any_available(availability) {
			return Ok(());
		}
		let message = tg::sync::GetMessage::Available(tg::sync::GetAvailableMessage::Process(
			tg::sync::GetAvailableProcessMessage {
				id: id.clone(),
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
		));
		state
			.sender
			.send(Ok(message))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the available message"))?;

		Ok(())
	}

	fn sync_get_index_close_queue_if_end(state: &State) {
		if state.graph.lock().unwrap().end_local() {
			state.queue.close();
		}
	}

	pub(super) async fn sync_get_roots_task(
		&self,
		session: &Session,
		state: &State,
		stopper: Stopper,
	) -> tg::Result<()> {
		let linger_time_to_live = session.server.config.sync.get.linger_time_to_live;
		let linger_capacity = session.server.config.sync.get.linger_capacity;
		let gc_period =
			(linger_time_to_live / 4).clamp(Duration::from_secs(1), Duration::from_secs(15));
		let mut gc_interval = tokio::time::interval(gc_period);
		gc_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		let mut waiting_index = Vec::<u64>::new();
		let mut queued_index = Vec::<u64>::new();
		let mut index_wait = None::<futures::future::BoxFuture<'static, tg::Result<()>>>;
		let mut check_complete = true;

		loop {
			if check_complete {
				check_complete = false;
				let complete = state.graph.lock().unwrap().take_complete_roots();
				if !complete.is_empty() {
					let written = self
						.sync_get_index_put_roots(session, state, complete, &stopper)
						.await?;
					if stopper.stopped() {
						return Ok(());
					}
					if !written.is_empty() {
						if index_wait.is_some() {
							queued_index.extend(written);
						} else {
							waiting_index.extend(written);
							let session = session.clone();
							let sync = state.id.clone();
							index_wait =
								Some(Self::sync_get_index_wait_roots(session, sync).boxed());
						}
					}
					check_complete = true;
				}
			}
			tokio::select! {
				biased;
				() = stopper.wait() => {
					break;
				},
				result = async { index_wait.as_mut().unwrap().await }, if index_wait.is_some() => {
					index_wait = None;
					result?;
					let now = Instant::now();
					{
						let mut graph = state.graph.lock().unwrap();
						for sequence in waiting_index.drain(..) {
							graph.mark_root_indexed(sequence, now);
						}
						graph.gc(now, linger_time_to_live, linger_capacity);
					}
					if !queued_index.is_empty() {
						std::mem::swap(&mut waiting_index, &mut queued_index);
						let session = session.clone();
						let sync = state.id.clone();
						index_wait = Some(Self::sync_get_index_wait_roots(session, sync).boxed());
					}
				},
				() = std::future::ready(()), if check_complete => {},
				() = state.flush_notify.notified() => {
					check_complete = true;
				},
				_ = gc_interval.tick() => {
					state
						.graph
						.lock()
						.unwrap()
						.gc(Instant::now(), linger_time_to_live, linger_capacity);
				},
			}
		}

		Ok(())
	}

	async fn sync_get_index_put_roots(
		&self,
		session: &Session,
		state: &State,
		roots: Vec<Root>,
		stopper: &Stopper,
	) -> tg::Result<Vec<u64>> {
		session
			.server
			.cache
			.flush()
			.await
			.map_err(|error| tg::error!(!error, "failed to flush the cache"))?;

		let options = session.server.config.sync.retry.clone().into();
		let mut written = Vec::with_capacity(roots.len());
		for root in roots {
			let result = tangram_futures::retry(&options, || {
				self.sync_get_index_put_root_attempt(session, &state.graph, &state.id, &root)
			})
			.await;
			if stopper.stopped() {
				continue;
			}
			let error = match result {
				Ok(()) => {
					written.push(root.sequence);
					None
				},
				Err(error) => {
					state.graph.lock().unwrap().fail_root(root.sequence);
					let tg::Either::Left(error) = error.to_data_or_id() else {
						unreachable!()
					};
					Some(error)
				},
			};
			let message = tg::sync::GetMessage::Root(tg::sync::GetRootMessage {
				error,
				id: root.id,
				sequence: root.sequence,
			});
			state
				.sender
				.send(Ok(message))
				.await
				.map_err(|error| tg::error!(!error, "failed to send the root message"))?;
		}

		Ok(written)
	}

	async fn sync_get_index_wait_roots(session: Session, sync: tg::sync::Id) -> tg::Result<()> {
		// Wait for indexing to finish, retrying on transient failures so sync.service continues answering reads until the index reflects the writes.
		let options = tangram_futures::retry::Options {
			max_retries: u64::MAX,
			..session.server.config.sync.retry.clone().into()
		};
		tangram_futures::retry(&options, || {
			let session = session.clone();
			let sync = sync.clone();
			async move {
				let result = async {
					session
						.server
						.components
						.indexer
						.index(&session, tg::index::Arg::default())
						.await?
						.try_last()
						.await?;
					Ok::<_, tg::Error>(())
				}
				.await;
				let Err(error) = result else {
					return Ok(ControlFlow::Break(()));
				};
				tracing::warn!(error = %error.trace(), %sync, "failed to await root indexing");
				tangram_server_core::checkpoint!(
					session.server,
					"sync.service.record.failed",
					id = %sync
				)
				.await;
				Ok::<_, tg::Error>(ControlFlow::Continue(error))
			}
		})
		.await?;

		Ok(())
	}

	async fn sync_get_index_put_root_attempt(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
		root: &Root,
	) -> tg::Result<ControlFlow<(), tg::Error>> {
		let writes = self
			.sync_get_index_root_writes(session, graph, sync, root)
			.await?;
		let arg = tangram_index::write::Arg { writes };
		tangram_server_core::checkpoint!(session.server, "sync.get.index.enqueue", sync = %sync)
			.await;
		match session
			.server
			.components
			.indexer
			.enqueue(
				&session.server,
				tangram_server_core::indexer::EnqueueArg::with_index(arg),
			)
			.await
		{
			Ok(()) => Ok(ControlFlow::Break(())),
			Err(error) => {
				let error = tg::error!(!error, "failed to index the root");
				Ok(ControlFlow::Continue(error))
			},
		}
	}

	async fn sync_get_index_root_writes(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
		root: &Root,
	) -> tg::Result<Vec<tangram_index::Write>> {
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &root.principal)
			.await?;
		let touched_at = session.server.clock.unix_timestamp();
		let roots = std::slice::from_ref(&root.id);
		let (capture_writes, put_permission_args, mut put_object_args, put_process_args) = {
			let graph = graph.lock().unwrap();
			let arg = IndexCreateArgs {
				per_subject: true,
				principal: &root.principal,
				public: root.public,
				roots: Some(roots),
			};
			let (_, put_permission_args, put_object_args, put_process_args) =
				Self::sync_get_index_create_args(session, &graph, arg)?;
			let capture_writes = Self::sync_get_index_capture_writes(
				session,
				&graph,
				sync,
				touched_at,
				Some(roots),
				&root.principal,
				true,
			)?;
			(
				capture_writes,
				put_permission_args,
				put_object_args,
				put_process_args,
			)
		};

		// Give each object put the permissions on its object, and create the writes to index the processes, objects, and permissions.
		let put_permission_args = tangram_index::object::put::bundle_permissions(
			&mut put_object_args,
			put_permission_args,
		);
		let mut writes = put_process_args
			.into_iter()
			.map(|arg| tangram_index::Write::PutProcess(Box::new(arg)))
			.chain(
				put_object_args
					.into_iter()
					.map(|arg| tangram_index::Write::PutObject(Box::new(arg))),
			)
			.chain(
				put_permission_args
					.into_iter()
					.map(|arg| tangram_index::Write::PutPermission(Box::new(arg))),
			)
			.chain(capture_writes)
			.collect::<Vec<_>>();
		if let Some(account) = &account {
			if let Ok(process) = tg::process::Id::try_from(root.id.clone()) {
				let entry = tangram_index::usage::storage::put::ProcessArg {
					account: account.clone(),
					process,
					touched_at,
				};
				writes.push(tangram_index::Write::PutAccountProcess(Box::new(entry)));
			} else if let Ok(object_id) = tg::object::Id::try_from(root.id.clone()) {
				tangram_index::usage::storage::put::put_account_objects(
					&mut writes,
					account,
					std::slice::from_ref(&object_id),
					touched_at,
				);
			}
		}

		Ok(writes)
	}

	pub(super) async fn sync_get_index_put_partial_runner(
		&self,
		session: &Session,
		graph: Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		session
			.server
			.cache
			.flush()
			.await
			.map_err(|error| tg::error!(!error, "failed to flush the cache"))?;

		let complete = graph.lock().unwrap().take_complete_roots();
		let mut writes = Vec::new();
		let mut indexed_objects = HashMap::<tg::object::Id, usize, tg::id::BuildHasher>::default();
		let mut indexed_processes = HashSet::<tg::process::Id, tg::id::BuildHasher>::default();
		for root in &complete {
			let root_writes = self
				.sync_get_index_root_writes(session, &graph, sync, root)
				.await?;
			for write in root_writes {
				match write {
					tangram_index::Write::PutObject(arg) => {
						if let Some(&position) = indexed_objects.get(&arg.id) {
							if let tangram_index::Write::PutObject(existing) = &mut writes[position]
							{
								existing.permissions.extend(arg.permissions);
								existing.storage = existing.storage | arg.storage;
							}
							continue;
						}
						indexed_objects.insert(arg.id.clone(), writes.len());
						writes.push(tangram_index::Write::PutObject(arg));
					},
					tangram_index::Write::PutProcess(arg) => {
						if !indexed_processes.insert(arg.id.clone()) {
							continue;
						}
						writes.push(tangram_index::Write::PutProcess(arg));
					},
					write => writes.push(write),
				}
			}
		}

		// Also persist any unindexed stored objects and processes that were not part of a complete root.
		let touched_at = session.server.clock.unix_timestamp();
		{
			let graph = graph.lock().unwrap();
			let keys = graph.topological_order(None)?;
			for key in keys {
				let Some((id, node)) = graph.nodes().get_by_key(key) else {
					continue;
				};
				match node {
					Node::Object(node) => {
						if !node.marked() || node.indexed() {
							continue;
						}
						let id = tg::object::Id::try_from(id.clone())?;
						if indexed_objects.contains_key(&id) {
							continue;
						}
						indexed_objects.insert(id.clone(), writes.len());
						let Some(put) = node.put() else {
							continue;
						};
						let Some(children) = node.children() else {
							continue;
						};
						let Some(metadata) = node.metadata().cloned() else {
							continue;
						};
						let children = children
							.iter()
							.filter_map(|child_key| {
								graph
									.nodes()
									.get_by_key(*child_key)
									.and_then(|(child_id, _)| {
										tg::object::Id::try_from(child_id.clone()).ok()
									})
							})
							.collect::<BTreeSet<_>>();
						let arg = tangram_index::object::put::Arg {
							account: None,
							cached: true,
							checkout: None,
							children,
							id,
							metadata,
							permissions: Vec::new(),
							put,
							storage: node.local_storage(),
							time_to_touch: session.server.config.object.time_to_touch,
							touched_at,
						};
						writes.push(tangram_index::Write::PutObject(Box::new(arg)));
					},
					Node::Process(node) => {
						if !node.marked() || node.indexed() {
							continue;
						}
						let id = tg::process::Id::try_from(id.clone())?;
						if !indexed_processes.insert(id.clone()) {
							continue;
						}
						let Some(arg) = Self::sync_get_index_build_put_process_arg(
							session,
							&graph,
							&id,
							node,
							&session.context.principal,
							touched_at,
						)?
						else {
							continue;
						};
						writes.push(tangram_index::Write::PutProcess(Box::new(arg)));
					},
					_ => {},
				}
			}
		}

		if writes.is_empty() {
			return Ok(());
		}

		let options = session.server.config.sync.retry.clone().into();
		tangram_futures::retry(&options, || {
			let writes = writes.clone();
			async move {
				let arg = tangram_index::write::Arg { writes };
				tangram_server_core::checkpoint!(
					session.server,
					"sync.get.index.enqueue",
					sync = %sync
				)
				.await;
				match session
					.server
					.components
					.indexer
					.enqueue(
						&session.server,
						tangram_server_core::indexer::EnqueueArg::with_index(arg),
					)
					.await
				{
					Ok(()) => Ok(ControlFlow::Break(())),
					Err(error) => {
						let error = tg::error!(!error, "failed to index the partial runner sync");
						Ok(ControlFlow::Continue(error))
					},
				}
			}
		})
		.await?;

		Ok(())
	}

	pub(super) async fn sync_get_index_put(
		&self,
		session: &Session,
		graph: Arc<Mutex<Graph>>,
		public: bool,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let put_sandbox_args = self
			.sync_get_index_sandbox_args(session, &graph, public)
			.boxed()
			.await?;
		let arg = tangram_index::write::Arg {
			writes: put_sandbox_args
				.into_iter()
				.map(|arg| tangram_index::Write::PutSandbox(Box::new(arg)))
				.collect(),
		};
		session.server.index.write(arg).await??;
		self.sync_get_index_put_inner(session, graph, public, sync)
			.await?;

		Ok(())
	}

	pub(super) async fn sync_get_index_put_partial(
		&self,
		session: &Session,
		graph: Arc<Mutex<Graph>>,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		self.sync_get_index_put_inner(session, graph, false, sync)
			.await?;

		Ok(())
	}

	async fn sync_get_index_put_inner(
		&self,
		session: &Session,
		graph: Arc<Mutex<Graph>>,
		public: bool,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let options = session.server.config.sync.retry.clone().into();
		tangram_futures::retry(&options, || {
			self.sync_get_index_put_attempt(session, graph.clone(), public, sync)
		})
		.await?;

		Ok(())
	}

	async fn sync_get_index_put_attempt(
		&self,
		session: &Session,
		graph: Arc<Mutex<Graph>>,
		public: bool,
		sync: &tg::sync::Id,
	) -> tg::Result<ControlFlow<(), tg::Error>> {
		// Flush the cache.
		session
			.server
			.cache
			.flush()
			.await
			.map_err(|error| tg::error!(!error, "failed to flush the cache"))?;

		// Authorize process objects whose subtrees were already stored locally.
		let process_objects = {
			let graph = graph.lock().unwrap();
			let mut process_objects = BTreeSet::new();
			for (_, _, node) in graph.nodes().iter() {
				let Node::Process(process) = node else {
					continue;
				};
				if !process.marked() {
					continue;
				}
				for (object_key, _) in process.objects().map_or_default(Vec::as_slice) {
					let (id, object) = graph.nodes().get_by_key(*object_key).unwrap();
					let stored = object
						.unwrap_object_ref()
						.local_storage()
						.contains(tg::object::storage::Set::SUBTREE);
					if stored {
						process_objects.insert(tg::object::Id::try_from(id.clone())?);
					}
				}
			}
			process_objects.into_iter().collect::<Vec<_>>()
		};
		self.sync_get_authorize_objects(session, &graph, sync, &process_objects)
			.await?;

		// Create the index args and update the graph with the permissions being written.
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let touched_at = session.server.clock.unix_timestamp();
		let (
			capture_writes,
			put_checkout_args,
			put_permission_args,
			mut put_object_args,
			put_process_args,
			storage_roots,
		) = {
			let mut graph = graph.lock().unwrap();
			let arg = IndexCreateArgs {
				per_subject: false,
				principal: &session.context.principal,
				public,
				roots: None,
			};
			let args = Self::sync_get_index_create_args(session, &graph, arg)
				.map_err(|error| tg::error!(!error, "failed to create the index args"))?;
			for (resource, permissions) in &args.0 {
				match resource.kind() {
					tg::id::Kind::Process => graph.update_process_local_permissions(
						&resource.clone().try_into()?,
						*permissions,
					),
					_ => graph.update_object_local_permissions(
						&resource.clone().try_into()?,
						*permissions,
					),
				}
			}
			let capture_writes = Self::sync_get_index_capture_writes(
				session,
				&graph,
				sync,
				touched_at,
				None,
				&session.context.principal,
				false,
			)?;
			let put_checkout_args = graph
				.checkouts()
				.iter()
				.map(|(id, checkout)| tangram_index::checkout::put::Arg {
					dependencies: checkout.dependencies.clone(),
					id: id.clone().into(),
					put: checkout.put,
					replace: false,
					touched_at,
				})
				.collect::<Vec<_>>();
			let storage_roots = graph.remote_roots().iter().cloned().collect::<Vec<_>>();
			(
				capture_writes,
				put_checkout_args,
				args.1,
				args.2,
				args.3,
				storage_roots,
			)
		};

		// Put the account's storage entries for the process storage roots.
		let mut account_writes = Vec::new();
		let mut object_roots = Vec::new();
		if let Some(account) = &account {
			for id in &storage_roots {
				if let Ok(process) = tg::process::Id::try_from(id.clone()) {
					let entry = tangram_index::usage::storage::put::ProcessArg {
						account: account.clone(),
						process,
						touched_at,
					};
					account_writes.push(tangram_index::Write::PutAccountProcess(Box::new(entry)));
				} else if let Ok(object) = tg::object::Id::try_from(id.clone()) {
					object_roots.push(object);
				}
			}
		}

		// Give each object put the permissions on its object, and create the writes to index the processes, objects, and permissions.
		let put_permission_args = tangram_index::object::put::bundle_permissions(
			&mut put_object_args,
			put_permission_args,
		);
		let mut writes = put_process_args
			.into_iter()
			.map(|arg| tangram_index::Write::PutProcess(Box::new(arg)))
			.chain(
				put_checkout_args
					.into_iter()
					.map(|arg| tangram_index::Write::PutCheckout(Box::new(arg))),
			)
			.chain(
				put_object_args
					.into_iter()
					.map(|arg| tangram_index::Write::PutObject(Box::new(arg))),
			)
			.chain(
				put_permission_args
					.into_iter()
					.map(|arg| tangram_index::Write::PutPermission(Box::new(arg))),
			)
			.chain(capture_writes)
			.chain(account_writes)
			.collect::<Vec<_>>();

		// Put the account's storage entries for the objects in the object storage roots' subtrees.
		if let Some(account) = &account {
			tangram_index::usage::storage::put::put_account_objects(
				&mut writes,
				account,
				&object_roots,
				touched_at,
			);
		}

		// Index the processes, objects, and permissions.
		let arg = tangram_index::write::Arg { writes };
		tangram_server_core::checkpoint!(session.server, "sync.get.index.enqueue", sync = %sync)
			.await;
		match session
			.server
			.components
			.indexer
			.enqueue(
				&session.server,
				tangram_server_core::indexer::EnqueueArg::with_index(arg),
			)
			.await
		{
			Ok(()) => Ok(ControlFlow::Break(())),
			Err(error) => {
				let error = tg::error!(!error, "failed to index the sync");
				Ok(ControlFlow::Continue(error))
			},
		}
	}

	async fn sync_get_index_sandbox_args(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		public: bool,
	) -> tg::Result<Vec<tangram_index::sandbox::put::Arg>> {
		// Get the sandbox messages.
		let messages = graph
			.lock()
			.unwrap()
			.local_messages()
			.into_iter()
			.filter_map(|message| match message {
				tg::sync::PutNodeMessage::Sandbox(message) => Some(message),
				_ => None,
			})
			.collect::<Vec<_>>();
		if messages.is_empty() {
			return Ok(Vec::new());
		}
		if matches!(session.context.principal, tg::Principal::Anonymous) {
			return Err(tg::error!("unauthorized"));
		}

		// Create the sandbox and permission args.
		let touched_at = session.server.clock.unix_timestamp();
		let mut put_sandbox_args = Vec::with_capacity(messages.len());
		for message in messages {
			let account = session
				.server
				.components
				.usage
				.usage_account(session, &message.data.data.owner)
				.await?;
			let id = message.id.clone().into();
			let principal_permission = Self::sync_get_create_permission(session, &id)?;
			let public_permission = if public
				&& !matches!(session.context.principal, tg::Principal::Anonymous)
			{
				let created_at = session.server.clock.unix_timestamp();
				let time_to_live =
					i64::try_from(session.server.config.sync.permission_time_to_live.as_secs())
						.map_err(|error| {
							tg::error!(!error, "failed to convert the permission ttl")
						})?;
				let expires_at = created_at
					.checked_add(time_to_live)
					.ok_or_else(|| tg::error!("the permission expiration overflowed"))?;
				let permission = tg::authorization::Permission::Sandbox(
					tg::authorization::permission::sandbox::Permission::Node,
				);
				let permissions = tg::authorization::permission::Set::from_permission(permission);
				Some(tangram_index::permission::put::Arg {
					created_at,
					permissions,
					resource: id,
					source: tangram_index::permission::Source::Direct {
						expires_at: Some(expires_at),
					},
					subject: tg::authorization::Subject::Public,
					time_to_touch: Some(session.server.config.sync.permission_time_to_touch),
					version: None,
				})
			} else {
				None
			};
			let permissions = [principal_permission, public_permission]
				.into_iter()
				.flatten()
				.collect();
			put_sandbox_args.push(tangram_index::sandbox::put::Arg {
				account,
				created_at: message.created_at,
				data: Some(message.data),
				id: message.id,
				location: None,
				permissions,
				principal: session.context.principal.clone(),
				process: None,
				processes: Some(message.processes),
				runner: None,
				scheduler: None,
				sequence: 0,
				stopped_boot: None,
				stopped_usage: None,
				touched_at,
			});
		}

		Ok(put_sandbox_args)
	}

	fn sync_get_index_capture_writes(
		session: &Session,
		graph: &Graph,
		sync: &tg::sync::Id,
		created_at: i64,
		roots: Option<&[tg::Id]>,
		principal: &tg::Principal,
		per_subject: bool,
	) -> tg::Result<Vec<tangram_index::Write>> {
		let subject = per_subject
			.then(|| Graph::principal_subject(principal))
			.flatten();
		let keys = graph.topological_order(roots)?;
		let mut writes = Vec::new();
		for key in keys {
			let Some((id, Node::Process(node))) = graph.nodes().get_by_key(key) else {
				continue;
			};
			if !node.marked() || node.indexed() {
				continue;
			}
			let process = tg::process::Id::try_from(id.clone())?;
			let mut roots = Vec::new();
			for (object_key, _) in node.objects().map_or_default(Vec::as_slice) {
				let (id, object_node) = graph.nodes().get_by_key(*object_key).unwrap();
				let permissions = if per_subject {
					let object_node = object_node.unwrap_object_ref();
					let permissions = if let Some(subject) = &subject {
						object_node
							.subject_permissions()
							.get(subject)
							.copied()
							.unwrap_or_else(tg::authorization::permission::object::Set::empty)
					} else {
						let subtree = object_node
							.local_storage()
							.contains(tg::object::storage::Set::SUBTREE);
						if subtree {
							Graph::object_permissions(true)
						} else if object_node
							.local_storage()
							.contains(tg::object::storage::Set::NODE)
						{
							Graph::object_permissions(false)
						} else {
							tg::authorization::permission::object::Set::empty()
						}
					};
					tg::authorization::permission::Set::Object(permissions)
				} else {
					graph.object_local_permissions(&id.clone().try_into()?)
				};
				let subtree = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				);
				let tokens = if permissions.contains(subtree) {
					None
				} else {
					session
						.server
						.components
						.authorization
						.create_sync_scoped_token(
							session,
							id.clone(),
							vec![subtree],
							principal.clone(),
							sync.clone(),
						)?
				};
				let resource = tg::Referent::with_node_and_local_tokens(id.clone(), tokens);
				let root = (resource, permissions);
				roots.push(root);
			}
			let destination = process.clone().into();
			let source = tg::Principal::Process(process);
			writes.extend(
				session
					.server
					.components
					.authorization
					.create_captures_with_permissions(
						session,
						destination,
						None,
						roots.into_iter().collect(),
						source,
						created_at,
					)?
					.into_writes(),
			);
		}
		Ok(writes)
	}

	#[allow(clippy::type_complexity)]
	fn sync_get_index_create_args(
		session: &Session,
		graph: &Graph,
		arg: IndexCreateArgs<'_>,
	) -> tg::Result<(
		Vec<(tg::Id, tg::authorization::permission::Set)>,
		Vec<tangram_index::permission::put::Arg>,
		Vec<tangram_index::object::put::Arg>,
		Vec<tangram_index::process::put::Arg>,
	)> {
		let IndexCreateArgs {
			per_subject,
			principal,
			public,
			roots,
		} = arg;

		// Get a reverse topological ordering and detect cycles.
		let keys = graph.topological_order(roots)?;

		let touched_at = session.server.clock.unix_timestamp();

		// Create the permission args.
		let mut graph_permissions = Vec::new();
		let mut put_permission_args = Vec::new();
		let mut permission_subjects = Vec::new();
		match principal {
			tg::Principal::Anonymous | tg::Principal::Root => (),
			principal => permission_subjects.push(principal.try_to_subject()?),
		}
		if public || matches!(principal, tg::Principal::Anonymous) {
			permission_subjects.push(tg::authorization::Subject::Public);
		}
		let subject = Graph::principal_subject(principal);
		let expires_at = touched_at
			+ session
				.server
				.config
				.sync
				.permission_time_to_live
				.as_secs()
				.to_i64()
				.unwrap();
		let mut object_covered = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
		let mut process_covered = HashMap::<
			NodeKey,
			tg::authorization::permission::process::Set,
			fnv::FnvBuildHasher,
		>::default();
		for key in keys.iter().rev().copied() {
			let (id, node) = graph.nodes().get_by_key(key).unwrap();
			match node {
				Node::Group(_)
				| Node::Organization(_)
				| Node::Sandbox(_)
				| Node::Secret(_)
				| Node::Tag(_)
				| Node::User(_) => {},
				Node::Object(node) => {
					let id = tg::object::Id::try_from(id.clone())?;
					let (proven_node, availability) = if per_subject {
						let proven_node = subject.as_ref().map_or_else(
							|| {
								node.local_storage()
									.contains(tg::object::storage::Set::NODE)
							},
							|subject| {
								node.subject_permissions()
									.get(subject)
									.is_some_and(|permissions| {
										permissions.contains(
											tg::authorization::permission::object::Set::NODE,
										)
									})
							},
						);
						let availability = node
							.local_storage()
							.contains(tg::object::storage::Set::SUBTREE)
							&& subject.as_ref().is_none_or(|subject| {
								node.subject_permissions()
									.get(subject)
									.is_some_and(|permissions| {
										permissions.contains(
											tg::authorization::permission::object::Set::SUBTREE,
										)
									})
							});
						(proven_node, availability)
					} else {
						let proven = graph.object_local_permissions(&id);
						let node_permission = tg::authorization::Permission::Object(
							tg::authorization::permission::object::Permission::Node,
						);
						let availability = node
							.local_availability()
							.is_some_and(|availability| availability.subtree);
						(
							node.marked() || proven.contains(node_permission),
							availability,
						)
					};
					let mut subtree = false;
					if proven_node && !object_covered.contains(&key) {
						let permissions = Graph::object_permissions(availability);
						let permissions = tg::authorization::permission::Set::Object(permissions);
						subtree = availability;
						graph_permissions.push((id.clone().into(), permissions));
						for subject in &permission_subjects {
							put_permission_args.push(tangram_index::permission::put::Arg {
								created_at: touched_at,
								permissions,
								resource: id.clone().into(),
								source: tangram_index::permission::Source::Direct {
									expires_at: Some(expires_at),
								},
								subject: subject.clone(),
								time_to_touch: Some(
									session.server.config.object.permission_time_to_touch,
								),
								version: None,
							});
						}
					}
					let covered = object_covered.contains(&key) || subtree;
					if covered && let Some(children) = node.children() {
						object_covered.extend(children.iter().copied());
					}
				},
				Node::Process(node) => {
					let mut permissions = if per_subject {
						match &subject {
							Some(subject) => node
								.subject_permissions()
								.get(subject)
								.copied()
								.unwrap_or_else(tg::authorization::permission::process::Set::empty),
							None => {
								Graph::process_permissions_set_for_storage(node.local_storage())
							},
						}
					} else {
						let tg::authorization::permission::Set::Process(permissions) =
							graph.process_local_permissions(&id.clone().try_into()?)
						else {
							return Err(tg::error!("expected process permissions"));
						};
						permissions
					};
					let node_covered = process_covered
						.get(&key)
						.copied()
						.unwrap_or_else(tg::authorization::permission::process::Set::empty);
					Self::sync_get_index_remove_process_permissions_covered_by_ancestors(
						&mut permissions,
						node_covered,
					);
					if !permissions.is_empty() {
						let resource = tg::Id::from(tg::process::Id::try_from(id.clone())?);
						let set = tg::authorization::permission::Set::Process(permissions);
						graph_permissions.push((resource.clone(), set));
						for subject in &permission_subjects {
							put_permission_args.push(tangram_index::permission::put::Arg {
								created_at: touched_at,
								permissions: set,
								resource: resource.clone(),
								source: tangram_index::permission::Source::Direct {
									expires_at: Some(expires_at),
								},
								subject: subject.clone(),
								time_to_touch: Some(
									session.server.config.process.permission_time_to_touch,
								),
								version: None,
							});
						}
					}
					let subtree_permissions =
						Self::sync_get_index_process_subtree_permissions(permissions);
					let mut covered = node_covered;
					covered.insert(subtree_permissions);
					if let Some(children) = node.children() {
						for child in children {
							process_covered
								.entry(*child)
								.or_insert_with(tg::authorization::permission::process::Set::empty)
								.insert(covered);
						}
					}
				},
			}
		}

		// Create the object and process put args from the reachable nodes.
		let mut put_object_args = Vec::new();
		let mut put_process_args = Vec::new();
		for key in keys.iter().rev().copied() {
			let (id, node) = graph.nodes().get_by_key(key).unwrap();
			match node {
				Node::Group(_)
				| Node::Organization(_)
				| Node::Sandbox(_)
				| Node::Secret(_)
				| Node::Tag(_)
				| Node::User(_) => {},
				Node::Object(node) => {
					let id = tg::object::Id::try_from(id.clone())?;
					if node.marked() && !node.indexed() {
						let put = node.put().ok_or_else(
							|| tg::error!(%id, "the stored object was missing its put"),
						)?;
						let children = node
							.children()
							.unwrap()
							.iter()
							.map(|child_key| {
								graph
									.nodes()
									.get_by_key(*child_key)
									.unwrap()
									.0
									.clone()
									.try_into()
							})
							.collect::<tg::Result<std::collections::BTreeSet<_>>>()?;
						let metadata = node.metadata().cloned().unwrap();
						let storage = node.local_storage();
						let checkout = graph.checkout_objects().get(&id).cloned();
						let arg = tangram_index::object::put::Arg {
							account: None,
							cached: true,
							checkout,
							children,
							id,
							metadata,
							permissions: Vec::new(),
							put,
							storage,
							time_to_touch: session.server.config.object.time_to_touch,
							touched_at,
						};
						put_object_args.push(arg);
					}
				},
				Node::Process(node) => {
					let id = tg::process::Id::try_from(id.clone())?;
					if node.marked()
						&& !node.indexed()
						&& let Some(arg) = Self::sync_get_index_build_put_process_arg(
							session, graph, &id, node, principal, touched_at,
						)? {
						put_process_args.push(arg);
					}
				},
			}
		}

		Ok((
			graph_permissions,
			put_permission_args,
			put_object_args,
			put_process_args,
		))
	}

	fn sync_get_index_build_put_process_arg(
		session: &Session,
		graph: &Graph,
		id: &tg::process::Id,
		node: &crate::graph::ProcessNode,
		principal: &tg::Principal,
		touched_at: i64,
	) -> tg::Result<Option<tangram_index::process::put::Arg>> {
		let Some(data) = node.data() else {
			return Ok(None);
		};
		let command_id = data.command.command_id()?.into();
		let storage = node.local_storage();
		let metadata = node.metadata().cloned().unwrap_or_default();
		let objects = node
			.objects()
			.map_or_default(Vec::as_slice)
			.iter()
			.copied()
			.map(|(object_key, kind)| {
				let id: tg::object::Id = graph
					.nodes()
					.get_by_key(object_key)
					.unwrap()
					.0
					.clone()
					.try_into()?;
				Ok((id, kind))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let mut command_objects = Vec::new();
		let mut error_objects = Vec::new();
		let mut log_object = None;
		let mut output_objects = Vec::new();
		for (object, kind) in objects {
			match kind {
				tangram_index::process::object::Kind::Command => {
					command_objects.push(object);
				},
				tangram_index::process::object::Kind::Error => {
					error_objects.push(object);
				},
				tangram_index::process::object::Kind::Log => {
					log_object = Some(object);
				},
				tangram_index::process::object::Kind::Output => {
					output_objects.push(object);
				},
			}
		}
		let arg = tangram_index::process::put::Arg {
			account: None,
			boot: None,
			cached: false,
			captures: tangram_index::capture::Captures::default(),
			children: data.children.clone(),
			command: Some(command_objects),
			command_id,
			data: Some(data.clone().without_location_and_tokens()),
			error: Some((!error_objects.is_empty()).then_some(error_objects).into()),
			id: id.clone(),
			location: None,
			log: Some(log_object.into()),
			metadata,
			options: tg::referent::Options::default(),
			output: Some(
				(!output_objects.is_empty())
					.then_some(output_objects)
					.into(),
			),
			parent: None,
			permissions: Vec::new(),
			principal: principal.clone(),
			sandbox: None,
			sequence: 0,
			storage,
			time_to_touch: session.server.config.process.time_to_touch,
			touched_at,
		};
		Ok(Some(arg))
	}

	fn sync_get_index_remove_process_permissions_covered_by_ancestors(
		permissions: &mut tg::authorization::permission::process::Set,
		covered: tg::authorization::permission::process::Set,
	) {
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE) {
			permissions.remove(tg::authorization::permission::process::Set::NODE);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_COMMAND_OBJECTS);
			permissions
				.remove(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_LOG_OBJECTS);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS);
		}
		if covered.contains(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS) {
			permissions.remove(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS);
			permissions.remove(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS);
		}
	}

	fn sync_get_index_process_subtree_permissions(
		permissions: tg::authorization::permission::process::Set,
	) -> tg::authorization::permission::process::Set {
		let mut subtree_permissions = tg::authorization::permission::process::Set::empty();
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE) {
			subtree_permissions.insert(tg::authorization::permission::process::Set::SUBTREE);
		}
		if permissions
			.contains(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS)
		{
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS);
		}
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS)
		{
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS);
		}
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS) {
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS);
		}
		if permissions.contains(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS)
		{
			subtree_permissions
				.insert(tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS);
		}
		subtree_permissions
	}
}
