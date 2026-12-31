use {
	crate::{
		Component,
		get::State,
		graph::{Graph, Node, UpdateObjectLocalArg, UpdateProcessLocalArg},
	},
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _},
	num::ToPrimitive as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_cache::prelude::*,
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::Session,
	tg::process::data::CommandExt as _,
	tokio_stream::wrappers::ReceiverStream,
};

#[derive(Default)]
struct Batch {
	accounts: BTreeMap<tg::Principal, Vec<tg::object::Id>>,
	objects: Vec<tangram_index::object::put::Arg>,
	permissions: Vec<tangram_index::permission::put::Arg>,
	writes: Vec<tangram_index::Write>,
}

#[derive(Clone, Copy)]
pub(super) enum Lookup<'a> {
	Initial(&'a tokio::sync::mpsc::Sender<tg::Either<ObjectNode, ProcessNode>>),
	AfterWrites(tangram_index::update::Snapshot),
}

#[derive(Default)]
struct Retry {
	positions: Vec<usize>,
	permission: bool,
	storage: bool,
}

impl Retry {
	fn ids<T: Clone>(&self, ids: &[T]) -> Vec<T> {
		self.positions
			.iter()
			.map(|&position| ids[position].clone())
			.collect()
	}

	fn replace<T>(&self, outputs: &mut [T], values: Vec<T>) {
		for (&position, value) in self.positions.iter().zip(values) {
			outputs[position] = value;
		}
	}

	fn add(&mut self, position: usize, permission: bool, storage: bool) {
		if permission || storage {
			self.positions.push(position);
			self.permission |= permission;
			self.storage |= storage;
		}
	}

	async fn wait(
		&self,
		session: &Session,
		snapshot: tangram_index::update::Snapshot,
	) -> tg::Result<()> {
		let mut updates = BTreeSet::new();
		if self.permission {
			updates.insert(tg::index::Update::Permission);
		}
		// A FoundationDB object put can enqueue a permission update.
		if self.storage
			|| (self.permission
				&& matches!(
					session.server.config.index,
					tangram_server_core::config::Index::Fdb(_)
				)) {
			updates.insert(tg::index::Update::StorageAndMetadata);
		}
		session.wait_for_index_updates(snapshot, updates).await
	}
}

pub struct ObjectNode {
	pub id: tg::object::Id,
	pub missing: bool,
}

pub struct ProcessNode {
	pub id: tg::process::Id,
	pub missing: bool,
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
						Lookup::Initial(&retry_sender),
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
					.sync_get_index_process_batch(
						&session,
						&state,
						nodes,
						Lookup::Initial(&retry_sender),
					)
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
				let lookup = Lookup::AfterWrites(
					session
						.wait_for_index_writes_with_snapshot(
							tangram_server_core::indexer::Writes::Indexers,
						)
						.await?,
				);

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
						lookup,
					)
					.await
				};
				let processes_future = async {
					if processes.is_empty() {
						return Ok(());
					}
					self.sync_get_index_process_batch(session, &state, processes, lookup)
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
		lookup: Lookup<'_>,
	) -> tg::Result<()> {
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
			if state.checkout_pointers {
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
		let (mut outputs, mut permissions) = self
			.sync_get_touch_authorized_objects(session, &state.graph, &state.id, &ids)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch and get object metadata"))?;

		if let Lookup::AfterWrites(snapshot) = lookup {
			let mut retry = Retry::default();
			for (position, output) in outputs.iter().enumerate() {
				let subtree = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				);
				let permission = permissions[position].is_none_or(|set| !set.contains(subtree));
				let storage = permissions[position].is_none()
					|| output.as_ref().is_some_and(|object| {
						!object.storage.contains(tg::object::storage::Set::SUBTREE)
					});
				retry.add(position, permission, storage);
			}
			if !retry.positions.is_empty() {
				retry.wait(session, snapshot).await?;
				let retry_ids = retry.ids(&ids);
				let (values, proofs) = self
					.sync_get_touch_authorized_objects(session, &state.graph, &state.id, &retry_ids)
					.await?;
				retry.replace(&mut outputs, values);
				retry.replace(&mut permissions, proofs);
			}
		}
		for ((node, output), permissions) in
			std::iter::zip(std::iter::zip(nodes, outputs), permissions)
		{
			// Send a missing object to the retry queue.
			if node.missing
				&& output.is_none()
				&& let Lookup::Initial(retry_sender) = lookup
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
				if state.checkout_pointers {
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
				let stored = if output.is_none() {
					tangram_server_core::checkpoint!(session.server, "sync.get.index.object.wait", id = %node.id)
						.await;

					let resource = state.graph.lock().unwrap().resource(node.id.clone());
					let permissions = tg::authorization::permission::Set::Object(
						tg::authorization::permission::object::Set::NODE,
					);
					let storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
					let output = session
						.verify(
							tangram_server_core::verify::Arg::new(resource)
								.required(permissions)
								.storage(storage)
								.current_sync(Some(&state.id)),
						)
						.await?;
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
					if state.checkout_pointers && matches!(&data, tg::object::Data::Blob(_)) {
						let node = super::checkout::ObjectNode {
							bytes: None,
							id: node.id.unwrap_blob_ref().clone(),
							metadata: output.as_ref().map(|object| object.metadata.clone()),
						};
						checkout_sender.send(node).await.map_err(|_| {
							tg::error!("failed to send the blob to the checkout task")
						})?;
					}

					Self::sync_get_enqueue_object_children(state, &node.id, &data, None);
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
			tg::sync::GetAvailableObjectMessage {
				availability: tg::object::Availability { subtree: true },
				id: id.clone(),
				subject: None,
			},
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
		lookup: Lookup<'_>,
	) -> tg::Result<()> {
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

				Graph::process_available(
					&availability,
					&graph.local_process_goal(&node.id.clone().into()),
				)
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
		let arg = super::SyncGetTouchAuthorizedProcessesArg {
			graph: &state.graph,
			ids: &ids,
			sync: &state.id,
		};
		let (mut outputs, mut permissions) = self
			.sync_get_touch_authorized_processes_with_data(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch and get process metadata"))?;

		if let Lookup::AfterWrites(snapshot) = lookup {
			let mut retry = Retry::default();
			for (position, output) in outputs.iter().enumerate() {
				let goal = state
					.graph
					.lock()
					.unwrap()
					.local_process_goal(&ids[position].clone().into());
				let permission = permissions[position].is_none();
				// Without permission the touch skipped this process, so its storage is unknown.
				let storage = permission
					|| output.as_ref().is_some_and(|output| {
						!output
							.process
							.storage
							.contains(Graph::process_goal_storage(&goal))
					});
				retry.add(position, permission, storage);
			}
			if !retry.positions.is_empty() {
				retry.wait(session, snapshot).await?;
				let retry_ids = retry.ids(&ids);
				let (values, proofs) = self
					.sync_get_touch_authorized_processes_with_data(
						session,
						super::SyncGetTouchAuthorizedProcessesArg {
							graph: &state.graph,
							ids: &retry_ids,
							sync: &state.id,
						},
					)
					.await?;
				retry.replace(&mut outputs, values);
				retry.replace(&mut permissions, proofs);
			}
		}
		for ((node, output), permissions) in
			std::iter::zip(std::iter::zip(nodes, outputs), permissions)
		{
			// Send a missing process to the retry queue.
			if node.missing
				&& output.is_none()
				&& let Lookup::Initial(retry_sender) = lookup
			{
				retry_sender
					.send(tg::Either::Right(node))
					.await
					.map_err(|_| tg::error!("failed to send the process to the retry queue"))?;
				continue;
			}

			// Update the graph.
			let arg = UpdateProcessLocalArg {
				children: output
					.as_ref()
					.and_then(|output| output.children.as_deref()),
				data: output.as_ref().map(|output| &output.data),
				id: &node.id,
				marked: None,
				metadata: output
					.as_ref()
					.map(|output| output.process.metadata.clone()),
				permissions,
				requested: None,
				storage: output.as_ref().map(|output| output.process.storage),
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

					let (resource, goal) = {
						let graph = state.graph.lock().unwrap();
						(
							graph.resource(node.id.clone()),
							graph.local_process_goal(&node.id.clone().into()),
						)
					};
					let permissions = Graph::process_goal_permissions(&goal);
					let storage = tg::storage::Set::Process(tg::process::storage::Set::NODE);
					let output = session
						.verify(
							tangram_server_core::verify::Arg::new(resource)
								.required(permissions)
								.storage(storage)
								.current_sync(Some(&state.id)),
						)
						.await?;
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
				let Some(super::TouchedProcess {
					children,
					data,
					process,
				}) = &output
				else {
					return Err(tg::error!(id = %node.id, "failed to find the process"));
				};
				availability = state
					.graph
					.lock()
					.unwrap()
					.get_process_local_availability(&node.id);
				Self::sync_get_index_send_process_available(state, &node.id, &availability).await?;

				// Increment the progress, because the sender did not transfer the verified process.
				Self::sync_get_increment_skipped_process(
					state,
					&node.id,
					&availability,
					&process.metadata,
				);

				Self::sync_get_enqueue_process_children(
					state,
					data,
					children.as_deref(),
					&availability,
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
	) -> tg::Result<Option<super::TouchedProcess>> {
		let arg = super::SyncGetTouchAuthorizedProcessesArg {
			graph: &state.graph,
			ids: std::slice::from_ref(id),
			sync: &state.id,
		};
		let (mut outputs, mut permissions) = self
			.sync_get_touch_authorized_processes_with_data(session, arg)
			.await?;
		let permissions = permissions.pop().flatten();
		let Some(output) = outputs.pop().flatten() else {
			return Ok(None);
		};
		let arg = UpdateProcessLocalArg {
			children: output.children.as_deref(),
			data: Some(&output.data),
			id,
			marked: None,
			metadata: Some(output.process.metadata.clone()),
			permissions,
			requested: None,
			storage: Some(output.process.storage),
		};
		state.graph.lock().unwrap().update_process_local(arg);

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
				availability: availability.clone(),
				id: id.clone(),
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

	pub(super) async fn sync_get_index_put(
		&self,
		session: &Session,
		graph: Arc<Mutex<Graph>>,
		public: bool,
		sync: &tg::sync::Key,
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
		if !arg.writes.is_empty() {
			session.server.index.write(arg).await??;
		}
		self.sync_get_index_put_inner(session, graph, public, sync)
			.await?;

		Ok(())
	}

	pub(super) async fn sync_get_index_put_partial(
		&self,
		session: &Session,
		graph: Arc<Mutex<Graph>>,
		sync: &tg::sync::Key,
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
		sync: &tg::sync::Key,
	) -> tg::Result<()> {
		let options = tangram_futures::retry::Options::default();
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
		sync: &tg::sync::Key,
	) -> tg::Result<ControlFlow<(), tg::Error>> {
		// Authorize process objects whose subtrees were already stored locally.
		let process_objects = {
			let graph = graph.lock().unwrap();
			let mut process_objects = BTreeSet::new();
			for (_, node) in graph.nodes().iter() {
				let Node::Process(process) = node else {
					continue;
				};
				if !process.marked() {
					continue;
				}
				for (object_index, _) in process.objects().map_or_default(Vec::as_slice) {
					let (id, object) = graph.nodes().get_index(*object_index).unwrap();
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
		self.sync_get_authorize_objects(session, &graph, sync, &process_objects, None, true)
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
			put_object_args,
			put_process_args,
			storage_roots,
		) = {
			let mut graph = graph.lock().unwrap();
			let args = Self::sync_get_index_create_args(session, &graph, public)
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
			let capture_writes = Self::sync_get_index_capture_writes(session, &graph, touched_at)?;
			let put_checkout_args = graph
				.checkouts()
				.iter()
				.map(|(id, checkout)| tangram_index::checkout::put::Arg {
					dependencies: checkout.dependencies.clone(),
					id: id.clone().into(),
					pointer: checkout.pointer.clone(),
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

		if !put_checkout_args.is_empty() {
			tangram_server_core::checkpoint!(session.server, "sync.get.index.checkout", sync = %sync).await;
		}
		let writes = put_process_args
			.into_iter()
			.map(|arg| tangram_index::Write::PutProcess(Box::new(arg)))
			.chain(
				put_checkout_args
					.into_iter()
					.map(|arg| tangram_index::Write::PutCheckout(Box::new(arg))),
			)
			.chain(capture_writes)
			.chain(account_writes)
			.collect::<Vec<_>>();

		let mut batch = Batch {
			accounts: BTreeMap::new(),
			objects: put_object_args,
			permissions: put_permission_args,
			writes,
		};
		if !object_roots.is_empty() {
			batch
				.accounts
				.insert(session.context.principal.clone(), object_roots);
		}
		match Self::sync_get_index_enqueue(session, sync, batch).await {
			Ok(()) => Ok(ControlFlow::Break(())),
			Err(error) => {
				let error = tg::error!(!error, "failed to index the sync");
				Ok(ControlFlow::Continue(error))
			},
		}
	}

	pub(super) async fn sync_get_index_roots(
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		sync: &tg::sync::Key,
		roots: &[tg::sync::PutRootMessage],
	) -> tg::Result<()> {
		let server = &session.server;
		let now = server.clock.unix_timestamp();
		let expires_at =
			now + i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap();

		// Take each object's writes once, even when two roots share a subtree.
		let mut batch = Batch::default();
		let mut included = BTreeSet::new();
		for root in roots {
			batch.objects.extend(graph.lock().unwrap().take_writes(
				&root.id,
				root.availability.subtree,
				now,
				server.config.object.time_to_touch,
			)?);
			// A push on another principal's behalf accounts for that principal's roots.
			if root.principal != session.context.principal {
				batch
					.accounts
					.entry(root.principal.clone())
					.or_default()
					.push(root.id.clone());
			}
			let subtree = root.availability.subtree;
			let permissions = Graph::object_permissions(subtree);
			let mut subjects = BTreeSet::new();
			if !root.principal.is_root() {
				subjects.insert(root.principal.to_subject());
			}
			if root.public {
				subjects.insert(tg::authorization::Subject::Public);
			}
			for subject in subjects {
				let resource = tg::Id::from(root.id.clone());
				if !included.insert((resource.clone(), subject.clone(), subtree)) {
					continue;
				}
				let arg = tangram_index::permission::put::Arg {
					created_at: now,
					permissions: tg::authorization::permission::Set::Object(permissions),
					resource,
					source: tangram_index::permission::Source::Direct {
						expires_at: Some(expires_at),
					},
					subject,
					time_to_touch: Some(server.config.object.permission_time_to_touch),
					version: None,
				};
				batch.permissions.push(arg);
			}
		}

		Self::sync_get_index_enqueue(session, sync, batch).await?;

		Ok(())
	}

	async fn sync_get_index_enqueue(
		session: &Session,
		sync: &tg::sync::Key,
		mut batch: Batch,
	) -> tg::Result<()> {
		let server = &session.server;
		let now = server.clock.unix_timestamp();

		// Bundle the permissions with their objects before recording storage usage.
		let permissions =
			tangram_index::object::put::bundle_permissions(&mut batch.objects, batch.permissions);
		let mut writes = batch.writes;
		writes.extend(
			batch
				.objects
				.into_iter()
				.map(|arg| tangram_index::Write::PutObject(Box::new(arg))),
		);
		writes.extend(
			permissions
				.into_iter()
				.map(|arg| tangram_index::Write::PutPermission(Box::new(arg))),
		);
		for (principal, ids) in batch.accounts {
			if let Some(account) = server
				.components
				.usage
				.usage_account(session, &principal)
				.await?
			{
				tangram_index::usage::storage::put::put_account_objects(
					&mut writes,
					&account,
					&ids,
					now,
				);
			}
		}

		if writes.is_empty() {
			return Ok(());
		}

		// Flush the cache before reporting any of these roots as complete.
		server.cache.flush().await?;
		let arg = tangram_index::write::Arg { writes };
		let arg = tangram_server_core::indexer::EnqueueArg::with_index(arg);
		tangram_server_core::checkpoint!(server, "sync.get.index.enqueue", sync = %sync).await;
		server.components.indexer.enqueue(server, arg).await?;
		Ok(())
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
			return Err(tg::error!(unauthorized, "unauthorized"));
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
				queue: None,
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
		created_at: i64,
	) -> tg::Result<Vec<tangram_index::Write>> {
		let mut writes = Vec::new();
		for (id, node) in graph.nodes().iter() {
			let Node::Process(node) = node else {
				continue;
			};
			if !node.marked() {
				continue;
			}
			let process = tg::process::Id::try_from(id.clone())?;
			// Several process relationships can refer to the same graph node.
			let mut seen = BTreeSet::new();
			let mut roots = Vec::new();
			for (index, _) in node.objects().map_or_default(Vec::as_slice) {
				if !seen.insert(*index) {
					continue;
				}
				let (id, _) = graph.nodes().get_index(*index).unwrap();
				let permissions = graph.object_local_permissions(&id.clone().try_into()?);

				let resource = graph.resource(id.clone());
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
						roots,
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
		public: bool,
	) -> tg::Result<(
		Vec<(tg::Id, tg::authorization::permission::Set)>,
		Vec<tangram_index::permission::put::Arg>,
		Vec<tangram_index::object::put::Arg>,
		Vec<tangram_index::process::put::Arg>,
	)> {
		// Get a reverse topological ordering using Tarjan's algorithm.
		let sccs = petgraph::algo::tarjan_scc(graph);
		for scc in &sccs {
			if scc.len() > 1 {
				return Err(tg::error!("the graph had a cycle"));
			}
		}
		let indices = sccs.into_iter().flatten().collect::<Vec<_>>();

		let touched_at = session.server.clock.unix_timestamp();

		// Create the permission args.
		let mut graph_permissions = Vec::new();
		let mut put_permission_args = Vec::new();
		let mut permission_subjects = Vec::new();
		match &session.context.principal {
			tg::Principal::Anonymous | tg::Principal::Root => (),
			principal => permission_subjects.push(principal.try_to_subject()?),
		}
		if public || matches!(session.context.principal, tg::Principal::Anonymous) {
			permission_subjects.push(tg::authorization::Subject::Public);
		}
		let expires_at = touched_at
			+ session
				.server
				.config
				.sync
				.permission_time_to_live
				.as_secs()
				.to_i64()
				.unwrap();
		let mut object_covered = vec![false; graph.nodes().len()];
		let mut process_covered =
			vec![tg::authorization::permission::process::Set::empty(); graph.nodes().len()];
		for index in indices.iter().rev().copied() {
			let (id, node) = graph.nodes().get_index(index).unwrap();
			match node {
				Node::Group(_)
				| Node::Organization(_)
				| Node::Sandbox(_)
				| Node::Secret(_)
				| Node::Tag(_)
				| Node::User(_) => {},
				Node::Object(node) => {
					let id = tg::object::Id::try_from(id.clone())?;
					let proven = graph.object_local_permissions(&id);
					let node_permission = tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Node,
					);
					let availability = node
						.local_availability()
						.is_some_and(|availability| availability.subtree);
					let mut subtree = node.subtree_enqueued();
					if !subtree
						&& (node.marked() || proven.contains(node_permission))
						&& (!object_covered[index]
							|| graph.remote_roots().contains(&tg::Id::from(id.clone())))
					{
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
					let covered = object_covered[index] || subtree;
					if covered && let Some(children) = node.children() {
						for child in children {
							object_covered[*child] = true;
						}
					}
				},
				Node::Process(node) => {
					let tg::authorization::permission::Set::Process(mut permissions) =
						graph.process_local_permissions(&id.clone().try_into()?)
					else {
						return Err(tg::error!("expected process permissions"));
					};
					Self::sync_get_index_remove_process_permissions_covered_by_ancestors(
						&mut permissions,
						process_covered[index],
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
					let mut covered = process_covered[index];
					covered.insert(subtree_permissions);
					if let Some(children) = node.children() {
						for child in children {
							process_covered[*child].insert(covered);
						}
					}
				},
			}
		}

		// Create the args.
		let mut put_object_args = Vec::new();
		let mut put_process_args = Vec::new();
		let mut visited = std::collections::HashSet::new();
		let mut stack = graph
			.nodes()
			.iter()
			.enumerate()
			.filter_map(|(index, (_, node))| node.parents().is_empty().then_some(index))
			.collect::<Vec<_>>();
		while let Some(index) = stack.pop() {
			if !visited.insert(index) {
				continue;
			}
			let (id, node) = graph.nodes().get_index(index).unwrap();
			match node {
				Node::Group(node)
				| Node::Organization(node)
				| Node::Sandbox(node)
				| Node::Secret(node)
				| Node::Tag(node)
				| Node::User(node) => {
					if let Some(children) = node.children() {
						stack.extend(children.iter().copied());
					}
				},
				Node::Object(node) => {
					let id = tg::object::Id::try_from(id.clone())?;
					if node.marked() {
						let arg = graph.object_write(
							id,
							touched_at,
							session.server.config.object.time_to_touch,
						)?;
						put_object_args.push(arg);
					}
					if let Some(children) = node.children() {
						stack.extend(children.iter().copied());
					}
				},
				Node::Process(node) => {
					let id = tg::process::Id::try_from(id.clone())?;
					if node.marked() {
						let data = node
							.data()
							.ok_or_else(|| tg::error!("expected the process data to be set"))?;
						let children = node.child_data().map(<[_]>::to_vec);
						let command_id = data.command.command_id()?.into();
						let storage = node.local_storage();
						let metadata = node.metadata().cloned().unwrap();
						let objects = node
							.objects()
							.unwrap()
							.iter()
							.copied()
							.map(|(index, kind)| {
								let id: tg::object::Id = graph
									.nodes()
									.get_index(index)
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
							children,
							command: Some(command_objects),
							command_id,
							data: Some(data.clone().without_location()),
							error: Some(
								(!error_objects.is_empty()).then_some(error_objects).into(),
							),
							id: id.clone(),
							location: None,
							log: Some(log_object.into()),
							metadata,
							name: tg::Name::default(),
							output: Some(
								(!output_objects.is_empty())
									.then_some(output_objects)
									.into(),
							),
							parent: None,
							parent_process: None,
							permissions: Vec::new(),
							principal: session.context.principal.clone(),
							queue: None,
							sandbox: None,
							sequence: 0,
							storage,
							strict: false,
							time_to_touch: session.server.config.process.time_to_touch,
							touched_at,
						};
						put_process_args.push(arg);
					}
					if let Some(children) = node.children() {
						stack.extend(children.iter().copied());
					}
					if let Some(objects) = node.objects() {
						stack.extend(objects.iter().map(|(index, _)| *index));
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
