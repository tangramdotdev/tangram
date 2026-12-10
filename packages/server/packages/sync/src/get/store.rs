use {
	crate::{
		Component,
		get::State,
		graph::{UpdateObjectLocalArg, UpdateProcessLocalArg},
	},
	bytes::Bytes,
	futures::{StreamExt as _, TryStreamExt as _, future, stream},
	num::ToPrimitive as _,
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::Session,
	tokio_stream::wrappers::ReceiverStream,
};

pub struct ObjectNode {
	pub bytes: Option<Bytes>,
	pub checkout_pointer: Option<tangram_cache::object::checkout::Pointer>,
	pub id: tg::object::Id,
	pub length: Option<u64>,
	pub metadata: Option<tg::object::Metadata>,
	pub principals: Vec<tg::Principal>,
	pub put: [u8; 16],
	pub storage: tg::object::storage::Set,
	pub transferred_bytes: u64,
}

pub struct ProcessNode {
	pub bytes: Bytes,
	pub id: tg::process::Id,
	pub metadata: Option<tg::process::Metadata>,
	pub principals: Vec<tg::Principal>,
}

impl Component {
	pub(super) async fn sync_get_store(
		&self,
		session: &Session,
		state: &State,
		object_receiver: tokio::sync::mpsc::Receiver<ObjectNode>,
		process_receiver: tokio::sync::mpsc::Receiver<ProcessNode>,
	) -> tg::Result<()> {
		let objects_future = async {
			self.sync_get_store_objects(session, state, object_receiver)
				.await
		};
		let processes_future = async {
			self.sync_get_store_processes(session, state, process_receiver)
				.await
		};
		future::try_join(objects_future, processes_future).await?;
		Ok(())
	}

	async fn sync_get_store_objects(
		&self,
		session: &Session,
		state: &State,
		object_receiver: tokio::sync::mpsc::Receiver<ObjectNode>,
	) -> tg::Result<()> {
		// Choose the batch parameters.
		let store_config = &session.server.config.sync.get.store;
		let store_config = match &session.server.config.cache {
			tangram_server_core::config::Cache::Fjall(_) => &store_config.fjall,
			tangram_server_core::config::Cache::Lmdb(_) => &store_config.lmdb,
			tangram_server_core::config::Cache::Memory(_) => &store_config.memory,
			tangram_server_core::config::Cache::Rocksdb(_) => &store_config.rocksdb,
			tangram_server_core::config::Cache::Scylla(_) => &store_config.scylla,
		};
		let concurrency = store_config.object_concurrency;
		let max_objects_per_batch = store_config.object_max_batch;
		let max_bytes_per_batch = store_config.object_max_bytes;

		// Create a stream of batches.
		struct State_ {
			node: Option<ObjectNode>,
			object_receiver: tokio::sync::mpsc::Receiver<ObjectNode>,
		}
		let state_ = State_ {
			node: None,
			object_receiver,
		};
		let stream = stream::unfold(state_, |mut state| async {
			let mut batch_bytes = state
				.node
				.as_ref()
				.and_then(|node| node.bytes.as_ref())
				.map_or_default(|bytes| bytes.len().to_u64().unwrap());
			let mut batch = state.node.take().map_or_default(|node| vec![node]);
			loop {
				let node = if batch.is_empty() {
					state.object_receiver.recv().await
				} else {
					state.object_receiver.try_recv().ok()
				};
				let Some(node) = node else {
					break;
				};
				let size = node
					.bytes
					.as_ref()
					.map_or_default(|bytes| bytes.len().to_u64().unwrap());
				if !batch.is_empty()
					&& (batch.len() + 1 >= max_objects_per_batch
						|| batch_bytes + size >= max_bytes_per_batch)
				{
					state.node.replace(node);
					return Some((batch, state));
				}
				batch_bytes += 100 + size;
				batch.push(node);
			}
			if batch.is_empty() {
				return None;
			}
			Some((batch, state))
		});

		// Store the batches.
		stream
			.map(Ok)
			.try_for_each_concurrent(concurrency, move |batch| async {
				self.sync_get_store_objects_inner(session, state, batch)
					.await
			})
			.await?;

		Ok(())
	}

	async fn sync_get_store_objects_inner(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ObjectNode>,
	) -> tg::Result<()> {
		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.get.store.object", id = %node.id)
				.await;
		}

		// Deserialize the objects and create the cache args.
		let mut datas = Vec::with_capacity(nodes.len());
		let mut args = Vec::with_capacity(nodes.len());
		for node in &nodes {
			let data = node
				.bytes
				.as_ref()
				.map(|bytes| tg::object::Data::deserialize(node.id.kind(), bytes.as_ref()))
				.transpose()
				.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;
			let length = node.length.or_else(|| match &data {
				Some(tg::object::Data::Blob(blob)) => Some(blob.length()),
				_ => None,
			});
			args.push(tangram_server_core::cache::object::put::Arg {
				bytes: node.bytes.clone(),
				checkout_pointer: node.checkout_pointer.clone(),
				id: node.id.clone(),
				length,
				put: node.put,
			});
			datas.push(data);
		}

		// Store the objects.
		session
			.server
			.components
			.object
			.put_object_batch(&session.server, args)
			.await
			.map_err(|error| tg::error!(!error, "failed to put objects"))?;

		// Update the graph.
		{
			let mut graph = state.graph.lock().unwrap();
			for (node, data) in nodes.iter().zip(&datas) {
				// Get the metadata.
				let metadata = node.metadata.clone().unwrap_or_else(|| {
					let size = node.transferred_bytes;
					let (node_solvable, node_solved) = match data {
						Some(tg::object::Data::File(file)) => match file {
							tg::file::Data::Pointer(_) => (false, true),
							tg::file::Data::Node(node) => (node.solvable(), node.solved()),
						},
						Some(tg::object::Data::Graph(graph)) => (graph.solvable(), graph.solved()),
						_ => (false, true),
					};
					tg::object::Metadata {
						node: tg::object::metadata::Node {
							size,
							solvable: node_solvable,
							solved: node_solved,
						},
						..Default::default()
					}
				});

				// Update the graph.
				let arg = UpdateObjectLocalArg {
					data: data.as_ref(),
					id: &node.id,
					marked: Some(true),
					metadata: Some(metadata),
					permissions: None,
					put: Some(node.put),
					requested: None,
					storage: Some(node.storage | tg::object::storage::Set::NODE),
				};
				graph.update_object_local(arg);
				if state.runner.is_some() {
					for principal in &node.principals {
						if let Some(subject) = crate::graph::Graph::principal_subject(principal) {
							graph.update_object_subject_permissions(
								&node.id,
								&subject,
								tg::authorization::permission::object::Set::NODE,
							);
						}
					}
				}
			}
		}

		for node in &nodes {
			tangram_server_core::checkpoint!(session.server, "sync.get.store.object.stored", id = %node.id).await;
		}

		// Update the progress.
		let objects = nodes
			.iter()
			.filter(|node| node.transferred_bytes > 0)
			.count()
			.to_u64()
			.unwrap();
		let bytes = nodes.iter().map(|node| node.transferred_bytes).sum();
		state.progress.increment_transferred(0, objects, bytes);

		let end = state.graph.lock().unwrap().end_local();
		if end {
			state.queue.close();
		}
		if state.runner.is_some() {
			state.flush_notify.notify_one();
		}

		Ok(())
	}

	async fn sync_get_store_processes(
		&self,
		session: &Session,
		state: &State,
		process_receiver: tokio::sync::mpsc::Receiver<ProcessNode>,
	) -> tg::Result<()> {
		let process_batch_size = session.server.config.sync.get.store.process_batch_size;
		let process_batch_timeout = session.server.config.sync.get.store.process_batch_timeout;
		let process_concurrency = session.server.config.sync.get.store.process_concurrency;
		tokio_stream::StreamExt::chunks_timeout(
			ReceiverStream::new(process_receiver),
			process_batch_size,
			process_batch_timeout,
		)
		.map(Ok)
		.try_for_each_concurrent(process_concurrency, |nodes| async move {
			self.sync_get_store_processes_inner(session, state, nodes)
				.await
		})
		.await
	}

	async fn sync_get_store_processes_inner(
		&self,
		session: &Session,
		state: &State,
		nodes: Vec<ProcessNode>,
	) -> tg::Result<()> {
		// Deserialize all processes.
		let count = nodes.len();
		let batch: Vec<(
			tg::process::Id,
			tg::process::Data,
			Option<tg::process::Metadata>,
			Vec<tg::Principal>,
		)> = nodes
			.into_iter()
			.map(|node| {
				let data = serde_json::from_slice(&node.bytes).map_err(|error| {
					tg::error!(!error, "failed to deserialize the process data")
				})?;
				tangram_server_process_common::validate_process_data(&data)?;
				Ok((node.id, data, node.metadata, node.principals))
			})
			.collect::<tg::Result<_>>()?;

		// Write the processes to the index.
		let now = session.server.clock.unix_timestamp();
		let is_runner = state.runner.is_some();
		let put_processes: Vec<_> = batch
			.iter()
			.map(|(id, data, metadata, principals)| {
				let id_resource = tg::Id::from(id.clone());
				let permissions = if is_runner {
					principals
						.iter()
						.filter_map(|principal| {
							Self::sync_get_create_permission_for_principal(
								session,
								principal,
								&id_resource,
							)
							.transpose()
						})
						.collect::<tg::Result<Vec<_>>>()?
				} else {
					Self::sync_get_create_permission(session, &id_resource)?
						.into_iter()
						.collect()
				};
				let principal = if is_runner {
					principals
						.first()
						.cloned()
						.unwrap_or_else(|| session.context.principal.clone())
				} else {
					session.context.principal.clone()
				};
				Ok(tangram_index::process::put::Arg {
					account: None,
					boot: None,
					cached: false,
					captures: tangram_index::capture::Captures::default(),
					children: data.children.clone(),
					command: Some(
						data.command
							.objects()
							.into_iter()
							.map(|object| object.node)
							.collect(),
					),
					command_id: data.command.command_id()?.into(),
					data: Some(data.clone()),
					error: None,
					id: id.clone(),
					location: None,
					log: None,
					metadata: metadata.clone().unwrap_or_default(),
					options: tg::referent::Options::default(),
					output: None,
					parent: None,
					permissions,
					principal,
					sandbox: None,
					sequence: 0,
					storage: tg::process::storage::Set::NODE,
					time_to_touch: session.server.config.process.time_to_touch,
					touched_at: now,
				})
			})
			.collect::<tg::Result<_>>()?;
		session
			.server
			.index
			.write(tangram_index::write::Arg {
				writes: put_processes
					.into_iter()
					.map(|arg| tangram_index::Write::PutProcess(Box::new(arg)))
					.collect(),
			})
			.await
			.and_then(std::convert::identity)
			.map_err(|error| tg::error!(!error, "failed to put the processes in the index"))?;

		// Update the graph.
		if is_runner {
			let mut graph = state.graph.lock().unwrap();
			for (id, data, metadata, principals) in &batch {
				let arg = UpdateProcessLocalArg {
					data: Some(data),
					id,
					marked: Some(true),
					metadata: metadata.clone(),
					permissions: None,
					requested: None,
					storage: Some(tg::process::storage::Set::NODE),
				};
				graph.update_process_local(arg);
				for principal in principals {
					if let Some(subject) = crate::graph::Graph::principal_subject(principal) {
						graph.update_process_subject_permissions(
							id,
							&subject,
							tg::authorization::permission::process::Set::NODE,
						);
					}
				}
			}
		} else {
			// Check process_node permission after the index has committed the process writes and their permissions.
			let permission = tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node,
			);
			let authorizations = session
				.authorize_batch(
					batch
						.iter()
						.map(|(id, _, _, _)| {
							(tg::Referent::with_node(id.clone()), permission.into())
						})
						.collect::<Vec<_>>(),
					Some(&state.id),
				)
				.await?;
			tangram_server_core::authorization::check_exhaustion(&authorizations)?;

			let mut graph = state.graph.lock().unwrap();
			for ((id, data, metadata, _), authorization) in batch.iter().zip(&authorizations) {
				let metadata = metadata.clone();
				let arg = UpdateProcessLocalArg {
					data: Some(data),
					id,
					marked: Some(true),
					metadata,
					permissions: Some(authorization.permissions),
					requested: None,
					storage: Some(tg::process::storage::Set::NODE),
				};
				graph.update_process_local(arg);
			}
		}

		// Update the progress.
		let processes = count.to_u64().unwrap();
		state.progress.increment_transferred(processes, 0, 0);
		for (id, _, _, _) in &batch {
			tangram_server_core::checkpoint!(session.server, "sync.get.store.process", id = %id)
				.await;
		}

		let end = state.graph.lock().unwrap().end_local();
		for (id, _, _, _) in &batch {
			tangram_server_core::checkpoint!(session.server, "sync.get.store.process.end", end, id = %id).await;
		}
		if end {
			state.queue.close();
		}
		if is_runner {
			state.flush_notify.notify_one();
		}

		Ok(())
	}
}
