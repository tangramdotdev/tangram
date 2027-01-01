use {
	super::State,
	crate::{
		Component,
		graph::{UpdateObjectLocalArg, UpdateProcessLocalArg},
	},
	bytes::Bytes,
	futures::{StreamExt as _, TryStreamExt as _, future, stream},
	num::ToPrimitive as _,
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::Session,
	tg::process::data::CommandExt as _,
	tokio_stream::wrappers::ReceiverStream,
};

pub struct ObjectNode {
	pub bytes: Option<Bytes>,
	pub checkout_pointer: Option<tangram_cache::object::checkout::Pointer>,
	pub id: tg::object::Id,
	pub length: Option<u64>,
	pub metadata: Option<tg::object::Metadata>,
	pub permissions: tg::authorization::permission::Set,
	pub put: [u8; 16],

	pub storage: tg::object::storage::Set,

	/// The subject that the runner named.
	pub subject: Option<tg::authorization::Subject>,

	/// Whether the peer sent the object.
	pub transferred: bool,

	pub transferred_bytes: u64,
}

pub struct ProcessNode {
	pub children: Option<Vec<tg::process::data::Child>>,
	pub data: tg::process::Data,
	pub metadata: Option<tg::process::Metadata>,

	/// The permissions that the peer gave the subject.
	pub permissions: tg::authorization::permission::Set,

	/// The subject that the peer sent the process for, or `None` for the caller.
	pub subject: Option<tg::authorization::Subject>,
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

		// Update the graph, and continue for the subjects that waited for the objects.
		let now = session.server.clock.unix_timestamp();
		state.queue.update(|graph| {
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
					marked: true,
					metadata: Some(metadata),
					put: Some(node.put),
					storage: Some(node.storage | tg::object::storage::Set::NODE),
					transferred: node.transferred,
					..Default::default()
				};
				graph.update_object_local(&node.id, arg);
			}
			for node in nodes.iter().filter(|node| node.transferred) {
				let name = (node.id.clone().into(), node.subject.clone());
				graph.update_node_local_stored(&name, node.permissions, now)?;
			}
			Ok::<_, tg::Error>(())
		})?;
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
		batch: Vec<ProcessNode>,
	) -> tg::Result<()> {
		// Write the processes to the index.
		let now = session.server.clock.unix_timestamp();
		let runner = state.arg.runner.is_some();
		let writes = batch
			.iter()
			.map(|node| {
				let arg = Self::sync_get_store_process_arg(session, node, now)?;
				Ok(tangram_index::Write::PutProcess(Box::new(arg)))
			})
			.collect::<tg::Result<Vec<_>>>()?;

		// Write the processes of a runner separately, because the index can reject one for its subject without affecting the others.
		let size = if runner { 1 } else { batch.len() };
		let results = writes.chunks(size).map(|writes| {
			let writes = writes.to_vec();
			let arg = tangram_index::write::Arg { writes };
			session.server.index.write(arg)
		});
		let results = future::try_join_all(results)
			.await
			.map_err(|error| tg::error!(!error, "failed to put the processes in the index"))?;
		let mut nodes = Vec::with_capacity(batch.len());
		for (batch, result) in std::iter::zip(batch.chunks(size), results) {
			match result {
				Ok(_) => nodes.extend(batch),
				Err(error) if runner => {
					for node in batch {
						let id = &node.data.id;
						tracing::debug!(%id, error = %error.trace(), "the index rejected the process");
						let name = (id.clone().into(), node.subject.clone());
						state
							.queue
							.update(|graph| graph.update_node_local_missing(&name, &[], now));
					}
				},
				Err(error) => {
					return Err(tg::error!(
						!error,
						"failed to put the processes in the index"
					));
				},
			}
		}

		// Check process_node permission after the index has committed the process writes and their permissions.
		let permission = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		);
		let caller = session.context.principal.to_subject();
		let args = nodes
			.iter()
			.map(|node| {
				let resource = state.graph.lock().unwrap().resource(node.data.id.clone());
				let arg = tangram_server_core::verify::Arg::new(resource)
					.required(permission)
					.current_sync(Some(&state.id));
				let subject = node.subject.as_ref().unwrap_or(&caller);
				(subject.clone(), arg)
			})
			.collect::<Vec<_>>();
		let authorizations = session
			.server
			.verify_batch(session.context.origin, args)
			.await?;

		// Publish the accepted processes before getting their descendants.
		let lifetime = Self::sync_get_permission_lifetime(session);
		let accepted = state.queue.update(|graph| {
			let mut accepted = Vec::with_capacity(nodes.len());
			for (node, authorization) in std::iter::zip(nodes, authorizations) {
				let id = &node.data.id;
				let permissions = authorization.permissions;
				if runner && !permissions.contains(permission) {
					let name = (id.clone().into(), node.subject.clone());
					graph.update_node_local_missing(&name, &[], now);
					continue;
				}
				let arg = UpdateProcessLocalArg {
					children: node.children.as_deref(),
					data: Some(&node.data),
					marked: true,
					metadata: Some(node.metadata.clone().unwrap_or_default()),
					permissions: None,
					storage: Some(tg::process::storage::Set::NODE),
					transferred: true,
				};
				graph.update_process_local(id, arg);
				let subject = node.subject.as_ref().unwrap_or(&caller);
				let expires = authorization.expires_at.unwrap_or(i64::MAX);
				let expires = expires.min(now + lifetime);
				graph.update_permissions(&id.clone().into(), subject, permissions, expires);
				accepted.push(node);
			}
			accepted
		});

		// Update the progress.
		let processes = accepted.len().to_u64().unwrap();
		state.progress.increment_transferred(processes, 0, 0);
		for node in accepted {
			let id = &node.data.id;
			tangram_server_core::checkpoint!(session.server, "sync.get.store.process", id = %id)
				.await;
			let name = (id.clone().into(), node.subject.clone());
			let now = session.server.clock.unix_timestamp();
			state
				.queue
				.update(|graph| graph.update_node_local_stored(&name, node.permissions, now))?;
			tangram_server_core::checkpoint!(session.server, "sync.get.store.process.end", id = %id)
				.await;
		}

		Ok(())
	}

	/// Create the put of a process that the peer sent, which the index accepts only if it matches the process that it already has.
	fn sync_get_store_process_arg(
		session: &Session,
		node: &ProcessNode,
		touched_at: i64,
	) -> tg::Result<tangram_index::process::put::Arg> {
		let ProcessNode {
			children,
			data,
			metadata,
			subject,
			..
		} = node;
		let principal = match subject {
			Some(subject) => subject.try_to_principal()?,
			None => session.context.principal.clone(),
		};
		let id = data.id.clone().into();
		let permission = Self::sync_get_create_permission(session, &id, &principal)?;
		let arg = tangram_index::process::put::Arg {
			account: None,
			boot: None,
			cached: false,
			captures: tangram_index::capture::Captures::default(),
			children: children.clone(),
			command: Some(data.command.objects()),
			command_id: data.command.command_id()?.into(),
			data: Some(data.clone()),
			error: None,
			id: data.id.clone(),
			location: None,
			log: None,
			metadata: metadata.clone().unwrap_or_default(),
			name: tg::Name::default(),
			output: None,
			parent: None,
			parent_process: None,
			permissions: permission.into_iter().collect(),
			principal,
			queue: None,
			sandbox: None,
			sequence: 0,
			storage: tg::process::storage::Set::NODE,
			strict: true,
			time_to_touch: session.server.config.process.time_to_touch,
			touched_at,
		};

		Ok(arg)
	}
}
