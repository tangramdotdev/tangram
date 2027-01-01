use {
	super::{State, queue::Node},
	crate::{
		Component,
		graph::{Graph, Inner, UpdateObjectLocalArg, UpdateProcessLocalArg},
		progress::Progress,
	},
	std::collections::BTreeMap,
	tangram_client::{
		authorization::{Subject, permission::Set},
		prelude::*,
	},
	tangram_server_core::Session,
};

#[derive(Clone)]
enum Touched {
	Object(tangram_index::object::Object),
	Process(Box<(tangram_index::process::Process, tg::process::Data)>),
}

impl Component {
	/// Touch the nodes that are stored and that their subjects can read, and return whether each one is. Load the children of a node if its subject still needs them.
	pub(super) async fn sync_get_touch(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		nodes: &[Node],
		resolve_syncs: bool,
	) -> tg::Result<Vec<bool>> {
		let permissions = Self::sync_get_authorize(session, state, nodes, resolve_syncs).await?;
		let outputs = Self::sync_get_touch_nodes(session, nodes, &permissions).await?;
		let mut found = Vec::with_capacity(nodes.len());
		for (node, output) in std::iter::zip(nodes, outputs) {
			found.push(output.is_some());
			match output {
				None => (),
				Some(Touched::Object(object)) => {
					self.sync_get_touch_object(session, state, checkout_sender, node, object)
						.await?;
				},
				Some(Touched::Process(output)) => {
					let (process, data) = *output;
					Self::sync_get_touch_process(session, state, node, process, &data).await?;
				},
			}
		}

		Ok(found)
	}

	/// Get the permissions that each node's subject has on it, or `None` if they are not enough to read it.
	pub(super) async fn sync_get_authorize(
		session: &Session,
		state: &State,
		nodes: &[Node],
		resolve_syncs: bool,
	) -> tg::Result<Vec<Option<Set>>> {
		let now = session.server.clock.unix_timestamp();
		let mut outputs = vec![None; nodes.len()];
		let mut args = Vec::new();
		let mut missing = Vec::new();
		{
			let graph = state.graph.lock().unwrap();
			for (position, node) in nodes.iter().enumerate() {
				let (id, subject) = &node.key;

				// An object can be used without its descendants, but a process must cover the goal.
				let optional = if id.kind().is_object() {
					Graph::goal_permissions(id, true)
				} else {
					graph.required_permissions(id, subject, node.descendants)
				};
				let permissions = graph.permissions(id, subject, now);
				if permissions.contains(optional) {
					outputs[position] = Some(permissions);
					continue;
				}
				let required = if id.kind().is_object() {
					Graph::goal_permissions(id, false)
				} else {
					optional
				};
				let arg = tangram_server_core::verify::Arg::new(graph.resource(id.clone()))
					.required(required)
					.optional(optional)
					.current_sync(Some(&state.id))
					.search(false)
					.resolve_syncs(resolve_syncs);
				args.push((subject.clone(), arg));
				missing.push((position, required));
			}
		}
		if args.is_empty() {
			return Ok(outputs);
		}

		// Verify the permissions that the graph does not have.
		let verified = session
			.server
			.verify_batch(session.context.origin, args)
			.await
			.map_err(|error| tg::error!(!error, "failed to authorize the sync nodes"))?;
		let lifetime = Self::sync_get_permission_lifetime(session);
		let mut graph = state.graph.lock().unwrap();
		for ((position, _), output) in std::iter::zip(&missing, verified) {
			let (id, subject) = &nodes[*position].key;
			let expires = output.expires_at.unwrap_or(i64::MAX).min(now + lifetime);
			graph.update_permissions(id, subject, output.permissions, expires);
		}

		// The permissions on one node can give permissions on another.
		for (position, required) in missing {
			let (id, subject) = &nodes[position].key;
			let permissions = graph.permissions(id, subject, now);
			outputs[position] = permissions.contains(required).then_some(permissions);
		}

		Ok(outputs)
	}

	pub(super) fn sync_get_permission_lifetime(session: &Session) -> i64 {
		i64::try_from(session.server.config.sync.permission_time_to_live.as_secs()).unwrap()
	}

	async fn sync_get_touch_nodes(
		session: &Session,
		nodes: &[Node],
		permissions: &[Option<Set>],
	) -> tg::Result<Vec<Option<Touched>>> {
		let server = &session.server;

		// A touch is charged to one account.
		let mut accounts = BTreeMap::<&Subject, _>::new();
		let mut touches = BTreeMap::<_, (Vec<usize>, Vec<Set>)>::new();
		for (position, (node, permissions)) in std::iter::zip(nodes, permissions).enumerate() {
			let Some(permissions) = permissions else {
				continue;
			};
			let (id, subject) = &node.key;
			if !accounts.contains_key(subject) {
				let principal = if *subject == session.context.principal.to_subject() {
					session.context.principal.clone()
				} else {
					subject.try_to_principal()?
				};
				let account = server
					.components
					.usage
					.usage_account(session, &principal)
					.await?;
				accounts.insert(subject, account);
			}
			let key = (accounts[subject].clone(), id.kind().is_object());
			let (positions, permissions_) = touches.entry(key).or_default();
			positions.push(position);
			permissions_.push(*permissions);
		}

		// Keep the positions of the nodes across the touches.
		let mut outputs = vec![None; nodes.len()];
		let touched_at = server.clock.unix_timestamp();
		for ((account, objects), (positions, permissions)) in touches {
			let ids = positions.iter().map(|position| &nodes[*position].key.0);
			if objects {
				let ids = ids
					.map(|id| id.clone().try_into())
					.collect::<tg::Result<Vec<tg::object::Id>>>()?;
				let touched = server
					.index
					.touch_objects_with_account(
						&ids,
						account.as_ref(),
						Some(&permissions),
						touched_at,
						server.config.object.time_to_touch,
					)
					.await?;
				for (position, output) in std::iter::zip(positions, touched) {
					outputs[position] = output
						.filter(|object| object.storage.contains(tg::object::storage::Set::NODE))
						.map(Touched::Object);
				}
			} else {
				let ids = ids
					.map(|id| id.clone().try_into())
					.collect::<tg::Result<Vec<tg::process::Id>>>()?;
				let touched = server
					.index
					.touch_processes_with_data_with_account(
						&ids,
						account.as_ref(),
						Some(&permissions),
						touched_at,
						server.config.process.time_to_touch,
					)
					.await?;
				for (position, output) in std::iter::zip(positions, touched) {
					// A process without data is absent.
					outputs[position] = output
						.and_then(|(process, data)| Some((process, data?)))
						.map(|output| Touched::Process(Box::new(output)));
				}
			}
		}

		Ok(outputs)
	}

	async fn sync_get_touch_object(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		node: &Node,
		object: tangram_index::object::Object,
	) -> tg::Result<()> {
		let (id, subject) = &node.key;
		let object_id = tg::object::Id::try_from(id.clone())?;
		let now = session.server.clock.unix_timestamp();
		let (available, complete, has_children) = {
			let mut graph = state.graph.lock().unwrap();
			let arg = UpdateObjectLocalArg {
				metadata: Some(object.metadata),
				storage: Some(object.storage),
				..Default::default()
			};
			graph.update_object_local(&object_id, arg);
			let available = graph.available(id, subject, node.descendants, now);
			let complete = graph.available(id, subject, true, now);

			(available, complete, graph.has_children(id))
		};
		if available {
			// Check out an object from the cache only with its whole subtree, because the sync can still be getting its descendants.
			if complete && state.checkout_pointers {
				self.sync_get_queue_checkout_object(session, state, checkout_sender, object_id)
					.await?;
			}
		} else if !has_children
			&& !Self::sync_get_load_object(session, state, checkout_sender, &object_id).await?
		{
			return Err(tg::error!(%id, "expected the object to exist"));
		}

		Ok(())
	}

	/// Load the children of an object that is stored, and return whether it was found.
	pub(super) async fn sync_get_load_object(
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		id: &tg::object::Id,
	) -> tg::Result<bool> {
		let output = session
			.server
			.components
			.object
			.try_get_object_local_with_server(&session.server, id, false)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to get the object"))?;
		let Some(output) = output else {
			return Ok(false);
		};
		let data = tg::object::Data::deserialize(id.kind(), output.bytes)
			.map_err(|error| tg::error!(!error, %id, "failed to deserialize the object"))?;
		let metadata = {
			let mut graph = state.graph.lock().unwrap();
			let arg = UpdateObjectLocalArg {
				data: Some(&data),
				..Default::default()
			};
			graph.update_object_local(id, arg);
			graph.update_checkout_object(id, &data)?;
			graph.get_object_local_metadata(id)
		};
		if state.checkout_pointers && matches!(data, tg::object::Data::Blob(_)) {
			let node = super::checkout::ObjectNode {
				bytes: None,
				id: id.unwrap_blob_ref().clone(),
				metadata,
			};
			checkout_sender
				.send(node)
				.await
				.map_err(|_| tg::error!("failed to send the blob to the checkout task"))?;
		}

		Ok(true)
	}

	async fn sync_get_touch_process(
		session: &Session,
		state: &State,
		node: &Node,
		process: tangram_index::process::Process,
		data: &tg::process::Data,
	) -> tg::Result<()> {
		let (id, subject) = &node.key;
		let process_id = tg::process::Id::try_from(id.clone())?;
		let now = session.server.clock.unix_timestamp();
		let needs_children = {
			let mut graph = state.graph.lock().unwrap();
			let arg = UpdateProcessLocalArg {
				metadata: Some(process.metadata),
				storage: Some(process.storage),
				..Default::default()
			};
			graph.update_process_local(&process_id, arg);
			if graph.available(id, subject, node.descendants, now) {
				return Ok(());
			}
			graph.needs_process_children(&process_id)
		};
		let children = if needs_children {
			session
				.server
				.components
				.process
				.try_get_process_children_from_index(session, &process_id, process.set.children)
				.await?
		} else {
			None
		};
		let arg = UpdateProcessLocalArg {
			children: children.as_deref(),
			data: Some(data),
			..Default::default()
		};
		let mut graph = state.graph.lock().unwrap();
		graph.update_process_local(&process_id, arg);

		Ok(())
	}

	/// Count a node that the peer does not have to send, along with its descendants if they are stored too.
	pub(super) fn sync_get_increment_skipped(session: &Session, state: &State, node: &Node) {
		let (id, subject) = &node.key;
		let now = session.server.clock.unix_timestamp();
		let graph = state.graph.lock().unwrap();
		let available = node.descendants && graph.available(id, subject, true, now);
		let Some(inner) = graph.nodes().get(id).map(crate::graph::Node::inner) else {
			return;
		};
		let (processes, objects, bytes) = match inner {
			Inner::Database(_) => return,
			Inner::Object(inner) => {
				let metadata = inner.metadata().cloned().unwrap_or_default();
				let size = metadata.node.size;
				if available {
					let objects = metadata.subtree.count.unwrap_or(1);
					(0, objects, metadata.subtree.size.unwrap_or(size))
				} else {
					(0, 1, size)
				}
			},
			Inner::Process(inner) if available => {
				let goal = graph.subject_process_goal(id, subject);
				let metadata = inner.metadata().cloned().unwrap_or_default();
				let (processes, objects, bytes) = Progress::process_amounts(&goal, &metadata);
				(processes.max(1), objects, bytes)
			},
			Inner::Process(_) => (1, 0, 0),
		};
		state.progress.increment_skipped(processes, objects, bytes);
	}
}
