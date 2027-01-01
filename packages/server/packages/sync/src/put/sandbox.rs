use {
	crate::{Component, graph::put::Node, put::State},
	futures::TryStreamExt as _,
	std::sync::Arc,
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(super) async fn sync_put_sandbox(
		&self,
		session: &Session,
		state: Arc<State>,
		mut receiver: tokio::sync::mpsc::Receiver<Node>,
	) -> tg::Result<()> {
		while let Some(node) = receiver.recv().await {
			self.sync_put_sandbox_node(session, &state, node).await?;
		}

		Ok(())
	}

	async fn sync_put_sandbox_node(
		&self,
		session: &Session,
		state: &State,
		node: Node,
	) -> tg::Result<()> {
		// Authorize the sandbox.
		let permission = tg::authorization::Permission::Sandbox(
			tg::authorization::permission::sandbox::Permission::Node,
		);

		let id = tg::sandbox::Id::try_from(node.id.clone())?;
		let resource = state.graph.lock().unwrap().resource(id.clone());
		let sync = Some(&state.current_sync);
		let authorized = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permission)
					.current_sync(sync),
			)
			.await?
			.permissions
			.contains(permission);
		if !authorized {
			state.finish_missing(session, &node).await;
			return Ok(());
		}

		// Read and validate the sandbox.
		let Some(sandbox) = session
			.server
			.components
			.sandbox
			.try_get_sandbox_from_index(session, &id)
			.await?
		else {
			state.finish_missing(session, &node).await;
			return Ok(());
		};
		let data = sandbox
			.data
			.ok_or_else(|| tg::error!(id = %node.id, "missing the sandbox data"))?;
		if data.data.id != id {
			return Err(tg::error!(
				expected = %node.id,
				actual = %data.data.id,
				"invalid sandbox id"
			));
		}
		if !data.data.status.is_destroyed() {
			return Err(tg::error!(id = %node.id, "cannot sync a started sandbox"));
		}

		// Read the ordered relationships even when the process records are not being sent.
		let arg = tg::sandbox::processes::get::Arg {
			..Default::default()
		};
		let processes = session
			.get_sandbox_processes(&id, arg)
			.await?
			.try_fold(Vec::new(), |mut processes, chunk| async move {
				processes.extend(chunk.data);
				Ok(processes)
			})
			.await?;
		let children = if node.descendants && state.arg.sandbox_processes {
			processes.iter().cloned().map(tg::Id::from).collect()
		} else {
			Vec::new()
		};
		state.queue.update(|graph| {
			let goal = graph.remote_process_goal(&node.id, &state.subject);
			graph.update_node_remote_children(&node, &children, &goal);
		});

		// Send the sandbox and enqueue its processes.
		let message = node.send.then(|| {
			tg::sync::PutNodeMessage::Sandbox(tg::sync::PutNodeSandboxMessage {
				created_at: sandbox.created_at,
				data,
				id,
				processes,
			})
		});
		let children = children.into_iter().map(|child| (child, None));
		state.send_node(&node, message).await?;
		state.finish_node(&node, children);

		Ok(())
	}
}
