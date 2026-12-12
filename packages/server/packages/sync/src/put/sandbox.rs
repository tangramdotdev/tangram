use {
	crate::{Component, put::State},
	futures::TryStreamExt as _,
	std::sync::Arc,
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

pub struct Node {
	pub descendants: bool,
	pub eager: bool,
	pub id: tg::sandbox::Id,
	pub send: bool,
	pub tokens: tg::authorization::tokens::Entry,
}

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
		let tokens = tg::authorization::Tokens::with_local_entry(node.tokens.clone());
		let resource = tg::Referent::with_node_and_tokens(node.id.clone(), tokens);
		let sync = state
			.arg
			.sync
			.as_ref()
			.and_then(tg::sync::Join::sync)
			.map(|sync| &sync.node);
		let authorized = session
			.authorize_batch([(resource, permission.into())], sync)
			.await?
			.pop()
			.unwrap()
			.check_exhaustion()?
			.permissions
			.contains(permission);
		if !authorized {
			self.sync_put_sandbox_finish_missing(state, &node).await;
			return Ok(());
		}

		// Read and validate the sandbox.
		let Some(sandbox) = session
			.server
			.components
			.sandbox
			.try_get_sandbox_from_index(session, &node.id)
			.await?
		else {
			self.sync_put_sandbox_finish_missing(state, &node).await;
			return Ok(());
		};
		let mut data = sandbox
			.data
			.ok_or_else(|| tg::error!(id = %node.id, "missing the sandbox data"))?;
		if data.data.id != node.id {
			return Err(tg::error!(
				expected = %node.id,
				actual = %data.data.id,
				"invalid sandbox id"
			));
		}
		if !data.data.status.is_destroyed() {
			return Err(tg::error!(id = %node.id, "cannot sync a started sandbox"));
		}
		data.tokens.clear();

		// Read the ordered relationships even when the process records are not being sent.
		let arg = tg::sandbox::processes::get::Arg {
			tokens: tg::authorization::Tokens::with_local_entry(node.tokens.clone()),
			..Default::default()
		};
		let processes = session
			.get_sandbox_processes(&node.id, arg)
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

		let id = node.id.clone().into();
		state.include_children(&id, children.iter());

		// Send the sandbox.
		if node.send {
			let message = tg::sync::PutNodeSandboxMessage {
				created_at: sandbox.created_at,
				data,
				id: node.id.clone(),
				processes,
			};
			let message = tg::sync::PutMessage::Node(tg::sync::PutNodeMessage::Sandbox(message));
			state
				.sender
				.send(Ok(message))
				.await
				.map_err(|error| tg::error!(!error, "failed to send the sandbox"))?;
		}

		// Update the graph and enqueue the processes.
		if node.send {
			state.graph.lock().unwrap().finish_node_remote_found(&id);
		}
		if node.descendants {
			if node.eager {
				for child in &children {
					state
						.queue
						.enqueue(node.eager, child.clone(), node.tokens.clone())?;
				}
				state
					.graph
					.lock()
					.unwrap()
					.finish_node_remote_descendants(&id, &children);
			} else {
				let mut graph = state.graph.lock().unwrap();
				for child in &children {
					graph.update_root_tokens(
						child,
						&node.tokens,
						&tg::authorization::tokens::Entry::default(),
					);
				}
				graph.finish_node_remote_descendants(&id, &[]);
			}
		}
		state.queue.finish_node();

		Ok(())
	}

	async fn sync_put_sandbox_finish_missing(&self, state: &State, node: &Node) {
		let id = tg::Id::from(node.id.clone());
		if node.send {
			let message = tg::sync::PutMessage::Missing(tg::sync::PutMissingMessage {
				subject: None,
				selector: tg::Selector::Id(id.clone()),
				tokens: Vec::new(),
			});
			state.sender.send(Ok(message)).await.ok();
			state.graph.lock().unwrap().finish_node_remote_missing(&id);
		}
		if node.descendants {
			state
				.graph
				.lock()
				.unwrap()
				.finish_node_remote_descendants(&id, &[]);
		}
		state.queue.finish_node();
	}
}
