use {
	crate::{
		Component,
		{
			get::State,
			graph::{Graph, Node},
		},
	},
	num::ToPrimitive as _,
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(super) async fn sync_get_output(
		&self,
		session: &Session,
		state: &State,
		get: &[tg::sync::Root<tg::Referent<tg::Selector<tg::Id>>>],
	) -> tg::Result<()> {
		if get.is_empty() {
			return Ok(());
		}

		// Create the nodes with authorization tokens for permissions derived from the graph.
		let expires_at = session.server.clock.unix_timestamp()
			+ session
				.server
				.config
				.sync
				.permission_time_to_live
				.as_secs()
				.to_i64()
				.unwrap();
		let outputs = {
			let graph = state.graph.lock().unwrap();
			get.iter()
				.filter_map(|node| match &node.node.node {
					tg::Selector::Id(id) => Some(id),
					tg::Selector::Specifier(_) => None,
				})
				.map(|id| Self::sync_get_output_node(session, &graph, id, expires_at))
				.collect::<tg::Result<Vec<_>>>()?
		};

		// Cache the graph permissions after releasing the lock.
		let mut nodes = Vec::with_capacity(outputs.len());
		for (node, permissions) in outputs {
			session
				.cache_permissions(node.node.clone(), permissions, None, None)
				.await;
			nodes.push(node);
		}

		// Send the get output.
		let message = tg::sync::GetOutputMessage { nodes };
		state
			.sender
			.send(Ok(tg::sync::GetMessage::Output(message)))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the get output"))?;

		Ok(())
	}

	fn sync_get_output_node(
		session: &Session,
		graph: &Graph,
		id: &tg::Id,
		expires_at: i64,
	) -> tg::Result<(tg::Referent<tg::Id>, Vec<tg::authorization::Permission>)> {
		let permissions = match graph.nodes().get(id) {
			Some(Node::Object(node)) => {
				let proven = graph.object_local_permissions(&id.clone().try_into()?);
				let permission = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Node,
				);
				if node.marked() || proven.contains(permission) {
					let subtree = node
						.local_availability()
						.is_some_and(|availability| availability.subtree);
					tg::authorization::permission::Set::Object(Graph::object_permissions(subtree))
				} else {
					proven
				}
			},
			Some(Node::Process(_)) => graph.process_local_permissions(&id.clone().try_into()?),
			Some(
				Node::Group(_)
				| Node::Organization(_)
				| Node::Sandbox(_)
				| Node::Secret(_)
				| Node::Tag(_)
				| Node::User(_),
			)
			| None => return Ok((tg::Referent::with_node(id.clone()), Vec::new())),
		};
		if permissions.is_empty() {
			return Ok((tg::Referent::with_node(id.clone()), Vec::new()));
		}
		let token = session.server.components.authorization.create_token(
			session,
			id.clone(),
			permissions.iter().collect(),
			expires_at,
		)?;
		let node = tg::Referent::with_node_and_local_tokens(id.clone(), token);

		Ok((node, permissions.iter().collect()))
	}
}
