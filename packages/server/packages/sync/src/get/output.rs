use {
	crate::{
		Component,
		{
			get::State,
			graph::{Graph, Node},
		},
	},
	tangram_client::prelude::*,
	tangram_server_core::{Session, authorization::cache},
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

		let outputs = {
			let graph = state.graph.lock().unwrap();
			get.iter()
				.filter_map(|node| match &node.node.node {
					tg::Selector::Id(id) => Some(id),
					tg::Selector::Specifier(_) => None,
				})
				.map(|id| Self::sync_get_output_node(&graph, id))
				.collect::<tg::Result<Vec<_>>>()?
		};

		// Cache the graph permissions after releasing the lock.
		let mut nodes = Vec::with_capacity(outputs.len());
		for (node, permissions) in outputs {
			session
				.cache_permissions(cache::Arg::new(node.node.clone(), permissions))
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
		graph: &Graph,
		id: &tg::Id,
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
		let node = tg::Referent::with_node(id.clone());

		Ok((node, permissions.iter().collect()))
	}
}
