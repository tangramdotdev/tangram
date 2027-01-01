use {
	crate::{
		Component,
		{
			get::State,
			graph::{Graph, Inner},
		},
	},
	tangram_client::prelude::*,
	tangram_server_core::{Session, authorization::cache},
};

impl Component {
	pub(super) async fn sync_get_output(&self, session: &Session, state: &State) -> tg::Result<()> {
		// The roots of the other principals do not give the caller any permissions.
		let roots = state
			.arg
			.get
			.iter()
			.filter(|root| root.principal.is_none())
			.collect::<Vec<_>>();
		if roots.is_empty() {
			return Ok(());
		}

		let outputs = {
			let graph = state.graph.lock().unwrap();
			roots
				.iter()
				.filter_map(|root| match &root.node.node {
					tg::Selector::Id(id) => Some(id),
					tg::Selector::Specifier(_) => None,
				})
				.map(|id| Self::sync_get_output_node(&graph, id))
				.collect::<Vec<_>>()
		};

		// Cache the graph permissions after releasing the lock.
		let mut nodes = Vec::with_capacity(outputs.len());
		for (node, permissions) in outputs {
			session
				.cache_permissions(cache::Arg::new(node.clone(), permissions))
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
	) -> (tg::Id, Vec<tg::authorization::Permission>) {
		let permissions = match graph.nodes().get(id).map(crate::graph::Node::inner) {
			Some(Inner::Object(inner)) => {
				let permissions = graph.local_permissions(id);
				let permission = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Node,
				);
				if permissions.contains(permission) {
					let subtree = inner
						.local_availability()
						.is_some_and(|availability| availability.subtree);
					tg::authorization::permission::Set::Object(Graph::object_permissions(subtree))
				} else {
					permissions
				}
			},
			Some(Inner::Process(_)) => graph.local_permissions(id),
			Some(Inner::Database(_)) | None => return (id.clone(), Vec::new()),
		};

		(id.clone(), permissions.iter().collect())
	}
}
