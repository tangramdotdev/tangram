use {crate::Component, tangram_client::prelude::*};
impl Component {
	pub(super) async fn sync_get_node(
		get: &super::State,
		root: &tg::sync::Root<tg::node::Arg<tg::Selector<tg::Id>>>,
	) -> tg::Result<()> {
		let node = &root.node;
		let tg::Availability::Process(goal) = &root.availability else {
			return Err(tg::error!("expected a process goal"));
		};
		let arg = &get.arg;
		let graph = &get.graph;
		let queue = &get.queue;
		let sender = &get.sender;

		match &node.node {
			tg::Selector::Id(id) => {
				{
					let mut graph = graph.lock().unwrap();
					graph.insert_local_root(id.clone());
				}
				queue.enqueue(arg.eager, id.clone())?;
			},
			tg::Selector::Specifier(specifier) => {
				graph
					.lock()
					.unwrap()
					.insert_local_selector(specifier.clone());
				let message = tg::sync::GetNodeMessage {
					process: goal.clone(),
					kind: None,
					subject: None,
					descendants: true,
					eager: arg.eager,
					priority: tg::sync::Priority::Normal,
					selector: tg::Selector::Specifier(specifier.clone()),
				};
				sender
					.send(Ok(tg::sync::GetMessage::Node(message)))
					.await
					.map_err(|error| tg::error!(!error, "failed to send the message"))?;
			},
		}
		Ok(())
	}
}
