use {
	crate::Component,
	futures::TryStreamExt as _,
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tangram_server_core::{
		Session,
		process::{PushProcessObjectsArg, PushProcessObjectsOutput},
	},
};

impl Component {
	pub(crate) async fn push_process_objects(
		&self,
		session: &Session,
		arg: PushProcessObjectsArg,
	) -> tg::Result<PushProcessObjectsOutput> {
		let PushProcessObjectsArg {
			eager,
			location,
			nodes,
			nonce,
		} = arg;

		let local = tg::Location::Local(tg::location::Local::default());
		// Push only the nodes, with every option set explicitly because the push defaults include process outputs, errors, and tag targets, reusing the destination nonce, and retrying with the process push retry options.
		let arg = tg::push::Arg {
			ancestors: tg::node::AncestorsPull::default(),
			destination: Some(location),
			eager,
			force: false,
			group_children: false,
			metadata: false,
			nodes,
			organization_children: false,
			process_children: false,
			process_command_objects: false,
			process_error_objects: false,
			process_log_objects: false,
			process_output_objects: false,
			public: false,
			sandbox_processes: false,
			source: Some(local),
			tag_targets: false,
			user_children: false,
		};
		let retry = session.server.config.process.push_retry.clone().into();
		let (header, stream) = session
			.server
			.components
			.push
			.push_for_process(session, arg, nonce, retry)
			.await?;
		let task = Task::spawn(move |_| async move {
			let mut stream = std::pin::pin!(stream);
			while let Some(event) = stream.try_next().await? {
				if let tg::progress::Event::Output(_) = event {
					return Ok(());
				}
			}
			Err(tg::error!(
				"the process object push ended without an output"
			))
		});
		let nodes = header.nodes;
		let output = PushProcessObjectsOutput { nodes, task };

		Ok(output)
	}
}
