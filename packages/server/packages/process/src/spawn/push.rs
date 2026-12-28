use {
	crate::Component, tangram_client::prelude::*, tangram_futures::task::Task,
	tangram_server_core::Session,
};

impl Component {
	pub(super) async fn spawn_process_push_command(
		&self,
		session: &Session,
		command: &mut tg::Either<tg::process::spawn::CommandArg, tg::node::Arg<tg::command::Id>>,
		location: &tg::Location,
	) -> tg::Result<()> {
		let objects = tg::process::spawn::command_objects(command)?;
		if objects.is_empty() {
			return Ok(());
		}

		// Route through the runner's centralized push queue when this server has a runner.
		if session
			.server
			.components
			.runner
			.local_runner_id(&session.server)
			.is_some()
		{
			session
				.server
				.components
				.runner
				.push_scheduled_command(session, location.clone(), objects)
				.await?;

			return Ok(());
		}

		// Start pushing the command objects before sending the spawn request.
		let nodes = objects
			.into_iter()
			.map(|object| object.map(Into::into))
			.collect();
		let arg = crate::PushProcessObjectsArg {
			eager: false,
			location: location.clone(),
			nodes,
			nonce: tg::Nonce::new(),
			retry: None,
		};
		let output = self.push_process_objects(session, arg).await?;

		// Keep transferring after the spawn response and its progress stream have been dropped.
		let session = session.clone();
		let location = location.clone();
		let mut task = Task::spawn(move |_| async move {
			let result = output
				.task
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "the command push task panicked"))
				.and_then(|result| result);
			if let Err(error) = result {
				tracing::error!(error = %error.trace(), "failed to push the process command");
			} else {
				tangram_server_core::checkpoint!(
					session.server,
					"process.spawn.command.push.finished"
				)
				.await;
			}
			if let tg::Location::Remote(remote) = location {
				session
					.server
					.components
					.remote
					.invalidate_remote_cache(&session, &remote.name)
					.await;
			}
		});
		task.detach();

		Ok(())
	}

	pub(crate) async fn cache_spawn_command_sync_permissions(
		session: &Session,
		principal: &tg::Principal,
		command: &tg::Either<tg::process::spawn::CommandArg, tg::node::Arg<tg::command::Id>>,
		sync: &tg::sync::Key,
	) -> tg::Result<()> {
		let objects = tg::process::spawn::command_objects(command)?
			.into_iter()
			.map(|object| object.node)
			.collect();
		Self::cache_sync_permissions(session, principal, principal, objects, sync).await;
		Ok(())
	}
}
