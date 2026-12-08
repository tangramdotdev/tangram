use {
	crate::Component, tangram_client::prelude::*, tangram_futures::task::Task,
	tangram_server_core::Session,
};

#[cfg(test)]
mod tests;

impl Component {
	pub(super) async fn spawn_process_push_command(
		&self,
		session: &Session,
		command: &mut tg::Referent<tg::Either<tg::process::spawn::CommandArg, tg::command::Id>>,
		location: &tg::Location,
	) -> tg::Result<()> {
		let objects = Self::spawn_process_command_objects(command)?;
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
			let sync = session
				.server
				.components
				.runner
				.push_scheduled_command(session, location.clone(), objects)
				.await?;
			Self::set_spawn_process_command_sync(command, &sync);
			return Ok(());
		}

		// Push the command objects, associating them with the destination sync before sending the spawn request.
		let nodes = objects
			.into_iter()
			.map(|object| object.map(Into::into))
			.collect();
		let arg = crate::PushProcessObjectsArg {
			eager: false,
			join: None,
			location: location.clone(),
			nodes,
			sync: None,
		};
		let output = self.push_process_objects(session, arg).await?;
		Self::set_spawn_process_command_sync(command, &output.sync);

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

	fn set_spawn_process_command_sync(
		command: &mut tg::Referent<tg::Either<tg::process::spawn::CommandArg, tg::command::Id>>,
		sync: &tg::Referent<tg::sync::Id>,
	) {
		Self::inherit_spawn_process_command_tokens(command, &sync.options.tokens);
	}

	pub(super) fn inherit_spawn_process_command_tokens(
		command: &mut tg::Referent<tg::Either<tg::process::spawn::CommandArg, tg::command::Id>>,
		tokens: &tg::authorization::Tokens,
	) {
		let options = tg::referent::Options {
			tokens: tokens.clone(),
			..Default::default()
		};
		command.options.tokens.inherit(tokens);
		if let tg::Either::Left(command) = &mut command.node {
			command.inherit_location_and_tokens(&options);
		}
	}
}
