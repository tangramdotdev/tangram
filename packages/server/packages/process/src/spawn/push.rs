use {
	crate::Component, std::collections::BTreeMap, tangram_client::prelude::*,
	tangram_futures::task::Task, tangram_server_core::Session,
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

		// Route through the runner's single push sync when a process running on this runner spawns a scheduled child on its home remote.
		if let tg::Principal::Process(parent) = &session.context.principal
			&& session
				.server
				.components
				.runner
				.local_runner_id(&session.server)
				.is_some()
			&& Self::spawn_process_runner_matches_location(session, location)
			&& session
				.server
				.components
				.runner
				.state()
				.try_get_process_sandbox(parent)
				.is_some()
		{
			session
				.server
				.components
				.runner
				.enqueue_scheduled_command(session, location.clone(), objects)
				.await?;
			return Ok(());
		}

		// Push the command objects, associating each with its scoped destination sync token before sending the spawn request.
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
		Self::set_spawn_process_command_node_tokens(command, &output.nodes);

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

	pub(super) fn set_spawn_process_command_node_tokens(
		command: &mut tg::Referent<tg::Either<tg::process::spawn::CommandArg, tg::command::Id>>,
		nodes: &[tg::Referent<tg::Id>],
	) {
		let mut tokens = BTreeMap::<tg::object::Id, tg::authorization::Tokens>::new();
		for node in nodes {
			if let Ok(id) = tg::object::Id::try_from(node.node.clone()) {
				let resource = tg::Id::from(id.clone());
				tokens
					.entry(id)
					.or_default()
					.inherit_with_resource(&node.options.tokens, Some(&resource));
			}
		}
		Self::update_spawn_process_command_object_tokens(command, &mut |target, id| {
			if let Some(source) = tokens.get(id) {
				let resource = tg::Id::from(id.clone());
				target.inherit_with_resource(source, Some(&resource));
			}
		});
	}

	pub(crate) fn add_spawn_process_command_sync_tokens(
		session: &Session,
		principal: &tg::Principal,
		command: &mut tg::Referent<tg::Either<tg::process::spawn::CommandArg, tg::command::Id>>,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let mut error = None;
		Self::update_spawn_process_command_object_tokens(command, &mut |target, id| {
			if error.is_some() {
				return;
			}
			let resource = tg::Id::from(id.clone());
			match session
				.server
				.components
				.authorization
				.create_sync_scoped_token(
					session,
					resource.clone(),
					vec![subtree],
					principal.clone(),
					sync.clone(),
				) {
				Ok(Some(token)) => {
					target.insert_local_authorization(token);
					target.normalize(Some(&resource));
				},
				Ok(None) => {},
				Err(err) => error = Some(err),
			}
		});
		if let Some(error) = error {
			return Err(error);
		}
		Ok(())
	}

	#[cfg(test)]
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

	fn update_spawn_process_command_object_tokens(
		command: &mut tg::Referent<tg::Either<tg::process::spawn::CommandArg, tg::command::Id>>,
		update: &mut impl FnMut(&mut tg::authorization::Tokens, &tg::object::Id),
	) {
		match &mut command.node {
			tg::Either::Left(command) => {
				if let Some(artifact) = &command.executable.node.artifact {
					let id = tg::object::Id::from(artifact.clone());
					update(&mut command.executable.options.tokens, &id);
				}
				for value in command.args.iter_mut().chain(command.env.values_mut()) {
					let (tg::command::data::Value::String(value)
					| tg::command::data::Value::Value(value)) = value;
					tangram_server_process_common::update_process_value_tokens(value, update);
				}
				if let Some(stdin) = &mut command.stdin {
					let id = tg::object::Id::from(stdin.node.clone());
					update(&mut stdin.options.tokens, &id);
				}
			},
			tg::Either::Right(id) => {
				let id = tg::object::Id::from(id.clone());
				update(&mut command.options.tokens, &id);
			},
		}
	}
}
