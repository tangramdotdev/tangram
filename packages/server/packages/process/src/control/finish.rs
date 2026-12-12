use {
	crate::Component,
	std::{collections::BTreeSet, hash::BuildHasher as _},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(super) async fn finish_process_control_request(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::control::FinishClientRequestArg,
		command_sync: Option<(tg::Principal, tg::sync::Id)>,
		outcome_sync: Option<tg::Referent<tg::sync::Id>>,
	) -> tg::Result<tg::process::control::FinishServerResponseOutput> {
		Self::spawn_publish_process_status_task(&session.server, id);
		tangram_server_core::checkpoint!(session.server, "process.control.finish", id = %id).await;
		let data = arg.data.clone();

		// Record the location with the finished write, so that it does not depend on the started write being indexed first.
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let options = tangram_server_process_core::put::Options {
			command_sync,
			defer_index: true,
			location: Some(location),
			outcome_sync,
			sequence: arg.sequence,
			store_data: true,
		};
		self.put_finished_process_local(session, id, arg.data, options)
			.await?;
		self.expire_process_log_cache(session, id, &data).await?;

		Self::spawn_publish_process_stdio_close_message_task(
			&session.server,
			id,
			tg::process::stdio::Stream::Stdin,
		);
		tangram_server_core::checkpoint!(session.server, "process.control.finish.submitted", process = %id).await;

		Ok(tg::process::control::FinishServerResponseOutput {})
	}

	pub async fn expire_process_log_cache(
		&self,
		session: &Session,
		id: &tg::process::Id,
		data: &tg::process::Data,
	) -> tg::Result<()> {
		if !data.stdout.is_log() && !data.stderr.is_log() {
			return Ok(());
		}
		if data.log.is_none() {
			let arg = tangram_cache::log::length::Arg {
				process: id.clone(),
				streams: BTreeSet::from([
					tg::process::stdio::Stream::Stderr,
					tg::process::stdio::Stream::Stdout,
				]),
			};
			let (end, length) = tokio::try_join!(
				session.server.cache.try_get_log_end(id),
				session.server.cache.try_get_log_length(arg),
			)?;
			if end.is_none() && length.is_none() {
				return Ok(());
			}
		}
		let finished_at = data
			.finished_at
			.ok_or_else(|| tg::error!("missing the process finish timestamp"))?;
		let expires_at = finished_at
			+ i64::try_from(session.server.config.process.log_time_to_live.as_secs()).unwrap();
		let partition = tg::id::BuildHasher.hash_one(id)
			% session.server.config.process.log_cache_partition_total;
		let entry = tangram_cache::log::cache::Entry {
			expires_at,
			partition,
			process: id.clone(),
		};
		let arg = tangram_cache::log::cache::put::Arg { entry };
		session
			.server
			.cache
			.put_log_cache_entry(arg)
			.await
			.map_err(
				|error| tg::error!(!error, %id, "failed to register the log cache expiration"),
			)?;
		Ok(())
	}

	pub(crate) fn add_process_command_sync_tokens(
		session: &Session,
		principal: &tg::Principal,
		data: &mut tg::process::Data,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let mut create_token = |object: &tg::object::Id, _: &mut tg::authorization::Tokens| {
			session
				.server
				.components
				.authorization
				.create_sync_scoped_token(
					session,
					object.clone().into(),
					vec![subtree],
					principal.clone(),
					sync.clone(),
				)
		};
		match &mut data.command.node {
			tg::Either::Left(command) => {
				Self::add_tokens_to_process_get_command(session, command, &mut create_token)?;
			},
			tg::Either::Right(id) => {
				if let Some(token) =
					create_token(&id.clone().into(), &mut data.command.options.tokens)?
				{
					let resource = tg::Id::from(id.clone());
					data.command
						.options
						.tokens
						.insert_local_authorization(token);
					data.command.options.tokens.normalize(Some(&resource));
				}
			},
		}
		Ok(())
	}

	pub(crate) fn add_process_outcome_sync_tokens(
		session: &Session,
		principal: &tg::Principal,
		data: &mut tg::process::Data,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let mut create_token = |object: &tg::object::Id, _: &mut tg::authorization::Tokens| {
			session
				.server
				.components
				.authorization
				.create_sync_scoped_token(
					session,
					object.clone().into(),
					vec![subtree],
					principal.clone(),
					sync.clone(),
				)
		};
		if let Some(error) = &mut data.error {
			match &mut error.node {
				tg::Either::Left(error) => {
					Self::add_tokens_to_process_get_error(session, error, &mut create_token)?;
				},
				tg::Either::Right(id) => {
					if let Some(token) =
						create_token(&id.clone().into(), &mut error.options.tokens)?
					{
						let resource = tg::Id::from(id.clone());
						error.options.tokens.insert_local_authorization(token);
						error.options.tokens.normalize(Some(&resource));
					}
				},
			}
		}
		if let Some(log) = &mut data.log
			&& let Some(token) = create_token(&log.node.clone().into(), &mut log.options.tokens)?
		{
			let resource = tg::Id::from(log.node.clone());
			log.options.tokens.insert_local_authorization(token);
			log.options.tokens.normalize(Some(&resource));
		}
		if let Some(output) = &mut data.output {
			session
				.server
				.components
				.authorization
				.add_tokens_to_value_data(&mut output.node, &mut create_token)?;
		}
		Ok(())
	}

	pub(crate) async fn store_process_error(
		&self,
		session: &Session,
		error: tg::Either<tg::error::Data, tg::Referent<tg::error::Id>>,
	) -> tg::Either<tg::error::Data, tg::Referent<tg::error::Id>> {
		let tg::Either::Left(mut data) = error else {
			return error;
		};
		if !session.server.config.advanced.internal_error_locations {
			data.remove_internal_locations();
		}

		let object = match tg::error::Object::try_from_data(data.clone()) {
			Ok(object) => object,
			Err(error) => {
				let error = tg::error!(!error, "failed to create the error object");
				tracing::error!(error = %error.trace(), "failed to store the process error");
				return tg::Either::Left(data);
			},
		};

		let error = tg::Error::with_object(object);
		let result = error.store_with_instance(session).await;
		match result {
			Ok(_) => tg::Either::Right(error.to_referent()),
			Err(error) => {
				tracing::error!(error = %error.trace(), "failed to store the process error");
				tg::Either::Left(data)
			},
		}
	}

	pub fn spawn_process_finish_tasks(&self, session: &Session, id: &tg::process::Id) {
		// Spawn a task to publish the stdin close message.
		Self::spawn_publish_process_stdio_close_message_task(
			&session.server,
			id,
			tg::process::stdio::Stream::Stdin,
		);

		// Spawn a task to publish the status.
		Self::spawn_publish_process_status_task(&session.server, id);
	}
}
