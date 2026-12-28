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
		parent: Option<&tg::process::Id>,
		outcome_sync: Option<tg::sync::Key>,
	) -> tg::Result<tg::process::control::FinishServerResponseOutput> {
		Self::spawn_publish_process_status_task(&session.server, id);
		tangram_server_core::checkpoint!(session.server, "process.control.finish", id = %id).await;
		let data = arg.data.clone();

		// Record the location with the finished write, so that it does not depend on the started write being indexed first.
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let options = tangram_server_process_core::put::Options {
			defer_index: true,
			location: Some(location),
			outcome_sync: outcome_sync.clone(),
			sequence: arg.sequence,
			store_data: true,
		};
		self.put_finished_process_local(session, id, arg.data, arg.children, options)
			.await?;
		// A shortcut parent can wait on the runner without the API observing the wait.
		if let (Some(parent), Some(sync), Some(output)) = (parent, outcome_sync, &data.output) {
			let mut objects = BTreeSet::new();
			output.children(&mut objects);
			let recipient = tg::Principal::Process(parent.clone());
			let source = tg::Principal::Process(id.clone());
			Self::cache_sync_permissions(session, &recipient, &source, objects, &sync).await;
		}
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
			+ i64::try_from(session.server.config.process.log.time_to_live.as_secs()).unwrap();
		let partition = tg::id::BuildHasher.hash_one(id)
			% session.server.config.process.log.cache_partition_total;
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

	pub(crate) async fn store_process_error(
		&self,
		session: &Session,
		error: tg::Either<tg::error::Data, tg::error::Id>,
	) -> tg::Either<tg::error::Data, tg::error::Id> {
		let tg::Either::Left(mut data) = error else {
			return error;
		};
		if !session.server.config.error.internal_locations {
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
			Ok(_) => tg::Either::Right(error.id()),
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
