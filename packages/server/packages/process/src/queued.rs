use {
	crate::Component,
	futures::FutureExt as _,
	tangram_client::prelude::*,
	tangram_server_core::{Server, Session},
	tg::process::data::CommandExt as _,
};

impl Component {
	/// Create the queued record of a process, which is visible until its runner connects, with the permissions of its creator and the public permission of a public process if requested. The boot is the boot of the sandbox that the process belongs to, if its holder knows it.
	pub(crate) async fn create_queued_process_arg(
		session: &Session,
		process: &tg::runner::control::Process,
		sandbox: &tg::sandbox::Id,
		boot: Option<u64>,
		now: i64,
		permissions: bool,
		public: bool,
	) -> tg::Result<tangram_index::process::put::Arg> {
		let id = process
			.id
			.clone()
			.ok_or_else(|| tg::error!("expected the queued process to have an id"))?;

		let data = process.to_data(&id);

		// Create the creator permission and the command captures from the data, so that the creator can access the process as soon as it is visible.
		let (captures, permissions) = if permissions {
			Self::create_queued_process_permissions(session, &id, &data, process, public).await?
		} else {
			(tangram_index::capture::Captures::default(), Vec::new())
		};

		// Include the child link with the queued data so the link cannot make the child visible before its data.
		let parent = process.parent.clone().filter(|_| process.link_parent);
		let (account, name) = if parent.is_some() {
			let account = session
				.server
				.components
				.usage
				.usage_account(session, &data.creator)
				.await?;
			let name = process.name.clone();
			(account, name)
		} else {
			(None, tg::Name::default())
		};

		// Create the record.
		let data = data.without_location();
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let arg = tangram_index::process::put::Arg {
			account,
			boot,
			cached: false,
			captures,
			children: None,
			command: Some(data.command.objects()),
			command_id: data.command.command_id()?.into(),
			data: Some(data),
			error: None,
			id: id.clone(),
			location: Some(location),
			log: None,
			metadata: tg::process::Metadata::default(),
			name,
			output: None,
			parent,
			parent_process: None,
			permissions,
			principal: tg::Principal::Process(id),
			queue: None,
			sandbox: Some(sandbox.clone()),
			sequence: 0,
			storage: tg::process::storage::Set::NODE,
			strict: false,
			time_to_touch: session.server.config.process.time_to_touch,
			touched_at: now,
		};

		Ok(arg)
	}

	/// Create the permission that lets the creator of a queued process access it, the temporary public permission of a public process, and the captures that give the process the creator's access to its command.
	async fn create_queued_process_permissions(
		session: &Session,
		id: &tg::process::Id,
		data: &tg::process::Data,
		process: &tg::runner::control::Process,
		public: bool,
	) -> tg::Result<(
		tangram_index::capture::Captures,
		Vec<tangram_index::permission::put::Arg>,
	)> {
		let config = &session.server.config.process;
		let permissions = tangram_server_process_core::permission::spawn_permission_args(
			&data.creator,
			&data.owner,
			public,
			id,
			data.created_at,
			config.permission_time_to_live,
			config.permission_time_to_touch,
		)?;
		let roots = data
			.command
			.object_args(&process.command_ancestors)
			.into_iter()
			.map(|root| root.map(Into::into))
			.collect();
		let captures = session
			.server
			.components
			.authorization
			.create_captures(
				session,
				id.clone().into(),
				None,
				roots,
				data.creator.clone(),
				data.created_at,
			)
			.await?;
		let output = (captures, permissions);

		Ok(output)
	}

	/// Record the failure of a queued process that will never start, which its holder does from its own memory. Run the follow-up work only if the index applies the record.
	pub(crate) async fn finish_queued_process(
		&self,
		server: &Server,
		id: &tg::process::Id,
		mut data: tg::process::Data,
		error: tg::Either<tg::error::Data, tg::error::Id>,
		sequence: u64,
	) -> tg::Result<()> {
		data.cacheable = false;
		data.exit = Some(1);
		data.finished_at = Some(server.clock.unix_timestamp());
		data.set_error(Some(error));
		data.started_at = None;
		data.status = tg::process::Status::Finished;
		let mut context = server.context.clone();
		context.principal = tg::Principal::Process(id.clone());
		let session = server.session(&context);
		let options = tangram_server_process_core::put::Options {
			defer_index: false,
			location: None,
			outcome_sync: None,
			sequence,
			store_data: true,
		};
		let account = Self::process_usage_account(&session).await?;
		self.put_finished_process_local(&session, id, data, Vec::new(), options, account)
			.boxed()
			.await
			.map_err(|source| tg::error!(!source, process = %id, "failed to store the process"))?;
		let session = server.session(&server.context);
		self.spawn_process_finish_tasks(&session, id);

		Ok(())
	}
}
