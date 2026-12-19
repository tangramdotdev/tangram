use {
	crate::Component,
	futures::FutureExt as _,
	tangram_client::prelude::*,
	tangram_server_core::{Server, Session},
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

		// Create the creator permission and the command captures from the data with its tokens, so that the creator can access the process as soon as it is visible.
		let (captures, permissions) = if permissions {
			Self::create_queued_process_permissions(session, &id, &process.data, public).await?
		} else {
			(tangram_index::capture::Captures::default(), Vec::new())
		};

		// Include the child link with the queued data so the link cannot make the child visible before its data.
		let parent = process.parent.clone().filter(|_| process.link_parent);
		let (account, options) = if parent.is_some() {
			let account = session
				.server
				.components
				.usage
				.usage_account(session, &process.data.creator)
				.await?;
			let mut options = process.options.clone();
			options.clear_location_and_tokens();
			(account, options)
		} else {
			(None, tg::referent::Options::default())
		};

		// Create the record.
		let data = process
			.data
			.clone()
			.without_location_and_tokens_except_sync();
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let arg = tangram_index::process::put::Arg {
			account,
			boot,
			cached: false,
			captures,
			children: None,
			command: Some(
				data.command
					.objects()
					.into_iter()
					.map(|object| object.node)
					.collect(),
			),
			command_id: data.command.command_id()?.into(),
			data: Some(data),
			error: None,
			id: id.clone(),
			location: Some(location),
			log: None,
			metadata: tg::process::Metadata::default(),
			options,
			output: None,
			parent,
			permissions,
			principal: tg::Principal::Process(id),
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
			.objects()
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
		data.children.get_or_insert_default();
		data.exit = Some(1);
		data.finished_at = Some(server.clock.unix_timestamp());
		data.set_error(Some(error.map_right(tg::Referent::with_node)));
		data.started_at = None;
		data.status = tg::process::Status::Finished;
		let mut context = server.context.clone();
		context.principal = tg::Principal::Process(id.clone());
		let session = server.session(&context);
		let entry = tg::process::put::Arg {
			data,
			location: None,
			public: false,
		};
		let options = tangram_server_process_core::put::Options {
			command_sync: None,
			defer_index: false,
			location: None,
			outcome_sync: None,
			sequence,
			store_data: true,
		};
		self.put_process_local(&session, id, entry, options)
			.boxed()
			.await
			.map_err(|source| tg::error!(!source, process = %id, "failed to store the process"))?;
		let session = server.session(&server.context);
		self.spawn_process_finish_tasks(&session, id);

		Ok(())
	}
}
