use {
	crate::Component,
	num::ToPrimitive as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_index::prelude::*,
	tangram_server_core::{Session, authorization::cache},
	tangram_server_process_core::put::Options,
	tg::process::data::CommandExt as _,
};

enum Capture {
	All,
	Outcome,
}

impl Component {
	pub(crate) async fn put_process(
		&self,
		session: &Session,
		arg: tg::process::put::Arg,
	) -> tg::Result<tg::process::put::Output> {
		let location = session.local_location(arg.location.as_ref())?;

		let output = match location.clone() {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.put_process_region(session, arg, region).await?
			},
			tg::Location::Local(_) => {
				let options = Options {
					defer_index: false,
					location: None,
					outcome_sync: None,
					sequence: 0,
					store_data: true,
				};
				self.put_process_local(session, arg, options).await?
			},
			tg::Location::Remote(tg::location::Remote {
				name: remote,
				region,
			}) => {
				self.put_process_remote(session, arg, remote, region)
					.await?
			},
		};

		Ok(output)
	}

	pub async fn put_process_local(
		&self,
		session: &Session,
		arg: tg::process::put::Arg,
		options: Options,
	) -> tg::Result<tg::process::put::Output> {
		tangram_server_process_common::validate_process_data(&arg.data)?;
		if let Some(children) = &arg.children {
			tangram_server_process_common::validate_process_children(children)?;
		}
		let principal = session.context.principal.clone();
		let account = Self::process_usage_account(session).await?;
		let output = self
			.put_process_local_inner(session, arg, principal, options, Capture::All, account)
			.await?;

		Ok(output)
	}

	pub(crate) async fn put_finished_process_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		data: tg::process::Data,
		children: Vec<tg::process::data::Child>,
		options: Options,
		account: Option<tg::usage::Account>,
	) -> tg::Result<()> {
		data.validate_id(id)?;
		tangram_server_process_common::validate_process_data(&data)?;
		tangram_server_process_common::validate_process_children(&children)?;
		let principal = tg::Principal::Process(id.clone());

		let entry = tg::process::put::Arg {
			children: Some(children),
			data,
			location: None,
			public: false,
		};
		self.put_process_local_inner(
			session,
			entry,
			principal,
			options,
			Capture::Outcome,
			account,
		)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to store the finished process"))?;

		Ok(())
	}

	pub(crate) async fn process_usage_account(
		session: &Session,
	) -> tg::Result<Option<tg::usage::Account>> {
		session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await
	}

	async fn put_process_local_inner(
		&self,
		session: &Session,
		mut arg: tg::process::put::Arg,
		principal: tg::Principal,
		options: Options,
		capture: Capture,
		account: Option<tg::usage::Account>,
	) -> tg::Result<tg::process::put::Output> {
		let Options {
			defer_index,
			location,
			outcome_sync,
			sequence,
			store_data,
		} = options;
		let now = session.server.clock.unix_timestamp();

		// Associate the outcome objects with their sync for capture.
		let process_principal = tg::Principal::Process(arg.data.id.clone());
		if let Some(sync) = &outcome_sync {
			Self::cache_process_outcome_sync_permissions(
				session,
				&process_principal,
				&arg.data,
				sync,
			)
			.await;
		}

		// Keep the complete referents for capture and strip locations from the stored data.
		let process_data = arg.data.clone();
		let id = &process_data.id;
		arg.data = arg.data.without_location();

		// Create the index arguments.
		let error_objects = arg.data.error.as_ref().map(|error| match error {
			tg::Either::Left(data) => {
				let mut children = BTreeSet::new();
				data.children(&mut children);
				children.into_iter().collect::<Vec<_>>()
			},
			tg::Either::Right(id) => {
				let id = id.clone().into();
				vec![id]
			},
		});
		let mut output_objects = BTreeSet::new();
		if let Some(output) = &arg.data.output {
			output.children(&mut output_objects);
		}
		let output_objects = arg
			.data
			.output
			.as_ref()
			.map(|_| output_objects.into_iter().collect::<Vec<_>>());
		let log_object = Some(tg::update::Update::from(
			arg.data.log.clone().map(Into::into),
		));
		let destination = id.clone().into();
		let command = arg.data.command.objects();
		// Queueing or starting a process already scheduled command capture.
		// Still capture returned inputs because the process may have gained permissions.
		let mut objects = Self::outcome_objects(&process_data);
		if matches!(capture, Capture::All) {
			objects.extend(command.iter().cloned());
		}
		let captures = if objects.is_empty() {
			tangram_index::capture::Captures::default()
		} else {
			let objects = objects
				.into_iter()
				.map(|id| tg::node::Arg::with_node(id.into()))
				.collect();
			session
				.server
				.components
				.authorization
				.create_captures(session, destination, None, objects, principal.clone(), now)
				.await?
		};
		let data = store_data.then(|| arg.data.clone());
		let mut put_process_arg = tangram_index::process::put::Arg {
			account,
			boot: None,
			cached: false,
			captures,
			children: arg.children.clone(),
			command: Some(command),
			command_id: arg.data.command.command_id()?.into(),
			data,
			error: Some(error_objects.into()),
			id: id.clone(),
			location,
			log: log_object,
			metadata: tg::process::Metadata::default(),
			name: tg::Name::default(),
			output: Some(output_objects.into()),
			parent: None,
			parent_process: None,
			permissions: Vec::new(),
			principal: principal.clone(),
			queue: None,
			sandbox: None,
			sequence,
			storage: tg::process::storage::Set::NODE,
			strict: false,
			time_to_touch: session.server.config.process.time_to_touch,
			touched_at: now,
		};
		let permission_expires_at = now
			+ session
				.server
				.config
				.process
				.permission_time_to_live
				.as_secs()
				.to_i64()
				.unwrap();
		let config = &session.server.config.process;
		let mut subjects = Vec::new();
		match &session.context.principal {
			tg::Principal::Anonymous | tg::Principal::Root => (),
			principal => subjects.push(principal.try_to_subject()?),
		}
		let owner_permission = tangram_server_process_core::permission::owner_permission_arg(
			&arg.data.owner,
			id,
			now,
			config.permission_time_to_live,
			config.permission_time_to_touch,
		)?;
		if owner_permission.is_none()
			&& (arg.public || matches!(session.context.principal, tg::Principal::Anonymous))
		{
			subjects.push(tg::authorization::Subject::Public);
		}
		let permissions = tg::authorization::permission::process::Set::NODE;
		for subject in subjects {
			let permission = tangram_server_process_core::permission::permission_arg(
				subject,
				permissions,
				id,
				now,
				config.permission_time_to_live,
				config.permission_time_to_touch,
			)?;
			put_process_arg.permissions.push(permission);
		}
		put_process_arg.permissions.extend(owner_permission);

		// Put the process in the index.
		let write = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(put_process_arg))],
		};
		let result = if defer_index {
			session
				.server
				.components
				.indexer
				.enqueue(
					&session.server,
					tangram_server_core::indexer::EnqueueArg::with_index(write),
				)
				.await
		} else {
			session
				.server
				.index
				.write(write)
				.await
				.and_then(std::convert::identity)
				.map(|_| ())
		};
		result
			.map_err(|error| tg::error!(!error, %id, "failed to put the process in the index"))?;

		if principal != tg::Principal::Process(id.clone()) || !defer_index {
			let inherent = session.context.principal.is_root()
				|| session.context.principal == tg::Principal::Process(id.clone());
			let permissions = if inherent {
				self.process_permission_for_data(
					session,
					&process_data,
					arg.children.as_deref().unwrap_or_default(),
				)
				.await?
			} else if arg.children.is_some() {
				tg::authorization::permission::process::Set::NODE
			} else {
				tg::authorization::permission::process::Set::empty()
			};
			let permissions = permissions
				.iter()
				.map(tg::authorization::Permission::Process);
			session
				.cache_permissions(
					cache::Arg::new(id.clone(), permissions).expires_at(permission_expires_at),
				)
				.await;
		}

		Ok(tg::process::put::Output {})
	}

	async fn put_process_region(
		&self,
		session: &Session,
		arg: tg::process::put::Arg,
		region: String,
	) -> tg::Result<tg::process::put::Output> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, id = %arg.data.id, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.clone()),
		});
		let arg = tg::process::put::Arg {
			location: Some(location.into()),
			..arg
		};
		let output = client
			.put_process(arg)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to put the process"))?;
		Ok(output)
	}

	async fn put_process_remote(
		&self,
		session: &Session,
		arg: tg::process::put::Arg,
		remote: String,
		region: Option<String>,
	) -> tg::Result<tg::process::put::Output> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, id = %arg.data.id, "failed to get the remote client"),
			)?;

		let location = region.as_deref().map_or_else(
			|| tg::Location::Local(tg::location::Local::default()),
			|region| {
				tg::Location::Local(tg::location::Local {
					region: Some(region.to_owned()),
				})
			},
		);
		let arg = tg::process::put::Arg {
			location: Some(location.into()),
			..arg
		};
		let output = client
			.put_process(arg)
			.await
			.map_err(|error| tg::error!(!error, remote = %remote, "failed to put the process"))?;
		Ok(output)
	}

	pub(crate) async fn put_process_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Get the arg.
		let arg = request
			.json::<tg::process::put::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		// Put the process.
		let id = arg.data.id.clone();
		let output = Box::pin(self.put_process(session, arg))
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to put the process"))?;

		// Create the response.
		match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::JSON)) => (),
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		}

		let response = http::Response::builder()
			.json(output)
			.map_err(|error| tg::error!(!error, "failed to serialize the response"))?
			.unwrap()
			.boxed_body();
		Ok(response)
	}
}
