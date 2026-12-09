use {
	crate::Component,
	num::ToPrimitive as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_index::prelude::*,
	tangram_server_core::Session,
	tangram_server_process_core::put::Options,
};

impl Component {
	pub(crate) async fn put_process(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::put::Arg,
	) -> tg::Result<tg::process::put::Output> {
		let location = session.local_location(arg.location.as_ref())?;

		let (mut output, trusted) = match location.clone() {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => (
				self.put_process_region(session, id, arg, region).await?,
				false,
			),
			tg::Location::Local(_) => {
				let options = Options {
					command_sync: None,
					defer_index: false,
					location: None,
					outcome_sync: None,
					sequence: 0,
					store_data: true,
				};
				(
					self.put_process_local(session, id, arg, options).await?,
					false,
				)
			},
			tg::Location::Remote(tg::location::Remote {
				name: remote,
				region,
			}) => {
				self.put_process_remote(session, id, arg, remote, region)
					.await?
			},
		};
		session
			.server
			.components
			.authorization
			.update_tokens_and_location(session, &mut output.tokens, None, &location, trusted)?;

		Ok(output)
	}

	pub async fn put_process_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::put::Arg,
		options: Options,
	) -> tg::Result<tg::process::put::Output> {
		tangram_server_process_common::validate_process_data(&arg.data)?;
		let principal = session.context.principal.clone();
		let output = self
			.put_process_local_inner(session, id, arg, principal, options)
			.await?;

		Ok(output)
	}

	pub(crate) async fn put_finished_process_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		data: tg::process::Data,
		options: Options,
	) -> tg::Result<()> {
		tangram_server_process_common::validate_process_data(&data)?;
		let principal = tg::Principal::Process(id.clone());

		let entry = tg::process::put::Arg {
			data,
			location: None,
			public: false,
		};
		self.put_process_local_inner(session, id, entry, principal, options)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to store the finished process"))?;

		Ok(())
	}

	fn finished_process_objects(data: &tg::process::Data) -> Vec<tg::Referent<tg::object::Id>> {
		let mut objects = data.command.objects();
		if let Some(error) = &data.error {
			match &error.node {
				tg::Either::Left(data) => {
					let mut children = BTreeSet::new();
					data.children(&mut children);
					objects.extend(
						children
							.into_iter()
							.map(|child| tg::Referent::new(child, error.options.clone())),
					);
				},
				tg::Either::Right(id) => {
					objects.push(tg::Referent::new(id.clone().into(), error.options.clone()));
				},
			}
		}
		if let Some(log) = &data.log {
			objects.push(log.clone().map(tg::object::Id::from));
		}
		if let Some(output) = data.output_with_location_and_tokens() {
			output.children_with_tokens(&mut objects);
		}

		objects
	}

	pub(crate) async fn put_process_local_inner(
		&self,
		session: &Session,
		id: &tg::process::Id,
		mut arg: tg::process::put::Arg,
		principal: tg::Principal,
		options: Options,
	) -> tg::Result<tg::process::put::Output> {
		let Options {
			command_sync,
			defer_index,
			location,
			outcome_sync,
			sequence,
			store_data,
		} = options;
		let now = session.server.clock.unix_timestamp();

		// Associate the command and outcome objects with their syncs, both for the capture and in the stored data.
		let process_principal = tg::Principal::Process(id.clone());
		let mut token_data = arg.data.clone();
		if let Some(sync) = &command_sync {
			Self::add_process_command_sync_tokens(
				session,
				&process_principal,
				&mut token_data,
				&sync.node,
			)?;
		}
		if let Some(sync) = &outcome_sync {
			Self::add_process_outcome_sync_tokens(
				session,
				&process_principal,
				&mut token_data,
				&sync.node,
			)?;
		}

		// Preserve the child authorization tokens separately from the canonical process data, and keep only the local scoped sync tokens.
		let children = arg.data.children.take();
		arg.data = arg.data.without_location_and_tokens_except_sync();
		if let Some(sync) = &command_sync {
			Self::add_process_command_sync_tokens(
				session,
				&process_principal,
				&mut arg.data,
				&sync.node,
			)?;
		}
		if let Some(sync) = &outcome_sync {
			Self::add_process_outcome_sync_tokens(
				session,
				&process_principal,
				&mut arg.data,
				&sync.node,
			)?;
		}

		// Create the index arguments.
		let error_objects = arg.data.error.as_ref().map(|error| match &error.node {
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
			output.node.children(&mut output_objects);
		}
		let output_objects = arg
			.data
			.output
			.as_ref()
			.map(|_| output_objects.into_iter().collect::<Vec<_>>());
		let log_object = Some(tg::update::Update::from(
			arg.data.log.clone().map(|log| log.node.into()),
		));
		let destination = id.clone().into();
		let objects = Self::finished_process_objects(&token_data)
			.into_iter()
			.map(|object| object.map(Into::into));
		let captures = session.server.components.authorization.create_captures(
			session,
			destination,
			None,
			objects.into_iter().collect(),
			principal.clone(),
			now,
		)?;
		let data = store_data.then(|| arg.data.clone());
		let mut put_process_arg = tangram_index::process::put::Arg {
			account: None,
			boot: None,
			cached: false,
			captures,
			children,
			command: Some(
				arg.data
					.command
					.objects()
					.into_iter()
					.map(|object| object.node)
					.collect(),
			),
			command_id: arg.data.command.command_id()?.into(),
			data,
			error: Some(error_objects.into()),
			id: id.clone(),
			location,
			log: log_object,
			metadata: tg::process::Metadata::default(),
			options: tg::referent::Options::default(),
			output: Some(output_objects.into()),
			parent: None,
			permissions: Vec::new(),
			principal: principal.clone(),
			sandbox: None,
			sequence,
			storage: tg::process::storage::Set::NODE,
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
		put_process_arg.account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;

		// Put the process in the index.
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(put_process_arg))],
		};
		let result = if defer_index {
			session
				.server
				.components
				.indexer
				.enqueue(
					&session.server,
					tangram_server_core::indexer::EnqueueArg::with_index(arg),
				)
				.await
		} else {
			session
				.server
				.index
				.write(arg)
				.await
				.and_then(std::convert::identity)
				.map(|_| ())
		};
		result
			.map_err(|error| tg::error!(!error, %id, "failed to put the process in the index"))?;

		// Issue tokens only for permissions established by the write or the principal's inherent authority.
		let tokens = if principal == tg::Principal::Process(id.clone()) && defer_index {
			tg::authorization::Tokens::default()
		} else {
			let inherent = session.context.principal.is_root()
				|| session.context.principal == tg::Principal::Process(id.clone());
			let permissions = if inherent {
				self.process_permission_for_data(session, &token_data)
			} else if token_data.children.is_some() {
				tg::authorization::permission::process::Set::NODE
			} else {
				tg::authorization::permission::process::Set::empty()
			};
			let permissions = permissions
				.iter()
				.map(tg::authorization::Permission::Process)
				.collect::<Vec<_>>();
			let token = if permissions.is_empty() {
				None
			} else {
				session.server.components.authorization.create_token(
					session,
					id.clone().into(),
					permissions,
					permission_expires_at,
				)?
			};
			tg::authorization::Tokens::with_authorization(token)
		};

		Ok(tg::process::put::Output { tokens })
	}

	async fn put_process_region(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::put::Arg,
		region: String,
	) -> tg::Result<tg::process::put::Output> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, %id, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.clone()),
		});
		let arg = tg::process::put::Arg {
			location: Some(location.into()),
			..arg
		};
		let output = client
			.put_process(id, arg)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to put the process"))?;
		Ok(output)
	}

	async fn put_process_remote(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::put::Arg,
		remote: String,
		region: Option<String>,
	) -> tg::Result<(tg::process::put::Output, bool)> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, %id, "failed to get the remote client"),
			)?;
		let trusted = client.trusted();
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
			.put_process(id, arg)
			.await
			.map_err(|error| tg::error!(!error, remote = %remote, "failed to put the process"))?;
		Ok((output, trusted))
	}

	pub(crate) async fn put_process_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		id: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Parse the process id.
		let id = id
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the process id"))?;

		// Get the arg.
		let arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		// Put the process.
		let output = Box::pin(self.put_process(session, &id, arg))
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
