use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::{body::Boxed as BoxBody, request::Ext as _, response::Ext as _},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn create_secret(
		&self,
		session: &Session,
		arg: tg::secret::create::Arg,
	) -> tg::Result<tg::secret::create::Output> {
		let location = session
			.server
			.account_location(arg.location.as_ref())
			.map_err(|error| tg::error!(!error, "failed to resolve the location"))?;
		if location.is_local() && !session.server.config.accounts {
			return Err(tg::error!("local account management is disabled"));
		}
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.create_secret_region(session, arg, region).await
			},
			tg::Location::Local(tg::location::Local { region: None })
				if !session.server.is_primary_region() =>
			{
				self.create_secret_primary_region(session, arg).await
			},
			tg::Location::Local(_) => self.create_secret_local(session, arg).await,
			tg::Location::Remote(remote) => self.create_secret_remote(session, arg, remote).await,
		}
	}

	async fn create_secret_local(
		&self,
		session: &Session,
		arg: tg::secret::create::Arg,
	) -> tg::Result<tg::secret::create::Output> {
		if matches!(session.context.principal, tg::Principal::Anonymous) {
			return Err(tg::error!("unauthorized"));
		}
		if arg.specifier.parent().is_none() {
			return Err(tg::error!(
				specifier = %arg.specifier,
				"a secret must be in a group, an organization, or a user"
			));
		}
		session
			.server
			.components
			.node
			.pull_ancestors(session, &arg.specifier, arg.ancestors.pull)
			.await?;
		let options = session
			.server
			.config
			.verification
			.write_retry
			.clone()
			.into();
		let component = self.clone();
		let session = session.clone();
		let output = tangram_futures::retry(&options, || {
			let arg = arg.clone();
			let component = component.clone();
			let session = session.clone();
			async move {
				match component.create_secret_local_attempt(&session, arg).await? {
					ControlFlow::Break(output) => Ok(ControlFlow::Break(output)),
					ControlFlow::Continue(()) => Ok(ControlFlow::Continue(tg::error!(
						"the named node ids kept changing while authorizing the write"
					))),
				}
			}
		})
		.await?;
		session
			.server
			.components
			.indexer
			.spawn_publish_database_index_queue_notification_task(&session.server);

		Ok(output)
	}

	async fn create_secret_local_attempt(
		&self,
		session: &Session,
		arg: tg::secret::create::Arg,
	) -> tg::Result<ControlFlow<tg::secret::create::Output>> {
		// Authorize the write on the secret's specifier, which requires write on its parent.
		let ids_by_specifier = session
			.server
			.components
			.node
			.try_get_ids_and_ancestors_for_specifiers(session, std::slice::from_ref(&arg.specifier))
			.await?;
		let permission = tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Write,
		);
		let authorized = session
			.authorize(
				tg::Selector::<tg::Id>::Specifier(arg.specifier.clone()),
				permission,
			)
			.await?
			.check_exhaustion()?;
		if !authorized.permissions.contains(permission)
			&& ids_by_specifier.values().any(Option::is_some)
		{
			return Err(tg::error!("unauthorized"));
		}

		// Create the secret.
		let component = self.clone();
		let session = session.clone();
		let output = session
			.server
			.database
			.run(|transaction| {
				let arg = arg.clone();
				let ids_by_specifier = ids_by_specifier.clone();
				let component = component.clone();
				let session = session.clone();
				async move {
					component
						.create_secret_local_with_transaction(
							&session,
							transaction,
							arg,
							&ids_by_specifier,
						)
						.await
				}
				.boxed()
			})
			.await?;

		Ok(output)
	}

	async fn create_secret_local_with_transaction(
		&self,
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		arg: tg::secret::create::Arg,
		ids_by_specifier: &BTreeMap<tg::Specifier, Option<tg::Id>>,
	) -> tg::Result<
		ControlFlow<ControlFlow<tg::secret::create::Output>, tangram_server_core::database::Error>,
	> {
		// Verify that the IDs that were authorized have not changed.
		let batch_size = session.server.config.sync.get.database.batch_size;
		match tangram_server_node_common::specifier::verify_ids_for_specifiers_with_transaction(
			transaction,
			ids_by_specifier,
			batch_size,
		)
		.await?
		{
			ControlFlow::Break(true) => (),
			ControlFlow::Break(false) => {
				return Ok(ControlFlow::Break(ControlFlow::Continue(())));
			},
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		// Insert the secret.
		let mut batch = tangram_index::write::Arg::default();
		let data = match self
			.insert_secret_with_transaction(session, transaction, &arg, &mut batch)
			.await?
		{
			ControlFlow::Break(data) => data,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};

		// Enqueue the index items.
		match session
			.server
			.components
			.indexer
			.enqueue_database_index_queue_with_transaction(&session.server, transaction, &batch)
			.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		// Create the output.
		let checksum = crate::checksum(&arg.value);
		let output = tg::secret::create::Output { checksum, data };

		Ok(ControlFlow::Break(ControlFlow::Break(output)))
	}

	async fn insert_secret_with_transaction(
		&self,
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		arg: &tg::secret::create::Arg,
		batch: &mut tangram_index::write::Arg,
	) -> tg::Result<ControlFlow<tg::secret::Data, tangram_server_core::database::Error>> {
		// Reject a specifier that is in use.
		let id =
			match tangram_server_node_common::specifier::try_get_id_for_specifier_with_transaction(
				transaction,
				&arg.specifier,
			)
			.await?
			{
				ControlFlow::Break(id) => id,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
		if id.is_some() {
			return Err(tg::error!(specifier = %arg.specifier, "the specifier is already in use"));
		}

		// Resolve or create the parent, collecting the index items of the ancestors that are created.
		let mut items = tangram_index::write::Arg::default();
		let parent = if arg.ancestors.create {
			match session
				.server
				.components
				.group
				.create_parent_groups_with_transaction(
					session,
					transaction,
					&arg.specifier,
					&mut items,
				)
				.await?
			{
				ControlFlow::Break(parent) => parent,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		} else {
			match session
				.server
				.components
				.group
				.resolve_parent_for_specifier_with_transaction(transaction, &arg.specifier)
				.await?
			{
				ControlFlow::Break(parent) => parent,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		};
		let groups = items
			.items
			.into_iter()
			.filter_map(|item| match item {
				tangram_index::Item::PutGroup(arg) => Some(*arg),
				item => {
					batch.items.push(item);
					None
				},
			})
			.collect();

		// Insert the specifier and the row.
		let id = tg::secret::Id::new();
		match tangram_server_node_common::specifier::insert_specifier_with_transaction(
			transaction,
			&id.clone().into(),
			parent.as_ref(),
			&arg.specifier,
		)
		.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
		let name = arg.specifier.name().to_owned();
		let sealed = self.0.cipher.seal(&id, &arg.value)?;
		let p = transaction.p();
		let statement = formatdoc!(
			"
				insert into secrets (id, key, name, parent, value)
				values ({p}1, {p}2, {p}3, {p}4, {p}5);
			"
		);
		let params = db::params![
			id.to_string(),
			sealed.key,
			name.clone(),
			parent.as_ref().map(ToString::to_string),
			sealed.value,
		];
		let result = transaction.execute(statement.into(), params).await;
		tangram_server_core::database::retry!(result, "failed to insert the secret");

		// Grant the creator admin on the secret, collecting the permissions that the grant puts.
		let mut grants = tangram_index::write::Arg::default();
		if !matches!(
			session.context.principal,
			tg::Principal::Anonymous | tg::Principal::Root
		) {
			let subject = session.context.principal.try_to_subject()?;
			let arg = tg::grant::grant::Arg {
				create: false,
				permissions: tg::Either::Left(
					tg::authorization::Permission::Secret(
						tg::authorization::permission::secret::Permission::Admin,
					)
					.into(),
				),
				resource: tg::Referent::with_node(tg::Selector::Id(id.clone().into())),
				subject: subject.into(),
			};
			match session
				.server
				.components
				.grant
				.grant_with_transaction(session, transaction, arg, &mut grants)
				.await?
			{
				ControlFlow::Break(_) => (),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}

		// Put the secret, its created ancestors, and its permissions in the index in one item, so that the index puts the permissions after the nodes.
		let mut permissions = Vec::new();
		for item in grants.items {
			match item {
				tangram_index::Item::PutPermission(arg) => permissions.push(*arg),
				item => batch.items.push(item),
			}
		}
		let item = tangram_index::secret::put::Arg {
			groups,
			id: id.clone(),
			parent: parent.clone(),
			permissions,
			specifier: arg.specifier.clone(),
		};
		batch
			.items
			.push(tangram_index::Item::PutSecret(Box::new(item)));

		// Create the data.
		let data = tg::secret::Data {
			id,
			name,
			parent,
			specifier: arg.specifier.clone(),
		};

		Ok(ControlFlow::Break(data))
	}

	async fn create_secret_primary_region(
		&self,
		session: &Session,
		mut arg: tg::secret::create::Arg,
	) -> tg::Result<tg::secret::create::Output> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		arg.location = Some(tg::Location::Local(tg::location::Local::default()).into());
		let output = client.create_secret(arg).await.map_err(|error| {
			tg::error!(!error, "failed to create the secret in the primary region")
		})?;

		Ok(output)
	}

	async fn create_secret_region(
		&self,
		session: &Session,
		mut arg: tg::secret::create::Arg,
		region: String,
	) -> tg::Result<tg::secret::create::Output> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: Some(region.clone()),
			})
			.into(),
		);
		let output = client
			.create_secret(arg)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to create the secret"))?;

		Ok(output)
	}

	async fn create_secret_remote(
		&self,
		session: &Session,
		mut arg: tg::secret::create::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<tg::secret::create::Output> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: remote.region.clone(),
			})
			.into(),
		);
		let output = client.create_secret(arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to create the secret"),
		)?;
		session
			.server
			.components
			.remote
			.invalidate_remote_cache(session, &remote.name)
			.await;

		Ok(output)
	}

	pub(crate) async fn create_secret_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;
		let output = self.create_secret(session, arg).await?;
		let (content_type, body) = match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::JSON)) => {
				let content_type = mime::APPLICATION_JSON;
				let body = serde_json::to_vec(&output).unwrap();
				(Some(content_type), BoxBody::with_bytes(body))
			},
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		};
		let mut response = http::Response::builder();
		if let Some(content_type) = content_type {
			response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		}
		let response = response.body(body).unwrap().boxed_body();
		Ok(response)
	}
}
