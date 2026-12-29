use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn add_group_member(
		&self,
		session: &Session,
		group: &tg::group::Selector,
		arg: tg::group::members::add::Arg,
	) -> tg::Result<()> {
		let location = session
			.default_location(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the location"))?;
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.add_group_member_region(session, group, arg, region)
					.await
			},
			tg::Location::Local(tg::location::Local { region: None })
				if !session.server.is_primary_region() =>
			{
				self.add_group_member_primary_region(session, group, arg)
					.await
			},
			tg::Location::Local(_) => {
				self.add_group_member_local(session, group, &arg.member)
					.await
			},
			tg::Location::Remote(remote) => {
				self.add_group_member_remote(session, group, arg, remote)
					.await
			},
		}
	}

	async fn add_group_member_local(
		&self,
		session: &Session,
		group: &tg::group::Selector,
		member: &tg::group::Member,
	) -> tg::Result<()> {
		// Resolve the group.
		let selector = match group {
			tg::Selector::Id(id) => tg::Selector::Id(id.clone().into()),
			tg::Selector::Specifier(specifier) => tg::Selector::Specifier(specifier.clone()),
		};
		let Some((id, _)) = session
			.server
			.components
			.node
			.try_resolve_named_node(session, &selector)
			.await?
		else {
			return Err(tg::error!(missing, "failed to find the group"));
		};
		let Ok(group) = tg::group::Id::try_from(id) else {
			return Err(tg::error!(missing, "failed to find the group"));
		};
		let group = tg::Selector::Id(group);

		// Authorize the change.
		let permission = tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Admin,
		);
		let verify_arg = tangram_server_core::verify::Arg::new(group.clone()).required(permission);
		if session.try_authorize(verify_arg).await?.is_none() {
			return Err(tg::error!(missing, "failed to find the group"));
		}

		// Add the member.
		let component = self.clone();
		let session = session.clone();
		session
			.server
			.database
			.run(|transaction| {
				let group = group.clone();
				let member = member.clone();
				let component = component.clone();
				let session = session.clone();
				async move {
					component
						.add_group_member_local_with_transaction(
							&session,
							transaction,
							&group,
							&member,
						)
						.await
				}
				.boxed()
			})
			.await?;
		session
			.server
			.components
			.indexer
			.spawn_publish_database_index_queue_notification_task(&session.server);
		Ok(())
	}

	async fn add_group_member_local_with_transaction(
		&self,
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		group: &tg::group::Selector,
		member: &tg::group::Member,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let mut batch = tangram_index::write::Arg::default();
		match self
			.add_group_member_with_transaction(session, transaction, group, member, &mut batch)
			.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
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

		Ok(ControlFlow::Break(()))
	}

	async fn add_group_member_primary_region(
		&self,
		session: &Session,
		group: &tg::group::Selector,
		mut arg: tg::group::members::add::Arg,
	) -> tg::Result<()> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		arg.location = Some(tg::Location::Local(tg::location::Local::default()).into());
		client.add_group_member(group, arg).await.map_err(|error| {
			tg::error!(
				!error,
				"failed to add the group member in the primary region"
			)
		})?;

		Ok(())
	}

	async fn add_group_member_region(
		&self,
		session: &Session,
		group: &tg::group::Selector,
		mut arg: tg::group::members::add::Arg,
		region: String,
	) -> tg::Result<()> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: Some(region.clone()),
			})
			.into(),
		);
		client.add_group_member(group, arg).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to add the group member"),
		)?;

		Ok(())
	}

	async fn add_group_member_remote(
		&self,
		session: &Session,
		group: &tg::group::Selector,
		mut arg: tg::group::members::add::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<()> {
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
		client.add_group_member(group, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to add the group member"),
		)?;
		session
			.server
			.components
			.response
			.invalidate_responses(session, tg::Location::Remote(remote))
			.await;

		Ok(())
	}

	pub(crate) async fn add_group_member_with_transaction(
		&self,
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		group: &tg::group::Selector,
		member: &tg::group::Member,
		batch: &mut tangram_index::write::Arg,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let id = match group {
			tg::Selector::Id(id) => Some(id.clone()),
			tg::Selector::Specifier(specifier) => {
				let id =
					match tangram_server_node_common::specifier::try_get_id_for_specifier_with_transaction(
						transaction,
						specifier,
					)
					.await?
					{
						ControlFlow::Break(id) => id,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
				id.and_then(|id| id.try_into().ok())
			},
		}
		.ok_or_else(|| tg::error!(missing, "failed to find the group"))?;
		let group = match Self::try_get_group_with_transaction(transaction, &id).await? {
			ControlFlow::Break(group) => group,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		if group.is_none() {
			return Err(tg::error!(missing, "failed to find the group"));
		}
		let group_id: tg::Id = id.into();
		let member_id: tg::Id = member.clone().into();
		let specifier =
			match tangram_server_node_common::specifier::try_get_specifier_for_id_with_transaction(
				transaction,
				&member_id,
			)
			.await?
			{
				ControlFlow::Break(specifier) => specifier,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
		if specifier.is_none() {
			return Err(tg::error!("failed to find the member"));
		}
		if matches!(member, tg::group::Member::Group(_)) {
			let contains = match Self::group_contains_group_with_transaction(
				transaction,
				&member_id,
				&group_id,
			)
			.await?
			{
				ControlFlow::Break(contains) => contains,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			if contains {
				return Err(tg::error!("membership cycle"));
			}
		}
		let p = transaction.p();
		let statement = formatdoc!(
			r#"
				insert into group_members ("group", member)
				values ({p}1, {p}2)
				on conflict ("group", member) do nothing;
			"#
		);
		let result = transaction
			.execute(
				statement.into(),
				db::params![group_id.to_string(), member_id.to_string()],
			)
			.await;
		let inserted =
			tangram_server_core::database::retry!(result, "failed to execute the statement");
		if inserted == 0 {
			return Err(tg::error!("the member is already in the group"));
		}
		batch
			.writes
			.push(tangram_index::Write::PutGroupMember(Box::new(
				tangram_index::group::member::put::Arg {
					group: group_id.clone().try_into()?,
					member: member.clone(),
				},
			)));
		let subject = match member {
			tg::group::Member::Group(id) => tg::authorization::Subject::Group(id.clone()),
			tg::group::Member::User(id) => tg::authorization::Subject::User(id.clone()),
		};
		let arg = tg::grant::grant::Arg {
			create: false,
			permissions: tg::Either::Left(
				tg::authorization::Permission::Group(
					tg::authorization::permission::group::Permission::Write,
				)
				.into(),
			),
			resource: tg::node::Arg::with_node(tg::Selector::Id(group_id)),
			subject: subject.into(),
		};
		match session
			.server
			.components
			.grant
			.grant_with_transaction(session, transaction, arg, batch)
			.await?
		{
			ControlFlow::Break(_) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn add_group_member_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		group: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let arg: tg::group::members::add::Arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;
		let group = group
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the group"))?;
		self.add_group_member(session, &group, arg).await?;
		let response = http::Response::builder().empty().unwrap().boxed_body();
		Ok(response)
	}
}
