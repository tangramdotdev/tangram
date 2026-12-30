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
	tangram_index::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_get_organization(
		&self,
		session: &Session,
		organization: &tg::organization::Selector,
		arg: tg::organization::get::Arg,
	) -> tg::Result<Option<tg::organization::get::Output>> {
		let selector = match organization {
			tg::Selector::Id(id) => tg::Selector::Id(id.clone().into()),
			tg::Selector::Specifier(specifier) => tg::Selector::Specifier(specifier.clone()),
		};
		let Some(output) = session
			.server
			.components
			.get
			.try_resolve_with_selector(
				session,
				&selector,
				arg.location.as_ref(),
				arg.cached,
				arg.time_to_live,
			)
			.await?
		else {
			return Ok(None);
		};
		let Some(location) = output.referent.options.location.clone() else {
			return Err(tg::error!("expected a location"));
		};
		let tg::referent::Node::Id(id) = output.referent.node else {
			unreachable!();
		};
		let Ok(id) = tg::organization::Id::try_from(id) else {
			return Ok(None);
		};

		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(ref region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				let client = session.get_region_session(region).await.map_err(
					|error| tg::error!(!error, %region, "failed to get the region client"),
				)?;
				let selector = tg::organization::Selector::Id(id);
				let arg = tg::organization::get::Arg {
					location: Some(location.clone().into()),
					..arg
				};
				let mut output = client.try_get_organization(&selector, arg).await.map_err(
					|error| tg::error!(!error, %region, "failed to get the organization"),
				)?;
				if let Some(output) = &mut output {
					output.location = Some(location);
				}
				Ok(output)
			},
			tg::Location::Local(_) => self.try_get_organization_local(session, &id).await,
			tg::Location::Remote(remote) => {
				self.try_get_organization_remote(session, &id, arg, remote)
					.await
			},
		}
	}

	pub(crate) async fn try_get_organization_local(
		&self,
		session: &Session,
		id: &tg::organization::Id,
	) -> tg::Result<Option<tg::organization::get::Output>> {
		let permission = tg::authorization::Permission::Organization(
			tg::authorization::permission::organization::Permission::Read,
		);
		let authorized = session
			.verify(
				tangram_server_core::verify::Arg::new(tg::organization::Selector::Id(id.clone()))
					.required(permission),
			)
			.await?;

		// Get the organization if the principal may read it or it is visible to the principal, because its data is only its ID, name, and specifier, which a list of its visible children already reveals.
		let visible = authorized.permissions.contains(permission)
			|| session
				.server
				.index
				.visible(
					std::slice::from_ref(&id.clone().into()),
					&session.context.principal,
				)
				.await?
				.pop()
				.unwrap();
		if !visible {
			return Ok(None);
		}
		let id = id.clone();
		let organization = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let id = id.clone();
				async move { Self::try_get_organization_with_transaction(transaction, &id).await }
					.boxed()
			})
			.await?;
		let Some(data) = organization else {
			return Ok(None);
		};
		let output = tg::organization::get::Output {
			data,
			location: Some(tg::Location::Local(tg::location::Local {
				region: session.server.config.region.clone(),
			})),
		};

		Ok(Some(output))
	}

	async fn try_get_organization_remote(
		&self,
		session: &Session,
		id: &tg::organization::Id,
		mut arg: tg::organization::get::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<Option<tg::organization::get::Output>> {
		let cached = arg.cached;

		let time_to_live = arg.time_to_live;
		let location = tg::Location::Remote(remote.clone());
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		arg.cached = false;
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: remote.region.clone(),
			})
			.into(),
		);
		arg.time_to_live = tg::response::TimeToLive::default();
		let cache_arg = arg.clone();

		let request = tangram_server_response_core::Request::OrganizationGet(
			tangram_server_response_core::OrganizationGetRequest {
				arg: cache_arg,
				id: id.clone(),
			},
		);
		if let Some(tangram_server_response_core::Response::OrganizationGet(response)) = session
			.server
			.components
			.response
			.try_get_response(session, location.clone(), &request, time_to_live)
			.await?
		{
			let mut output = response.output;

			if let Some(output) = &mut output {
				output.location = Some(location);
			}

			return Ok(output);
		}
		if cached {
			return Ok(None);
		}
		let organization = tg::organization::Selector::Id(id.clone());
		let mut output = client
			.try_get_organization(&organization, arg)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the organization"),
			)?;
		let response = tangram_server_response_core::Response::OrganizationGet(
			tangram_server_response_core::OrganizationGetResponse {
				output: output.clone(),
			},
		);
		session
			.server
			.components
			.response
			.put_response(session, location.clone(), &request, &response)
			.await?;
		if let Some(output) = &mut output {
			output.location = Some(location);
		}

		Ok(output)
	}

	pub(crate) async fn try_get_organization_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		organization: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let organization = organization
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the organization"))?;
		let Some(output) = self
			.try_get_organization(session, &organization, arg)
			.await?
		else {
			let response = http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body();
			return Ok(response);
		};
		let (content_type, body) = match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::JSON)) => {
				let content_type = mime::APPLICATION_JSON;
				let body = BoxBody::with_json(&output).unwrap();
				(Some(content_type), body)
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

	pub(crate) async fn try_get_organization_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::organization::Id,
	) -> tg::Result<ControlFlow<Option<tg::organization::Data>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			name: String,
		}

		let specifier =
			match tangram_server_node_common::specifier::try_get_specifier_for_id_with_transaction(
				transaction,
				&id.clone().into(),
			)
			.await?
			{
				ControlFlow::Break(specifier) => specifier,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
		let Some(specifier) = specifier else {
			return Ok(ControlFlow::Break(None));
		};
		let p = transaction.p();
		let statement = formatdoc!(
			"
				select name
				from organizations
				where id = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![id.to_string()])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let organization = row.map(|row| tg::organization::Data {
			id: id.clone(),
			name: row.name,
			specifier,
		});

		Ok(ControlFlow::Break(organization))
	}
}
