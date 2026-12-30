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
	pub(crate) async fn try_get_user(
		&self,
		session: &Session,
		user: &tg::user::Selector,
		arg: tg::user::get::Arg,
	) -> tg::Result<Option<tg::user::get::Output>> {
		let selector = match user {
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
		let Ok(id) = tg::user::Id::try_from(id) else {
			return Ok(None);
		};

		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(ref region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				let client = session.get_region_session(region).await.map_err(
					|error| tg::error!(!error, %region, "failed to get the region client"),
				)?;
				let selector = tg::user::Selector::Id(id);
				let arg = tg::user::get::Arg {
					location: Some(location.clone().into()),
					..arg
				};
				let mut output = client
					.try_get_user(&selector, arg)
					.await
					.map_err(|error| tg::error!(!error, %region, "failed to get the user"))?;
				if let Some(output) = &mut output {
					output.location = Some(location);
				}
				Ok(output)
			},
			tg::Location::Local(_) => self.try_get_user_local(session, &id).await,
			tg::Location::Remote(remote) => {
				self.try_get_user_remote(session, &id, arg, remote).await
			},
		}
	}

	pub(crate) async fn try_get_user_local(
		&self,
		session: &Session,
		id: &tg::user::Id,
	) -> tg::Result<Option<tg::user::get::Output>> {
		let permission = tg::authorization::Permission::User(
			tg::authorization::permission::user::Permission::Read,
		);
		let authorized = session
			.verify(
				tangram_server_core::verify::Arg::new(tg::user::Selector::Id(id.clone()))
					.required(permission),
			)
			.await?;
		if !authorized.permissions.contains(permission) {
			return Ok(None);
		}
		let id = id.clone();
		let user = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let id = id.clone();
				async move { Self::try_get_user_with_transaction(transaction, &id).await }.boxed()
			})
			.await?;
		let Some(data) = user else {
			return Ok(None);
		};
		let output = tg::user::get::Output {
			data,
			location: Some(tg::Location::Local(tg::location::Local {
				region: session.server.config.region.clone(),
			})),
		};

		Ok(Some(output))
	}

	async fn try_get_user_remote(
		&self,
		session: &Session,
		id: &tg::user::Id,
		mut arg: tg::user::get::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<Option<tg::user::get::Output>> {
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

		let request = tangram_server_response_core::Request::UserGet(
			tangram_server_response_core::UserGetRequest {
				arg: cache_arg,
				id: id.clone(),
			},
		);
		if let Some(tangram_server_response_core::Response::UserGet(response)) = session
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
		let user = tg::user::Selector::Id(id.clone());
		let mut output = client
			.try_get_user(&user, arg)
			.await
			.map_err(|error| tg::error!(!error, remote = %remote.name, "failed to get the user"))?;
		let response = tangram_server_response_core::Response::UserGet(
			tangram_server_response_core::UserGetResponse {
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

	pub(crate) async fn try_get_user_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		user: &str,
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
		let user = user
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the user"))?;
		let Some(output) = self.try_get_user(session, &user, arg).await? else {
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

	pub(crate) async fn try_get_user_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::user::Id,
	) -> tg::Result<ControlFlow<Option<tg::user::Data>, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct EmailRow {
			email: String,
		}

		#[derive(db::row::Deserialize)]
		struct UserRow {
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
				from users
				where id = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<UserRow>(statement.into(), db::params![id.to_string()])
			.await;
		let user = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let Some(user) = user else {
			return Ok(ControlFlow::Break(None));
		};
		let statement = formatdoc!(
			r#"
				select email
				from user_emails
				where "user" = {p}1
				order by email;
			"#
		);
		let result = transaction
			.query_all_into::<EmailRow>(statement.into(), db::params![id.to_string()])
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let user = tg::user::Data {
			emails: rows.into_iter().map(|row| row.email).collect(),
			id: id.clone(),
			name: user.name,
			specifier,
		};

		Ok(ControlFlow::Break(Some(user)))
	}
}
