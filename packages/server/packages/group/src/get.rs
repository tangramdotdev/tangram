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
	pub(crate) async fn try_get_group(
		&self,
		session: &Session,
		group: &tg::group::Selector,
		arg: tg::group::get::Arg,
	) -> tg::Result<Option<tg::group::get::Output>> {
		let selector = match group {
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
		let Ok(id) = tg::group::Id::try_from(id) else {
			return Ok(None);
		};

		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(ref region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				let client = session.get_region_session(region).await.map_err(
					|error| tg::error!(!error, %region, "failed to get the region client"),
				)?;
				let selector = tg::group::Selector::Id(id);
				let arg = tg::group::get::Arg {
					location: Some(location.clone().into()),
					..arg
				};
				let mut output = client
					.try_get_group(&selector, arg)
					.await
					.map_err(|error| tg::error!(!error, %region, "failed to get the group"))?;
				if let Some(output) = &mut output {
					output.location = Some(location);
				}
				Ok(output)
			},
			tg::Location::Local(_) => self.try_get_group_local(session, &id).await,
			tg::Location::Remote(remote) => {
				self.try_get_group_remote(session, &id, arg, remote).await
			},
		}
	}

	pub(crate) async fn try_get_group_local(
		&self,
		session: &Session,
		id: &tg::group::Id,
	) -> tg::Result<Option<tg::group::get::Output>> {
		let permission = tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Read,
		);
		let authorized = session
			.verify(
				tangram_server_core::verify::Arg::new(tg::group::Selector::Id(id.clone()))
					.required(permission),
			)
			.await?;

		// Get the group if the principal may read it or it is visible to the principal, because its data is only its ID, name, parent, and specifier, which a list of its visible children already reveals.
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
		let group = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let id = id.clone();
				async move { Self::try_get_group_with_transaction(transaction, &id).await }.boxed()
			})
			.await?;
		let Some(data) = group else {
			return Ok(None);
		};
		let output = tg::group::get::Output {
			data,
			location: Some(tg::Location::Local(tg::location::Local {
				region: session.server.config.region.clone(),
			})),
		};

		Ok(Some(output))
	}

	async fn try_get_group_remote(
		&self,
		session: &Session,
		id: &tg::group::Id,
		mut arg: tg::group::get::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<Option<tg::group::get::Output>> {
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

		let request = tangram_server_response_core::Request::GroupGet(
			tangram_server_response_core::GroupGetRequest {
				arg: cache_arg,
				id: id.clone(),
			},
		);
		if let Some(tangram_server_response_core::Response::GroupGet(response)) = session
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
		let group = tg::group::Selector::Id(id.clone());
		let mut output = client.try_get_group(&group, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to get the group"),
		)?;
		let response = tangram_server_response_core::Response::GroupGet(
			tangram_server_response_core::GroupGetResponse {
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

	pub(crate) async fn try_get_group_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		group: &str,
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
		let group = group
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the group"))?;
		let Some(output) = self.try_get_group(session, &group, arg).await? else {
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

	pub(crate) async fn try_get_group_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::group::Id,
	) -> tg::Result<ControlFlow<Option<tg::group::Data>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			name: String,
			#[tangram_database(as = "Option<db::value::FromStr>")]
			parent: Option<tg::Id>,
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
				select name, parent
				from groups
				where id = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![id.to_string()])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let group = row.map(|row| tg::group::Data {
			id: id.clone(),
			name: row.name,
			parent: row.parent,
			specifier,
		});

		Ok(ControlFlow::Break(group))
	}

	pub(crate) async fn resolve_parent_for_specifier_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		specifier: &tg::Specifier,
	) -> tg::Result<ControlFlow<Option<tg::Id>, tangram_server_core::database::Error>> {
		if specifier.components().next().is_none() {
			return Err(tg::error!("invalid specifier"));
		}
		let Some(parent) = specifier.parent() else {
			return Ok(ControlFlow::Break(None));
		};
		let parent =
			match tangram_server_node_common::specifier::try_get_id_for_specifier_with_transaction(
				transaction,
				&parent,
			)
			.await?
			{
				ControlFlow::Break(parent) => parent,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
			.ok_or_else(|| tg::error!("the parent does not exist"))?;
		if parent.kind() == tg::id::Kind::Tag {
			return Err(tg::error!("a tag cannot be a parent"));
		}
		if parent.kind() == tg::id::Kind::Secret {
			return Err(tg::error!("a secret cannot be a parent"));
		}

		Ok(ControlFlow::Break(Some(parent)))
	}
}
