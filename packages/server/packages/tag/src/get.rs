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
	pub(crate) async fn try_get_tag(
		&self,
		session: &Session,
		tag: &tg::tag::Selector,
		arg: tg::tag::get::Arg,
	) -> tg::Result<Option<tg::tag::get::Output>> {
		session.verify_request_with_network_access()?;

		let selector = match tag {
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
		let Ok(id) = tg::tag::Id::try_from(id) else {
			return Ok(None);
		};

		self.try_get_tag_at_location(session, &id, arg, location)
			.await
	}

	pub(crate) async fn try_get_tag_at_location(
		&self,
		session: &Session,
		id: &tg::tag::Id,
		arg: tg::tag::get::Arg,
		location: tg::Location,
	) -> tg::Result<Option<tg::tag::get::Output>> {
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(ref region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				let client = session.get_region_session(region).await.map_err(
					|error| tg::error!(!error, %region, "failed to get the region client"),
				)?;
				let selector = tg::tag::Selector::Id(id.clone());
				let arg = tg::tag::get::Arg {
					location: Some(location.clone().into()),
					..arg
				};
				let mut output = client
					.try_get_tag(&selector, arg)
					.await
					.map_err(|error| tg::error!(!error, %region, "failed to get the tag"))?;
				if let Some(output) = &mut output {
					output.location = Some(location);
				}
				Ok(output)
			},
			tg::Location::Local(_) => self.try_get_tag_local(session, id).await,
			tg::Location::Remote(remote) => self.try_get_tag_remote(session, id, arg, remote).await,
		}
	}

	pub async fn try_get_tag_local(
		&self,
		session: &Session,
		id: &tg::tag::Id,
	) -> tg::Result<Option<tg::tag::get::Output>> {
		// Get the tag.
		let id = id.clone();
		let data = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let id = id.clone();
				async move { Self::try_get_tag_snapshot_with_transaction(transaction, &id).await }
					.boxed()
			})
			.await?;
		let Some((mut data, version)) = data else {
			return Ok(None);
		};
		tangram_server_core::checkpoint!(session.server, "tag.get.read", id = %id).await;

		// Authorize the tag.
		let id = id.clone().into();
		let visible = session
			.server
			.index
			.visible(std::slice::from_ref(&id), &session.context.principal)
			.await?
			.pop()
			.unwrap()
			|| session
				.verify(
					tangram_server_core::verify::Arg::new(tg::Selector::Id(id.clone())).required(
						tg::authorization::Permission::Tag(
							tg::authorization::permission::tag::Permission::Read,
						),
					),
				)
				.await?
				.permissions
				.contains(tg::authorization::Permission::Tag(
					tg::authorization::permission::tag::Permission::Read,
				));
		if !visible {
			return Ok(None);
		}

		// Cache the permissions that the tag grants on its target.
		let value = match data.target {
			tg::tag::data::Target::Object(id) => tg::Either::Left(id),
			tg::tag::data::Target::Process(id) => tg::Either::Right(id),
		};
		let mut target = tangram_server_core::tag::Target {
			id: data.id.clone(),
			value,
			version,
		};
		self.read_tag_targets(
			session,
			std::slice::from_mut(&mut target),
			crate::permissions::SnapshotSource::Database,
		)
		.await?;
		data.target = target.value.into();

		Ok(Some(tg::tag::get::Output {
			data,
			location: Some(tg::Location::Local(tg::location::Local {
				region: session.server.config.region.clone(),
			})),
		}))
	}

	pub(crate) async fn try_get_tag_remote(
		&self,
		session: &Session,
		id: &tg::tag::Id,
		mut arg: tg::tag::get::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<Option<tg::tag::get::Output>> {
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

		let request = tangram_server_response_core::Request::TagGet(
			tangram_server_response_core::TagGetRequest {
				arg: cache_arg,
				id: id.clone(),
			},
		);
		if let Some(tangram_server_response_core::Response::TagGet(response)) = session
			.server
			.components
			.response
			.try_get_response(session, location.clone(), &request, time_to_live)
			.await?
		{
			let mut output = response.output;

			if let Some(tag) = &mut output {
				tag.location = Some(location);
			}

			return Ok(output);
		}
		if cached {
			return Ok(None);
		}
		let tag = tg::tag::Selector::Id(id.clone());
		let mut output = client
			.try_get_tag(&tag, arg)
			.await
			.map_err(|error| tg::error!(!error, remote = %remote.name, "failed to get the tag"))?;
		let response = tangram_server_response_core::Response::TagGet(
			tangram_server_response_core::TagGetResponse {
				output: output.clone(),
			},
		);
		session
			.server
			.components
			.response
			.put_response(session, location.clone(), &request, &response)
			.await?;
		if let Some(tag) = &mut output {
			tag.location = Some(location);
		}

		Ok(output)
	}

	pub(crate) async fn try_get_tag_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		path: &[&str],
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
		let tag = path
			.join("/")
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the tag"))?;
		let Some(output) = self.try_get_tag(session, &tag, arg).await? else {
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
				let body = BoxBody::with_json(&output).unwrap();
				(Some(mime::APPLICATION_JSON), body)
			},
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		};
		let mut response = http::Response::builder();
		if let Some(content_type) = content_type {
			response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		}
		let response = response.body(body).unwrap();
		Ok(response)
	}

	pub(crate) async fn try_get_tag_data_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::tag::Id,
	) -> tg::Result<ControlFlow<Option<tg::tag::Data>, tangram_server_core::database::Error>> {
		let snapshot = match Self::try_get_tag_snapshot_with_transaction(transaction, id).await? {
			ControlFlow::Break(snapshot) => snapshot,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		Ok(ControlFlow::Break(snapshot.map(|(data, _)| data)))
	}

	async fn try_get_tag_snapshot_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::tag::Id,
	) -> tg::Result<
		ControlFlow<Option<(tg::tag::Data, String)>, tangram_server_core::database::Error>,
	> {
		#[derive(db::row::Deserialize)]
		struct Row {
			name: String,

			#[tangram_database(as = "Option<db::value::FromStr>")]
			parent: Option<tg::Id>,

			target: String,

			version: String,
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
				select target, name, parent, version
				from tags
				where id = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![id.to_string()])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let Some(row) = row else {
			return Ok(ControlFlow::Break(None));
		};
		let target = tangram_server_tag_common::parse_tag_target(&row.target)?;
		let data = tg::tag::Data {
			id: id.clone(),
			name: row.name,
			parent: row.parent,
			specifier,
			target,
		};

		Ok(ControlFlow::Break(Some((data, row.version))))
	}

	pub(crate) async fn get_tag_data_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::tag::Id,
	) -> tg::Result<ControlFlow<tg::tag::Data, tangram_server_core::database::Error>> {
		let data = match Self::try_get_tag_data_with_transaction(transaction, id).await? {
			ControlFlow::Break(data) => data,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
		.ok_or_else(|| tg::error!("failed to find the tag"))?;

		Ok(ControlFlow::Break(data))
	}
}
