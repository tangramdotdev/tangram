use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_server_core::{Session, ancestors::Paths},
};

impl Component {
	pub(crate) async fn ancestors(
		&self,
		session: &Session,
		id: &tg::Id,
		arg: tg::ancestors::Arg,
	) -> tg::Result<tg::ancestors::Output> {
		let location = session.local_location(arg.location.as_ref())?;
		let output = match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.ancestors_region(session, id, arg, region).await?
			},
			tg::Location::Local(_) => self.ancestors_local(session, id, arg).await?,
			tg::Location::Remote(tg::location::Remote {
				name: remote,
				region,
			}) => {
				self.ancestors_remote(session, id, arg, remote, region)
					.await?
			},
		};

		Ok(output)
	}

	async fn ancestors_local(
		&self,
		session: &Session,
		id: &tg::Id,
		arg: tg::ancestors::Arg,
	) -> tg::Result<tg::ancestors::Output> {
		let limit = session.parse_page_limit(arg.limit)?;
		let limit =
			usize::try_from(limit).map_err(|error| tg::error!(!error, "invalid page limit"))?;

		let mut iter = Paths::new(
			session,
			id,
			&arg.after,
			arg.depth,
			arg.until,
			arg.until_remote,
		)
		.await?;

		// Look ahead one visible path to determine whether another page exists.
		let mut output = tg::ancestors::Output::default();
		while let Some(path) = iter.try_next().await? {
			if output.paths.len() == limit {
				output.next = output.paths.last().cloned();
				return Ok(output);
			}
			output.paths.push(path);
		}

		output.next = iter
			.into_cursor(output.paths.last().map(Vec::as_slice))
			.await?;

		Ok(output)
	}

	async fn ancestors_region(
		&self,
		session: &Session,
		id: &tg::Id,
		arg: tg::ancestors::Arg,
		region: String,
	) -> tg::Result<tg::ancestors::Output> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.clone()),
		});
		let arg = tg::ancestors::Arg {
			location: Some(location.into()),
			..arg
		};
		let output = client.ancestors(id, arg).await.map_err(
			|error| tg::error!(!error, %id, region = %region, "failed to list the ancestors"),
		)?;
		Ok(output)
	}

	async fn ancestors_remote(
		&self,
		session: &Session,
		id: &tg::Id,
		arg: tg::ancestors::Arg,
		remote: String,
		region: Option<String>,
	) -> tg::Result<tg::ancestors::Output> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, "failed to get the remote client"),
			)?;
		let location = tg::Location::Local(tg::location::Local { region });
		let arg = tg::ancestors::Arg {
			location: Some(location.into()),
			..arg
		};
		let output = client.ancestors(id, arg).await.map_err(
			|error| tg::error!(!error, %id, remote = %remote, "failed to list the ancestors"),
		)?;
		Ok(output)
	}

	pub(crate) async fn ancestors_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		id: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let id = id
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the ID"))?;
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(argument, !error, "failed to deserialize the arg"))?;
		let output = self
			.ancestors(session, &id, arg.unwrap_or_default())
			.await?;
		let body = BoxBody::with_json(&output)
			.map_err(|error| tg::error!(!error, "failed to serialize the output"))?;
		let response = http::Response::builder()
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.body(body)
			.unwrap();
		Ok(response)
	}
}
