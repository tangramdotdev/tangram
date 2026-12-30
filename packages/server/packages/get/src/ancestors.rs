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
		let limit = session.parse_page_limit(arg.limit)?;
		let limit =
			usize::try_from(limit).map_err(|error| tg::error!(!error, "invalid page limit"))?;

		let mut iter = Paths::new(session, id, &arg.after, arg.until).await?;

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
