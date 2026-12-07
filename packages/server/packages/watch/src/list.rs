use {
	crate::Component,
	std::path::PathBuf,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_server_core::Session,
};

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(tag = "version")]
enum Cursor {
	V0 { id: tg::watch::Id, path: PathBuf },
}

impl Component {
	pub(crate) async fn list_watches(
		&self,
		session: &Session,
		arg: tg::watch::list::Arg,
	) -> tg::Result<tg::watch::list::Output> {
		session.verify_request_from_host()?;

		// Parse the arg.
		let limit = session.parse_page_limit(arg.limit)?;
		let cursor = arg
			.cursor
			.as_deref()
			.map(tangram_server_core::cursor::deserialize::<Cursor>)
			.transpose()?;
		let after = cursor.map(|cursor| match cursor {
			Cursor::V0 { id, path } => (path, id),
		});
		let path = match &arg.path {
			Some(path) => Some(Self::canonicalize_watch_path(session, path).await?),
			None => None,
		};

		// Collect and sort the watches for the current principal.
		let mut items = self
			.watches
			.list(&session.context.principal, path.as_deref());
		items.sort_by(|left, right| {
			left.path
				.cmp(&right.path)
				.then_with(|| left.id.cmp(&right.id))
		});
		let mut items = items
			.into_iter()
			.filter(|item| {
				after.as_ref().is_none_or(|(after_path, after_id)| {
					(&item.path, &item.id) > (after_path, after_id)
				})
			})
			.take(usize::try_from(limit + 1).unwrap())
			.collect::<Vec<_>>();

		// Create the continuation cursor.
		let cursor = if u64::try_from(items.len()).unwrap() > limit {
			items.pop();
			let last = items.last().unwrap();
			let cursor = Cursor::V0 {
				id: last.id.clone(),
				path: last.path.clone(),
			};
			Some(tangram_server_core::cursor::serialize(&cursor)?)
		} else {
			None
		};

		// Create the output.
		let output = tg::watch::list::Output {
			cursor,
			data: items,
		};

		Ok(output)
	}

	pub(crate) async fn list_watches_request(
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
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// List the watches.
		let output = self
			.list_watches(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to list the watches"))?;

		// Create the response.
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
		let response = response.body(body).unwrap();

		Ok(response)
	}
}
