use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_server_core::{Session, verify},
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

		// Resume only from a path that the caller can read.
		let max_visits = session
			.server
			.config
			.verification
			.permissions
			.max_ancestor_visits;
		let mut iter = tangram_index::ancestors::Paths::new(id, &arg.after, arg.until, max_visits)?;
		if !arg.after.is_empty()
			&& (!tangram_index::ancestors::contains_path(&session.server.index, id, &arg.after)
				.await?
				|| !Self::can_read_path(session, id, &arg.after).await?)
		{
			return Err(tg::error!(argument, "invalid ancestor path"));
		}

		// Look ahead one visible path to determine whether another page exists.
		let mut output = tg::ancestors::Output::default();
		while let Some(path) = iter.try_next(&session.server.index).await? {
			if !Self::can_read_path(session, id, &path).await? {
				continue;
			}
			if output.paths.len() == limit {
				output.next = output.paths.last().cloned();
				return Ok(output);
			}
			output.paths.push(path);
		}

		// A filtered walk can fill its visit budget before finding a match. Never expose a private path as a cursor.
		if let Some(cursor) = iter.into_cursor() {
			if output.paths.last() == Some(&cursor)
				|| Self::can_read_path(session, id, &cursor).await?
			{
				output.next = Some(cursor);
			} else if let Some(path) = output.paths.last() {
				output.next = Some(path.clone());
			} else {
				return Err(tg::error!(
					"reached the ancestor search limit without a readable cursor"
				));
			}
		}

		Ok(output)
	}

	/// A shared object does not make its other parents visible to the caller.
	async fn can_read_path(session: &Session, id: &tg::Id, path: &[tg::Id]) -> tg::Result<bool> {
		if session.context.principal.is_root() {
			return Ok(true);
		}
		let limit = session
			.server
			.config
			.verification
			.permissions
			.max_ancestor_hints;
		let mut args = Vec::new();
		for (i, node) in path.iter().chain([id]).enumerate() {
			let arg = if node.kind().is_object() {
				verify::Arg::object_read(node.clone())
			} else if node.kind() == tg::id::Kind::Runner {
				return Ok(false);
			} else {
				let permission = tangram_server_grant_common::read_permission_for_resource(node)?;
				verify::Arg::new(node.clone()).required(permission)
			};
			let arg = if i <= limit {
				arg.ancestors(path[..i].to_vec())
			} else {
				arg
			};
			args.push(arg);
		}
		let results = session.verify_batch(args).await?;
		Ok(results
			.iter()
			.all(|result| result.outcome == tangram_index::verify::Outcome::Satisfied))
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
