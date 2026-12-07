use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_get_watch(
		&self,
		session: &Session,
		watch: &tg::watch::Selector,
	) -> tg::Result<Option<tg::watch::get::Output>> {
		session.verify_request_from_host()?;

		let data = match watch {
			tg::watch::Selector::Id(id) => {
				let Some(watch) = self.watches.get(id) else {
					return Ok(None);
				};
				if watch.principal() != &session.context.principal {
					return Ok(None);
				}
				watch.data()
			},
			tg::watch::Selector::Path(path) => {
				let path = Self::canonicalize_watch_path(session, path).await?;
				let mut watches = self.watches.get_by_path(&session.context.principal, &path);
				match watches.len() {
					0 => return Ok(None),
					1 => watches.pop().unwrap().data(),
					_ => {
						let mut ids = watches
							.iter()
							.map(|watch| watch.id().to_string())
							.collect::<Vec<_>>();
						ids.sort();
						let ids = ids.join(", ");
						return Err(tg::error!(
							argument,
							%ids,
							path = %path.display(),
							"multiple watches matched the path",
						));
					},
				}
			},
		};
		let output = tg::watch::get::Output { data };

		Ok(Some(output))
	}

	pub(crate) async fn try_get_watch_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		watch: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Parse the selector.
		let watch = Self::parse_selector(watch)?;

		// Get the watch.
		let Some(output) = self
			.try_get_watch(session, &watch)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the watch"))?
		else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};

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
