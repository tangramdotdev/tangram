use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_delete_watch(
		&self,
		session: &Session,
		watch: &tg::watch::Selector,
	) -> tg::Result<Option<()>> {
		session.verify_request_from_host()?;

		match watch {
			tg::watch::Selector::Id(id) => {
				let Some(watch) = self.watches.get(id) else {
					return Ok(None);
				};
				if watch.principal() != &session.context.principal {
					return Ok(None);
				}
				drop(watch);
				if self.watches.remove(id).is_none() {
					return Ok(None);
				}
			},
			tg::watch::Selector::Path(path) => {
				let path = Self::canonicalize_watch_path(session, path).await?;
				let removed = self
					.watches
					.remove_by_path(&session.context.principal, &path);
				if removed.is_empty() {
					return Ok(None);
				}
			},
		}

		Ok(Some(()))
	}

	pub(crate) async fn try_delete_watch_request(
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

		// Delete the watch.
		let Some(()) = self
			.try_delete_watch(session, &watch)
			.await
			.map_err(|error| tg::error!(!error, "failed to delete the watch"))?
		else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};

		// Create the response.
		match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR)) => (),
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		}

		let response = http::Response::builder().empty().unwrap().boxed_body();
		Ok(response)
	}
}
