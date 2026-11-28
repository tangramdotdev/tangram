use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_get_secret(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		_arg: tg::secret::get::Arg,
	) -> tg::Result<Option<tg::secret::get::Output>> {
		// Resolve the secret.
		let Some((id, _)) = Self::try_resolve_secret(session, secret).await? else {
			return Ok(None);
		};

		// Authorize the read.
		let permission = tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Read,
		);
		session
			.authorize(tg::Selector::<tg::Id>::Id(id.clone().into()), permission)
			.await?
			.into_result()
			.map_err(|error| tg::error!(!error, secret = %id, "failed to authorize the secret"))?;

		// Get the secret's data, without its value.
		let Some(row) = Self::try_get_secret_row(session, &id).await? else {
			return Ok(None);
		};
		let output = tg::secret::get::Output { data: row.data };

		Ok(Some(output))
	}

	pub(crate) async fn try_get_secret_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		secret: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let secret = secret
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the secret"))?;
		let Some(output) = self.try_get_secret(session, &secret, arg).await? else {
			let response = http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body();
			return Ok(response);
		};
		let body = serde_json::to_vec(&output).unwrap();
		let response = http::Response::builder()
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.body(BoxBody::with_bytes(body))
			.unwrap()
			.boxed_body();
		Ok(response)
	}
}
