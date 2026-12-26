use {crate::prelude::*, tangram_http::request::builder::Ext as _};

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	pub permissions: tg::Either<tg::authorization::permission::Set, String>,
	pub resource: tg::node::Arg<tg::Selector<tg::Id>>,
	pub subject: tg::authorization::subject::Selector,
}

impl tg::Session {
	pub async fn revoke(&self, arg: tg::grant::revoke::Arg) -> tg::Result<()> {
		let request = http::request::Builder::default()
			.method(http::Method::POST)
			.uri("/revoke")
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}

		Ok(())
	}
}
