use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

#[serde_with::serde_as]
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Arg {
	#[serde_as(deserialize_as = "tg::Either<crate::authorization::permission::SetArg, _>")]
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
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			return Err(tg::error!(!error, status = %status, "the request failed"));
		}

		Ok(())
	}
}
