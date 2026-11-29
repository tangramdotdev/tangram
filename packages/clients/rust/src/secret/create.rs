use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_util::serde::is_default,
};

#[derive(Clone, serde::Deserialize, serde::Serialize, derive_more::Debug)]
pub struct Arg {
	#[serde(default, skip_serializing_if = "is_default")]
	pub ancestors: tg::node::Ancestors,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	pub specifier: tg::Specifier,

	#[debug(skip)]
	pub value: String,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct Output {
	pub checksum: tg::Checksum,

	pub data: tg::secret::Data,
}

impl tg::Session {
	pub async fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> tg::Result<tg::secret::create::Output> {
		let request = http::request::Builder::default()
			.method(http::Method::POST)
			.uri("/secrets")
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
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
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;
		Ok(output)
	}
}
