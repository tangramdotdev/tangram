use {
	super::Client,
	crate::Command,
	tangram_client::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
};

#[derive(
	Clone,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Arg {
	pub command: Command,

	pub index: u64,

	#[debug(skip)]
	pub token: String,

	pub tty: Option<tg::process::Tty>,

	pub url: Uri,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {}

impl Client {
	pub async fn spawn(&self, arg: Arg) -> tg::Result<Output> {
		let method = http::Method::POST;
		let uri = "/processes/spawn";
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			let error = response
				.json()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			return Err(error);
		}
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the body"))?;
		Ok(output)
	}
}
