use {
	super::Client,
	tangram_client::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Arg {
	pub signal: tg::process::Signal,
}

impl Client {
	pub async fn kill(&self, index: u64, arg: Arg) -> tg::Result<()> {
		let method = http::Method::POST;
		let uri = format!("/processes/{index}/kill");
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
		Ok(())
	}
}
