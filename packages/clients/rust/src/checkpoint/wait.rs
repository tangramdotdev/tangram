use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct Output {
	pub hit: u64,
	pub params: tg::checkpoint::Params,
}

impl tg::Session {
	pub async fn try_wait_checkpoint_hit(
		&self,
		checkpoint: &str,
		watch: u64,
		after: Option<u64>,
	) -> tg::Result<Option<tg::checkpoint::wait::Output>> {
		super::validate(checkpoint)?;
		let method = http::Method::POST;
		let uri = match after {
			Some(after) => format!("/checkpoints/{checkpoint}/watches/{watch}/wait/{after}"),
			None => format!("/checkpoints/{checkpoint}/watches/{watch}/wait"),
		};
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.empty()
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if response.status() == http::StatusCode::NOT_FOUND {
			return Ok(None);
		}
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
		Ok(Some(output))
	}
}
