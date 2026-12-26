use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {
	/// The number of matching hits that the watch has seen.
	pub count: u64,
}

impl tg::Session {
	pub async fn try_count_checkpoint_hits(
		&self,
		checkpoint: &str,
		watch: u64,
	) -> tg::Result<Option<tg::checkpoint::count::Output>> {
		super::validate(checkpoint)?;
		let method = http::Method::GET;
		let uri = format!("/checkpoints/{checkpoint}/watches/{watch}/count");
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
