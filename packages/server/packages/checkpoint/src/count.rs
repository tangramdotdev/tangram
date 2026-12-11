use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, response::Ext as _, response::builder::Ext as _},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_count_checkpoint_hits(
		&self,
		session: &Session,
		checkpoint: &str,
		watch: u64,
	) -> tg::Result<Option<tg::checkpoint::count::Output>> {
		let Some(checkpoints) = Self::checkpoint_state(session)? else {
			return Ok(None);
		};
		let Some(count) = checkpoints.count(checkpoint, watch) else {
			return Ok(None);
		};
		let output = tg::checkpoint::count::Output { count };
		Ok(Some(output))
	}

	pub(crate) async fn count_checkpoint_hits_request(
		&self,
		session: &Session,
		_request: http::Request<BoxBody>,
		checkpoint: &str,
		watch: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let watch = watch
			.parse()
			.map_err(|error| tg::error!(argument, !error, "invalid checkpoint watch"))?;
		let Some(output) = self
			.try_count_checkpoint_hits(session, checkpoint, watch)
			.await
			.map_err(|error| tg::error!(!error, "failed to count the checkpoint hits"))?
		else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};
		let body = serde_json::to_vec(&output).unwrap();
		let response = http::Response::builder()
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.body(BoxBody::with_bytes(body))
			.unwrap();
		Ok(response)
	}
}
