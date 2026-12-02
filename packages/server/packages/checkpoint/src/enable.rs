use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_enable_checkpoint(
		&self,
		session: &Session,
		checkpoint: &str,
		arg: tg::checkpoint::enable::Arg,
	) -> tg::Result<Option<tg::checkpoint::enable::Output>> {
		let Some(checkpoints) = Self::checkpoint_state(session)? else {
			return Ok(None);
		};
		let watch = checkpoints.enable(checkpoint, arg);
		let output = tg::checkpoint::enable::Output { watch };
		Ok(Some(output))
	}

	pub(crate) async fn enable_checkpoint_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		checkpoint: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg: tg::checkpoint::enable::Arg = arg;
		let Some(output) = self
			.try_enable_checkpoint(session, checkpoint, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to enable the checkpoint"))?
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
