use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, response::Ext as _, response::builder::Ext as _},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_disable_checkpoint(
		&self,
		session: &Session,
		checkpoint: &str,
		watch: u64,
	) -> tg::Result<Option<()>> {
		let Some(checkpoints) = Self::checkpoint_state(session)? else {
			return Ok(None);
		};
		if !checkpoints.disable(checkpoint, watch) {
			return Ok(None);
		}
		Ok(Some(()))
	}

	pub(crate) async fn disable_checkpoint_request(
		&self,
		session: &Session,
		_request: http::Request<BoxBody>,
		checkpoint: &str,
		watch: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let watch = watch
			.parse()
			.map_err(|error| tg::error!(argument, !error, "invalid checkpoint watch"))?;
		let Some(()) = self
			.try_disable_checkpoint(session, checkpoint, watch)
			.await
			.map_err(|error| tg::error!(!error, "failed to disable the checkpoint watch"))?
		else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};
		let response = http::Response::builder().empty().unwrap().boxed_body();
		Ok(response)
	}
}
