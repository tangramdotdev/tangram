use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, response::Ext as _, response::builder::Ext as _},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_unpanic_checkpoint(
		&self,
		session: &Session,
		checkpoint: &str,
	) -> tg::Result<Option<()>> {
		let Some(checkpoints) = Self::checkpoint_state(session)? else {
			return Ok(None);
		};
		checkpoints.unpanic(checkpoint);
		Ok(Some(()))
	}

	pub(crate) async fn unpanic_checkpoint_request(
		&self,
		session: &Session,
		_request: http::Request<BoxBody>,
		checkpoint: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let Some(()) = self
			.try_unpanic_checkpoint(session, checkpoint)
			.await
			.map_err(|error| tg::error!(!error, "failed to remove the checkpoint panics"))?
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
