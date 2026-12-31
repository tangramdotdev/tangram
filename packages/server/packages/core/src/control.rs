pub use tangram_server_control::*;
use {crate::Server, tangram_client::prelude::*};

impl Server {
	#[must_use]
	pub fn control_read_deadline(&self) -> tokio::time::Instant {
		tokio::time::Instant::now() + self.config.control.read_timeout
	}

	pub async fn read_control_response_until<T>(
		&self,
		deadline: tokio::time::Instant,
		future: impl Future<Output = tg::Result<T>>,
	) -> tg::Result<T> {
		tokio::time::timeout_at(deadline, future)
			.await
			.map_err(|error| {
				tg::error!(!error, "timed out waiting for the control read response")
			})?
	}
}
