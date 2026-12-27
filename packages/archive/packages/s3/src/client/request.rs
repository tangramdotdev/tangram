use {
	super::sign::Request,
	super::{Client, Response},
	bytes::Bytes,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_http::body::Ext as _,
};

impl Client {
	pub async fn send(
		&self,
		method: http::Method,
		path: &str,
		headers: http::HeaderMap,
		body: Bytes,
	) -> tg::Result<Response> {
		let (credentials, session_token) = self.signing_credentials().await?;
		let arg = Request {
			body,
			credentials: &credentials,
			headers,
			method,
			path,
			query: None,
			session_token: session_token.as_deref(),
		};
		self.send_request(arg).await
	}

	pub(super) async fn send_request(&self, arg: Request<'_>) -> tg::Result<Response> {
		tangram_futures::retry(&self.request_retry, || self.send_attempt(arg.clone())).await
	}

	async fn send_attempt(&self, arg: Request<'_>) -> tg::Result<ControlFlow<Response, tg::Error>> {
		// Propagate a signing failure or an exhausted connection before retrying the request.
		let request = self.request(arg)?;
		let mut connection = loop {
			let connection = self
				.pool
				.get_exclusive(tangram_pool::Priority::default())
				.await
				.map_err(|error| tg::error!(!error, "failed to get an S3 connection"))?;
			if connection.is_closed() {
				connection.discard();
				continue;
			}
			break connection;
		};
		let response =
			match tokio::time::timeout(self.request_timeout, connection.send(request)).await {
				Ok(Ok(response)) => response,
				Ok(Err(error)) => {
					connection.discard();
					return Ok(ControlFlow::Continue(error));
				},
				Err(_) => {
					connection.discard();
					return Ok(ControlFlow::Continue(tg::error!(
						"the S3 request timed out"
					)));
				},
			};
		let (parts, body) = response.into_parts();
		let bytes = match tokio::time::timeout(self.request_timeout, body.collect()).await {
			Ok(Ok(body)) => body.to_bytes(),
			Ok(Err(error)) => {
				connection.discard();
				return Ok(ControlFlow::Continue(tg::error!(
					!error,
					"failed to read the S3 response body"
				)));
			},
			Err(_) => {
				connection.discard();
				return Ok(ControlFlow::Continue(tg::error!(
					"the S3 response body timed out"
				)));
			},
		};
		if is_transient(parts.status) {
			let error = tg::error!(
				status = %parts.status,
				body = %String::from_utf8_lossy(&bytes),
				"the S3 request failed with a transient status"
			);
			return Ok(ControlFlow::Continue(error));
		}
		let output = Response {
			bytes,
			headers: parts.headers,
			status: parts.status,
		};

		Ok(ControlFlow::Break(output))
	}
}

fn is_transient(status: http::StatusCode) -> bool {
	status == http::StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}
