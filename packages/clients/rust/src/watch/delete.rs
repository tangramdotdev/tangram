use {crate::prelude::*, tangram_http::response::Ext as _, tangram_uri::Uri};

impl tg::Session {
	pub async fn try_delete_watch(&self, watch: &tg::watch::Selector) -> tg::Result<Option<()>> {
		let method = http::Method::DELETE;
		let path = format!("/watches/{}", watch.encode_uri_segment());
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.body(tangram_http::body::Empty::new())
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

		Ok(Some(()))
	}
}
