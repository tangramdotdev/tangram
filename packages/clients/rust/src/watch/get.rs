use {crate::prelude::*, tangram_http::response::Ext as _, tangram_uri::Uri};

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Output {
	#[tangram_serialize(id = 0)]
	pub data: tg::watch::Data,
}

impl tg::Session {
	pub async fn try_get_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> tg::Result<Option<tg::watch::get::Output>> {
		let method = http::Method::GET;
		let path = format!("/watches/{}", watch.encode_uri_segment());
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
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
			return Err(crate::http::response_error(response).await);
		}
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;

		Ok(Some(output))
	}
}
