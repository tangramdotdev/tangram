use {
	crate::prelude::*,
	std::path::PathBuf,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
};

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Arg {
	pub kind: Kind,
	pub paths: Vec<PathBuf>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Kind {
	#[default]
	Any,

	Remove,

	Rename,
}

impl tg::Session {
	pub async fn touch_watch(
		&self,
		watch: &tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> tg::Result<()> {
		let method = http::Method::POST;
		let path = format!("/watches/{}/touch", watch.encode_uri_segment());
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}

		Ok(())
	}
}
