use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
};

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub principal: Option<tg::principal::Selector>,
}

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
	pub data: tg::remote::Data,
}

impl tg::Session {
	pub async fn try_get_remote(
		&self,
		remote: &tg::remote::Selector,
		arg: tg::remote::get::Arg,
	) -> tg::Result<Option<tg::remote::get::Output>> {
		let method = http::Method::GET;
		let path = format!("/remotes/{remote}");
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.uri(uri)
			.arg(&arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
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
