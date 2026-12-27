use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	pub module: tg::module::Data,
}

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Output {
	pub interface: tg::Interface,
}

impl tg::Session {
	pub async fn module_interface(
		&self,
		arg: tg::module::interface::Arg,
	) -> tg::Result<tg::module::interface::Output> {
		let method = http::Method::POST;
		let uri = "/modules/interface";
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_idempotent(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;
		Ok(output)
	}
}
