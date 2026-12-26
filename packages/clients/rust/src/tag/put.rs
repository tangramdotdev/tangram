use {
	crate::prelude::*,
	tangram_http::request::builder::Ext as _,
	tangram_util::deser::{is_default, is_false},
};

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(default, skip_serializing_if = is_default)]
	pub ancestors: tg::node::Ancestors,

	#[deser(default, skip_serializing_if = is_false)]
	pub force: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = is_false)]
	pub public: bool,

	pub specifier: tg::Specifier,

	pub target: tg::node::Arg<tg::tag::data::Target>,
}

impl tg::Session {
	pub async fn put_tag(&self, arg: tg::tag::put::Arg) -> tg::Result<()> {
		let method = http::Method::PUT;
		let uri = "/tags".to_owned();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		Ok(())
	}
}
