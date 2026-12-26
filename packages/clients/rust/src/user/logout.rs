use {crate::prelude::*, tangram_http::request::builder::Ext as _};

#[derive(Clone, Debug, Default, deser::Deserialize, deser::Serialize)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	pub location: Option<tg::location::Arg>,
}

impl tg::Session {
	pub async fn logout(&self, arg: tg::user::logout::Arg) -> tg::Result<()> {
		let request = http::request::Builder::default()
			.method(http::Method::POST)
			.uri("/logout")
			.arg(&arg, tangram_http::body::Empty::new())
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
