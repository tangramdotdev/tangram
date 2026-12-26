use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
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
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::Either<tg::error::Data, tg::error::Id>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub wait: bool,
}

impl tg::Sandbox {
	pub async fn destroy(&self) -> tg::Result<()> {
		let instance = tg::instance()?;
		self.destroy_with_instance(instance).await
	}

	pub async fn destroy_with_instance<I>(&self, instance: &I) -> tg::Result<()>
	where
		I: tg::Instance,
	{
		let arg = tg::sandbox::destroy::Arg {
			error: None,
			location: self.location(),
			wait: false,
		};
		instance.destroy_sandbox(self.id(), arg).await?;
		self.detach();

		Ok(())
	}
}

impl tg::Session {
	pub async fn try_destroy_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::destroy::Arg,
	) -> tg::Result<Option<bool>> {
		let method = http::Method::POST;
		let uri = format!("/sandboxes/{id}/destroy");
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
		if response.status() == http::StatusCode::NOT_FOUND {
			return Ok(None);
		}
		if response.status() == http::StatusCode::CONFLICT {
			return Ok(Some(false));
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
		Ok(Some(true))
	}
}
