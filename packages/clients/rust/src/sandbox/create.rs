use {
	crate::prelude::*,
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::time::Duration,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub cpu: Option<tg::sandbox::Cpu>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub host: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub hostname: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub memory: Option<tg::sandbox::Resource<u64>>,

	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Vec::is_empty")]
	pub mounts: Vec<tg::sandbox::Mount>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "Option::is_none")]
	pub network: Option<tg::sandbox::Network>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "Option::is_none")]
	pub owner: Option<tg::Principal>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 10, skip_serializing_if = "Option::is_none")]
	pub storage: Option<tg::sandbox::Resource<u64>>,

	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[tangram_serialize(default, id = 9, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[tangram_serialize(default, id = 11, skip_serializing_if = "Option::is_none")]
	pub time_to_stop: Option<Duration>,

	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	#[tangram_serialize(default, id = 12, skip_serializing_if = "std::ops::Not::not")]
	pub wait: bool,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Output {
	#[tangram_serialize(id = 0)]
	pub data: tg::sandbox::Data,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::Location>,
}

impl tg::Sandbox {
	pub async fn create() -> tg::Result<Self> {
		Self::builder().build().await
	}

	pub async fn create_with_instance<I>(instance: &I) -> tg::Result<Self>
	where
		I: tg::Instance,
	{
		Self::builder().build_with_instance(instance).await
	}

	pub async fn create_with_arg(arg: tg::sandbox::create::Arg) -> tg::Result<Self> {
		let instance = tg::instance()?;
		Self::create_with_arg_with_instance(instance, arg).await
	}

	pub async fn create_with_arg_with_instance<I>(
		instance: &I,
		mut arg: tg::sandbox::create::Arg,
	) -> tg::Result<Self>
	where
		I: tg::Instance,
	{
		arg.host
			.get_or_insert_with(|| tg::host::current().to_owned());
		let output = instance.create_sandbox(arg).await?;
		let instance = tg::instance::dynamic::Instance::new(instance.clone());
		let options = tg::sandbox::Options {
			location: output.location.clone().map(Into::into),
			state: Some(tg::sandbox::get::Output {
				data: output.data.clone(),
				location: output.location,
			}),
		};
		let sandbox = Self::new_inner(output.data.id.clone(), options, Some(instance));

		Ok(sandbox)
	}
}

impl tg::Session {
	pub async fn try_create_sandbox(
		&self,
		arg: tg::sandbox::create::Arg,
	) -> tg::Result<Option<tg::sandbox::create::Output>> {
		let method = http::Method::POST;
		let uri = "/sandboxes".to_owned();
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
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;
		Ok(Some(output))
	}
}
