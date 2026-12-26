use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::is_false,
};

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Arg {
	/// The ancestors in order from the root, excluding the target.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Availability {
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_false")]
	pub subtree: bool,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Availability", deny_unknown_fields)]
pub(crate) struct AvailabilityArg {
	#[serde(default)]
	subtree: bool,
}

crate::request::deserialize_as!(AvailabilityArg, Availability);

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub location: Option<tg::location::Arg>,
}

impl Availability {
	pub fn merge(&mut self, other: &Self) {
		self.subtree = self.subtree || other.subtree;
	}
}

impl tg::Object {
	pub async fn availability(
		&self,
		options: tg::object::availability::Options,
	) -> tg::Result<tg::object::Availability> {
		let instance = tg::instance()?;
		self.availability_with_instance(instance, options).await
	}

	pub async fn availability_with_instance<I>(
		&self,
		instance: &I,
		options: tg::object::availability::Options,
	) -> tg::Result<tg::object::Availability>
	where
		I: tg::Instance,
	{
		self.try_get_availability_with_instance(instance, options)
			.await?
			.ok_or_else(|| tg::error!("failed to get the object availability"))
	}

	pub async fn try_get_availability(
		&self,
		options: tg::object::availability::Options,
	) -> tg::Result<Option<tg::object::Availability>> {
		let instance = tg::instance()?;
		self.try_get_availability_with_instance(instance, options)
			.await
	}

	pub async fn try_get_availability_with_instance<I>(
		&self,
		instance: &I,
		options: tg::object::availability::Options,
	) -> tg::Result<Option<tg::object::Availability>>
	where
		I: tg::Instance,
	{
		let arg = tg::object::availability::Arg {
			ancestors: self.state().ancestors(),
			location: options.location,
		};
		instance.try_get_object_availability(&self.id(), arg).await
	}
}

impl tg::Session {
	pub async fn try_get_object_availability(
		&self,
		id: &tg::object::Id,
		arg: tg::object::availability::Arg,
	) -> tg::Result<Option<tg::object::Availability>> {
		let method = http::Method::GET;
		let path = format!("/objects/{id}/availability");
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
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
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let availability = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;

		Ok(Some(availability))
	}
}
