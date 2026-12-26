use {
	crate::prelude::*,
	serde_with::serde_as,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::is_default,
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
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub location: Option<tg::location::Arg>,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Metadata {
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub node: Node,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub subtree: Subtree,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Node {
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub command_objects: tg::object::metadata::Subtree,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub error_objects: tg::object::metadata::Subtree,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_default")]
	pub log_objects: tg::object::metadata::Subtree,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "is_default")]
	pub output_objects: tg::object::metadata::Subtree,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Subtree {
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub command_objects: tg::object::metadata::Subtree,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub count: Option<u64>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "is_default")]
	pub depth: Option<u64>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_default")]
	pub error_objects: tg::object::metadata::Subtree,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "is_default")]
	pub log_objects: tg::object::metadata::Subtree,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "is_default")]
	pub output_objects: tg::object::metadata::Subtree,
}

impl Metadata {
	pub fn merge(&mut self, other: &Self) {
		self.node.merge(&other.node);
		self.subtree.merge(&other.subtree);
	}
}

impl Node {
	pub fn merge(&mut self, other: &Self) {
		self.command_objects.merge(&other.command_objects);
		self.error_objects.merge(&other.error_objects);
		self.log_objects.merge(&other.log_objects);
		self.output_objects.merge(&other.output_objects);
	}
}

impl Subtree {
	pub fn merge(&mut self, other: &Self) {
		if self.count.is_none() {
			self.count = other.count;
		}
		if self.depth.is_none() {
			self.depth = other.depth;
		}
		self.command_objects.merge(&other.command_objects);
		self.error_objects.merge(&other.error_objects);
		self.log_objects.merge(&other.log_objects);
		self.output_objects.merge(&other.output_objects);
	}
}

impl<O> tg::Process<O> {
	pub async fn metadata(
		&self,
		options: tg::process::metadata::Options,
	) -> tg::Result<tg::process::Metadata> {
		let instance = tg::instance()?;
		self.metadata_with_instance(instance, options).await
	}

	pub async fn metadata_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::metadata::Options,
	) -> tg::Result<tg::process::Metadata>
	where
		I: tg::Instance,
	{
		self.try_get_metadata_with_instance(instance, options)
			.await?
			.ok_or_else(|| tg::error!("failed to get the process metadata"))
	}

	pub async fn try_get_metadata(
		&self,
		options: tg::process::metadata::Options,
	) -> tg::Result<Option<tg::process::Metadata>> {
		let instance = tg::instance()?;
		self.try_get_metadata_with_instance(instance, options).await
	}

	pub async fn try_get_metadata_with_instance<I>(
		&self,
		instance: &I,
		options: tg::process::metadata::Options,
	) -> tg::Result<Option<tg::process::Metadata>>
	where
		I: tg::Instance,
	{
		let Some(id) = self.id().right() else {
			return Err(tg::error!(
				"getting process metadata is not supported for unsandboxed processes"
			));
		};
		let arg = tg::process::metadata::Arg {
			location: options.location.or_else(|| self.location()),
		};
		instance.try_get_process_metadata(id, arg).await
	}
}

impl tg::Session {
	pub async fn try_get_process_metadata(
		&self,
		id: &tg::process::Id,
		arg: tg::process::metadata::Arg,
	) -> tg::Result<Option<tg::process::Metadata>> {
		let method = http::Method::GET;
		let path = format!("/processes/{id}/metadata");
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
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;
		Ok(Some(output))
	}
}
