use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::is_default,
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

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub location: Option<tg::location::Arg>,
}

#[derive(
	Clone,
	Debug,
	Default,
	PartialEq,
	PartialOrd,
	Eq,
	Hash,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Metadata {
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub node: Node,

	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub subtree: Subtree,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Metadata", deny_unknown_fields)]
pub(crate) struct MetadataArg {
	#[serde_as(deserialize_as = "crate::object::metadata::NodeArg")]
	#[serde(default)]
	node: Node,

	#[serde_as(deserialize_as = "crate::object::metadata::SubtreeArg")]
	#[serde(default)]
	subtree: Subtree,
}

crate::request::deserialize_as!(MetadataArg, Metadata);

#[derive(
	Clone,
	Debug,
	Default,
	PartialEq,
	PartialOrd,
	Eq,
	Hash,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Node {
	#[tangram_serialize(id = 0)]
	pub size: u64,

	#[tangram_serialize(id = 1)]
	pub solvable: bool,

	#[tangram_serialize(id = 2)]
	pub solved: bool,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Node", deny_unknown_fields)]
pub(crate) struct NodeArg {
	size: u64,
	solvable: bool,
	solved: bool,
}

crate::request::deserialize_as!(NodeArg, Node);

#[derive(
	Clone,
	Debug,
	Default,
	PartialEq,
	PartialOrd,
	Eq,
	Hash,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Subtree {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub count: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub depth: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub solvable: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub solved: Option<bool>,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Subtree", deny_unknown_fields)]
pub(crate) struct SubtreeArg {
	#[serde(default)]
	count: Option<u64>,

	#[serde(default)]
	depth: Option<u64>,

	#[serde(default)]
	size: Option<u64>,

	#[serde(default)]
	solvable: Option<bool>,

	#[serde(default)]
	solved: Option<bool>,
}

crate::request::deserialize_as!(SubtreeArg, Subtree);

impl Metadata {
	pub fn merge(&mut self, other: &Self) {
		self.subtree.merge(&other.subtree);
	}
}

impl Subtree {
	#[must_use]
	pub fn complete(&self) -> bool {
		self.count.is_some()
			&& self.depth.is_some()
			&& self.size.is_some()
			&& self.solvable.is_some()
			&& self.solved.is_some()
	}

	pub fn merge(&mut self, other: &Self) {
		if self.count.is_none() {
			self.count = other.count;
		}
		if self.depth.is_none() {
			self.depth = other.depth;
		}
		if self.size.is_none() {
			self.size = other.size;
		}
		if self.solvable.is_none() {
			self.solvable = other.solvable;
		}
		if self.solved.is_none() {
			self.solved = other.solved;
		}
	}
}

impl tg::Object {
	pub async fn metadata(
		&self,
		options: tg::object::metadata::Options,
	) -> tg::Result<tg::object::Metadata> {
		let instance = tg::instance()?;
		self.metadata_with_instance(instance, options).await
	}

	pub async fn metadata_with_instance<I>(
		&self,
		instance: &I,
		options: tg::object::metadata::Options,
	) -> tg::Result<tg::object::Metadata>
	where
		I: tg::Instance,
	{
		self.try_get_metadata_with_instance(instance, options)
			.await?
			.ok_or_else(|| tg::error!("failed to get the object metadata"))
	}

	pub async fn try_get_metadata(
		&self,
		options: tg::object::metadata::Options,
	) -> tg::Result<Option<tg::object::Metadata>> {
		let instance = tg::instance()?;
		self.try_get_metadata_with_instance(instance, options).await
	}

	pub async fn try_get_metadata_with_instance<I>(
		&self,
		instance: &I,
		options: tg::object::metadata::Options,
	) -> tg::Result<Option<tg::object::Metadata>>
	where
		I: tg::Instance,
	{
		let arg = tg::object::metadata::Arg {
			ancestors: self.state().ancestors(),
			location: options.location,
		};
		instance.try_get_object_metadata(&self.id(), arg).await
	}
}

impl tg::Session {
	pub async fn try_get_object_metadata(
		&self,
		id: &tg::object::Id,
		arg: tg::object::metadata::Arg,
	) -> tg::Result<Option<tg::object::Metadata>> {
		let method = http::Method::GET;
		let path = format!("/objects/{id}/metadata");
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
		let metadata = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;
		Ok(Some(metadata))
	}
}

impl Node {
	#[must_use]
	pub fn with_data_and_size(data: &tg::object::Data, size: u64) -> Self {
		let (solvable, solved) = match data {
			tg::object::Data::File(file) => match file {
				tg::file::Data::Pointer(_) => (false, true),
				tg::file::Data::Node(node) => (node.solvable(), node.solved()),
			},
			tg::object::Data::Graph(graph) => (graph.solvable(), graph.solved()),
			_ => (false, true),
		};
		Self {
			size,
			solvable,
			solved,
		}
	}
}
