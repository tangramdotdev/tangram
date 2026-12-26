use {
	crate::prelude::*,
	std::path::{Path, PathBuf},
	tangram_uri::Uri,
	tangram_util::serde::is_default,
};

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
pub struct Referent<T = Node> {
	#[tangram_serialize(id = 0)]
	pub node: T,

	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub options: Options,
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Options {
	/// The path hint from the root, excluding this node.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::object::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::Location>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub name: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub store: Option<tg::artifact::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub tag: Option<tg::Specifier>,
}

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Display,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(untagged)]
#[serde(untagged)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Node {
	#[display("{_0}")]
	#[tangram_serialize(id = 0)]
	Id(tg::Id),
	#[display("{_0}")]
	#[tangram_serialize(id = 1)]
	Pointer(tg::graph::data::Pointer),
}

impl Referent {
	pub fn into_graph_edge(self) -> tg::Result<tg::Referent<tg::graph::Edge<tg::Object>>> {
		let ancestors = &self.options.ancestors;
		let node = match self.node {
			Node::Id(id) => {
				let object = tg::Object::with_id_and_ancestors(id.try_into()?, ancestors);
				tg::graph::Edge::Object(object)
			},
			Node::Pointer(pointer) => {
				let graph = tg::Graph::with_id_and_ancestors(pointer.graph, ancestors);
				tg::graph::Edge::Pointer(tg::graph::Pointer {
					graph,
					index: pointer.index,
					kind: pointer.kind,
				})
			},
		};
		Ok(tg::Referent::new(node, self.options))
	}
}

impl<T> Referent<T> {
	pub fn new(node: T, options: Options) -> Self {
		Self { node, options }
	}

	pub fn with_node(node: T) -> Self {
		Self {
			node,
			options: Options::default(),
		}
	}

	pub fn node(&self) -> &T {
		&self.node
	}

	pub fn options(&self) -> &Options {
		&self.options
	}

	pub fn id(&self) -> Option<&tg::object::Id> {
		self.options.id.as_ref()
	}

	#[must_use]
	pub fn location(&self) -> Option<&tg::Location> {
		self.options.location.as_ref()
	}

	pub fn name(&self) -> Option<&str> {
		self.options.name.as_deref()
	}

	pub fn path(&self) -> Option<&Path> {
		self.options.path.as_deref()
	}

	pub fn store(&self) -> Option<&tg::artifact::Id> {
		self.options.store.as_ref()
	}

	pub fn tag(&self) -> Option<&tg::Specifier> {
		self.options.tag.as_ref()
	}

	pub fn replace<U>(self, node: U) -> (tg::Referent<U>, T) {
		(
			tg::Referent {
				node,
				options: self.options,
			},
			self.node,
		)
	}

	pub fn map<U>(self, f: impl FnOnce(T) -> U) -> tg::Referent<U> {
		tg::Referent {
			node: f(self.node),
			options: self.options,
		}
	}

	pub fn try_map<U, E>(self, f: impl FnOnce(T) -> Result<U, E>) -> Result<tg::Referent<U>, E> {
		Ok(tg::Referent {
			node: f(self.node)?,
			options: self.options,
		})
	}

	pub fn inherit<U>(&mut self, parent: &tg::Referent<U>) {
		self.options.inherit(&parent.options);
	}

	#[must_use]
	pub fn without_location(&self) -> Self
	where
		T: Clone,
	{
		let mut referent = self.clone();
		referent.options.clear_location();

		referent
	}
}

impl<T> Referent<T>
where
	T: std::fmt::Display,
{
	pub fn to_uri(&self) -> Uri {
		let path = self.node.to_string();
		let mut builder = if path.contains('%') {
			Uri::builder().path(&path.replace('%', "%25"))
		} else {
			Uri::builder().path(&path)
		};
		if self.options != Options::default() {
			builder = builder
				.query_params_unbounded(&self.options)
				.map_err(|error| tg::error!(!error, "failed to serialize the query params"))
				.unwrap();
		}
		builder.build().unwrap()
	}
}

impl<T> Referent<T>
where
	T: std::str::FromStr,
{
	pub fn with_uri(uri: &Uri) -> tg::Result<Self> {
		let node = uri
			.path()
			.parse()
			.map_err(|_| tg::error!("failed to parse the node"))?;
		let options = uri
			.query_raw()
			.map(deser_urlencoded::from_str::<Options>)
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to deserialize the query params"))?
			.unwrap_or_default();
		Ok(Self { node, options })
	}
}

impl Options {
	/// Clear the location.
	pub fn clear_location(&mut self) {
		self.location = None;
	}

	pub fn with_path(path: impl Into<PathBuf>) -> Self {
		Self {
			ancestors: Vec::new(),
			id: None,
			location: None,
			name: None,
			path: Some(path.into()),
			store: None,
			tag: None,
		}
	}

	pub fn inherit(&mut self, parent: &Options) {
		self.inherit_fields(
			parent.id.as_ref(),
			parent.path.as_deref(),
			parent.tag.as_ref(),
		);
	}

	pub fn inherit_name(&mut self, name: &tg::Name) {
		self.inherit_fields(name.id.as_ref(), name.path.as_deref(), name.tag.as_ref());
	}

	fn inherit_fields(
		&mut self,
		id: Option<&tg::object::Id>,
		path: Option<&Path>,
		tag: Option<&tg::Specifier>,
	) {
		if self.id.is_some() || self.tag.is_some() {
			return;
		}
		self.id = id.cloned();
		self.tag = tag.cloned();
		tg::Name::inherit_path(&mut self.path, path);
	}
}

impl<T: std::fmt::Display> serde::Serialize for Referent<T> {
	fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		serializer.collect_str(self)
	}
}

impl<'de, T: std::str::FromStr> serde::Deserialize<'de> for Referent<T> {
	fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		let value = <String as serde::Deserialize>::deserialize(deserializer)?;
		value.parse().map_err(serde::de::Error::custom)
	}
}

impl std::str::FromStr for Node {
	type Err = tg::Error;

	fn from_str(value: &str) -> tg::Result<Self> {
		if let Ok(id) = value.parse() {
			return Ok(Self::Id(id));
		}
		Ok(Self::Pointer(value.parse()?))
	}
}

impl<T> std::fmt::Display for Referent<T>
where
	T: std::fmt::Display,
{
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}", self.to_uri())
	}
}

impl<T> std::str::FromStr for Referent<T>
where
	T: std::str::FromStr,
{
	type Err = tg::Error;

	fn from_str(value: &str) -> tg::Result<Self, Self::Err> {
		let uri = Uri::parse(value).map_err(|error| tg::error!(!error, "invalid uri"))?;
		let reference = Self::with_uri(&uri)?;
		Ok(reference)
	}
}

#[cfg(test)]
mod tests {
	use crate::prelude::*;

	#[test]
	fn location_roundtrip() {
		let id: tg::file::Id = "fil_010000000000000000000000000000000000000000000000000000"
			.parse()
			.unwrap();
		let remote = tg::Location::Remote(tg::location::Remote {
			name: "default".into(),
			region: None,
		});
		let options = tg::referent::Options {
			ancestors: vec![tg::file::Id::new(b"parent").into()],
			location: Some(remote),
			..tg::referent::Options::default()
		};
		let referent = tg::Referent::new(id, options);
		let string = referent.to_string();
		let parsed: tg::Referent<tg::file::Id> = string.parse().unwrap();

		assert_eq!(referent, parsed);
		let json = serde_json::to_string(&referent).unwrap();
		assert_eq!(json, serde_json::to_string(&string).unwrap());
		let parsed: tg::Referent<tg::file::Id> = serde_json::from_str(&json).unwrap();
		assert_eq!(referent, parsed);
		let bytes = tangram_serialize::to_vec(&referent).unwrap();
		let parsed: tg::Referent<tg::file::Id> = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(referent, parsed);
		let referent = referent.without_location();
		assert!(referent.options.location.is_none());
	}
}
