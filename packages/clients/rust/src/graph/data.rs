use {
	crate::prelude::*,
	bytes::Bytes,
	num::ToPrimitive as _,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::{
		collections::{BTreeMap, BTreeSet},
		path::PathBuf,
	},
	tangram_uri::Uri,
	tangram_util::serde::is_false,
};

#[cfg(test)]
mod tests;

/// The maximum total serialized size of the nodes in a graph leaf, which leaves room for the leaf's framing within the object size limit.
const MAX_LEAF_NODES_SIZE: usize = tg::object::MAX_SIZE - 1_024;

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(untagged)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Graph {
	#[tangram_serialize(id = 0)]
	Leaf(Leaf),

	#[tangram_serialize(id = 1)]
	Branch(Branch),
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Graph", untagged)]
pub(crate) enum GraphArg {
	Leaf(#[serde_as(deserialize_as = "crate::graph::data::LeafArg")] Leaf),
	Branch(#[serde_as(deserialize_as = "crate::graph::data::BranchArg")] Branch),
}

crate::request::deserialize_as!(GraphArg, Graph);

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
#[serde(deny_unknown_fields)]
pub struct Leaf {
	#[tangram_serialize(id = 0)]
	pub nodes: Vec<tg::graph::data::Node>,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Leaf", deny_unknown_fields)]
pub(crate) struct LeafArg {
	#[serde_as(deserialize_as = "Vec<crate::graph::data::NodeArg>")]
	nodes: Vec<tg::graph::data::Node>,
}

crate::request::deserialize_as!(LeafArg, Leaf);

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Branch {
	#[tangram_serialize(id = 0)]
	pub children: Vec<Child>,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Branch", deny_unknown_fields)]
pub(crate) struct BranchArg {
	#[serde_as(deserialize_as = "Vec<crate::graph::data::ChildArg>")]
	children: Vec<Child>,
}

crate::request::deserialize_as!(BranchArg, Branch);

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Child {
	#[tangram_serialize(id = 0)]
	pub count: u64,

	#[tangram_serialize(id = 1)]
	pub graph: tg::graph::Id,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Child", deny_unknown_fields)]
pub(crate) struct ChildArg {
	count: u64,
	graph: tg::graph::Id,
}

crate::request::deserialize_as!(ChildArg, Child);

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(rename_all = "snake_case", tag = "kind")]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Node {
	#[tangram_serialize(id = 0)]
	Directory(Directory),

	#[tangram_serialize(id = 1)]
	File(File),

	#[tangram_serialize(id = 2)]
	Symlink(Symlink),
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(
	remote = "Node",
	deny_unknown_fields,
	rename_all = "snake_case",
	tag = "kind"
)]
pub(crate) enum NodeArg {
	Directory(#[serde_as(deserialize_as = "crate::graph::data::DirectoryArg")] Directory),
	File(File),
	Symlink(Symlink),
}

crate::request::deserialize_as!(NodeArg, Node);

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(untagged)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Directory {
	#[tangram_serialize(id = 0)]
	Leaf(DirectoryLeaf),

	#[tangram_serialize(id = 1)]
	Branch(DirectoryBranch),
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Directory", untagged)]
pub(crate) enum DirectoryArg {
	Leaf(DirectoryLeaf),
	Branch(#[serde_as(deserialize_as = "crate::graph::data::DirectoryBranchArg")] DirectoryBranch),
}

crate::request::deserialize_as!(DirectoryArg, Directory);

#[serde_as]
#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct DirectoryLeaf {
	#[serde_as(as = "BTreeMap<_, PickFirst<(_, DisplayFromStr)>>")]
	#[tangram_serialize(id = 0)]
	pub entries: BTreeMap<String, tg::graph::data::Edge<tg::artifact::Id>>,
}

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct DirectoryBranch {
	#[tangram_serialize(id = 0)]
	pub children: Vec<DirectoryChild>,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "DirectoryBranch", deny_unknown_fields)]
pub(crate) struct DirectoryBranchArg {
	#[serde_as(deserialize_as = "Vec<crate::graph::data::DirectoryChildArg>")]
	children: Vec<DirectoryChild>,
}

crate::request::deserialize_as!(DirectoryBranchArg, DirectoryBranch);

#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DirectoryChild {
	#[tangram_serialize(id = 0)]
	pub directory: tg::graph::data::Edge<tg::directory::Id>,

	#[tangram_serialize(id = 1)]
	pub count: u64,

	#[tangram_serialize(id = 2)]
	pub last: String,
}

#[derive(serde::Deserialize)]
#[serde(remote = "DirectoryChild", deny_unknown_fields)]
pub(crate) struct DirectoryChildArg {
	directory: tg::graph::data::Edge<tg::directory::Id>,
	count: u64,
	last: String,
}

crate::request::deserialize_as!(DirectoryChildArg, DirectoryChild);

#[serde_as]
#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct File {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub contents: Option<tg::blob::Id>,

	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "BTreeMap::is_empty")]
	pub dependencies: BTreeMap<tg::Reference, Option<Dependency>>,

	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_false")]
	pub executable: bool,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub module: Option<tg::module::Kind>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Symlink {
	#[serde_as(as = "Option<PickFirst<(_, DisplayFromStr)>>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub artifact: Option<tg::graph::data::Edge<tg::artifact::Id>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,
}

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(untagged)]
#[try_unwrap(ref, ref_mut)]
#[unwrap(ref, ref_mut)]
pub enum Edge<T> {
	#[tangram_serialize(id = 2)]
	Index(usize),

	#[tangram_serialize(id = 0)]
	Pointer(Pointer),

	#[tangram_serialize(id = 1)]
	Object(T),
}

impl From<Edge<tg::artifact::Id>> for Edge<tg::object::Id> {
	fn from(value: Edge<tg::artifact::Id>) -> Self {
		match value {
			Edge::Index(index) => Self::Index(index),
			Edge::Pointer(pointer) => Self::Pointer(pointer),
			Edge::Object(id) => Self::Object(id.into()),
		}
	}
}

impl TryFrom<Edge<tg::object::Id>> for Edge<tg::artifact::Id> {
	type Error = tg::Error;

	fn try_from(value: Edge<tg::object::Id>) -> tg::Result<Self> {
		match value {
			Edge::Index(index) => Ok(Self::Index(index)),
			Edge::Pointer(pointer) => Ok(Self::Pointer(pointer)),
			Edge::Object(id) => Ok(Self::Object(id.try_into()?)),
		}
	}
}

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Pointer {
	#[tangram_serialize(id = 0)]
	pub graph: tg::graph::Id,

	#[tangram_serialize(id = 1)]
	pub index: usize,

	#[tangram_serialize(id = 2)]
	pub kind: tg::artifact::Kind,
}

/// A file dependency, wrapping a Referent where the node may be None.
#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[tangram_serialize(transparent)]
pub struct Dependency(pub tg::Referent<Option<Edge<tg::object::Id>>>);

impl Dependency {
	#[must_use]
	pub fn to_uri(&self) -> Uri {
		let path = self
			.0
			.node
			.as_ref()
			.map_or_else(String::new, ToString::to_string);
		let mut builder = Uri::builder().path(&path);
		if self.0.options != tg::referent::Options::default() {
			builder = builder.query_params_unbounded(&self.0.options).unwrap();
		}
		builder.build().unwrap()
	}

	pub fn with_uri(uri: &Uri) -> tg::Result<Self> {
		let node = if uri.path().is_empty() {
			None
		} else {
			Some(
				uri.path()
					.parse()
					.map_err(|_| tg::error!("failed to parse the node"))?,
			)
		};
		let options = uri
			.query_raw()
			.map(serde_qs::from_str::<tg::referent::Options>)
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to deserialize the dependency options"))?
			.unwrap_or_default();
		Ok(Self(tg::Referent { node, options }))
	}

	#[must_use]
	pub fn without_location(mut self) -> Self {
		self.0.options.ancestors.clear();
		self.0.options.clear_location();

		self
	}
}

impl Graph {
	pub fn without_location(self) -> tg::Result<Self> {
		Ok(match self {
			Self::Leaf(leaf) => Self::Leaf(leaf.without_location()?),
			Self::Branch(branch) => Self::Branch(branch),
		})
	}
}

impl Leaf {
	pub fn without_location(mut self) -> tg::Result<Self> {
		self.nodes = self
			.nodes
			.into_iter()
			.map(Node::without_location)
			.collect::<tg::Result<_>>()?;

		Ok(self)
	}
}

impl Node {
	pub fn without_location(self) -> tg::Result<Self> {
		Ok(match self {
			Self::File(file) => Self::File(file.without_location()?),
			value @ (Self::Directory(_) | Self::Symlink(_)) => value,
		})
	}
}

impl File {
	pub fn without_location(mut self) -> tg::Result<Self> {
		let dependencies = self
			.dependencies
			.into_iter()
			.map(|(reference, dependency)| {
				(reference, dependency.map(Dependency::without_location))
			});
		self.dependencies = Self::normalize_dependencies(dependencies, Clone::clone)?;
		Ok(self)
	}

	pub(crate) fn normalize_dependencies<T>(
		dependencies: impl IntoIterator<Item = (tg::Reference, Option<T>)>,
		to_data: impl Fn(&T) -> Dependency,
	) -> tg::Result<BTreeMap<tg::Reference, Option<T>>> {
		let mut output = BTreeMap::new();
		for (reference, dependency) in dependencies {
			match output.entry(reference.without_ancestors()) {
				std::collections::btree_map::Entry::Occupied(entry) => {
					let normalize = |value: &Option<T>| {
						value
							.as_ref()
							.map(&to_data)
							.map(Dependency::without_location)
					};
					if normalize(entry.get()) != normalize(&dependency) {
						return Err(
							tg::error!(reference = %entry.key(), "conflicting dependencies for the same reference"),
						);
					}
				},
				std::collections::btree_map::Entry::Vacant(entry) => {
					entry.insert(dependency);
				},
			}
		}
		Ok(output)
	}
}

impl std::fmt::Display for Dependency {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}", self.to_uri())
	}
}

impl std::str::FromStr for Dependency {
	type Err = tg::Error;

	fn from_str(value: &str) -> tg::Result<Self, Self::Err> {
		let uri = Uri::parse(value).map_err(|error| tg::error!(!error, "invalid uri"))?;
		Self::with_uri(&uri)
	}
}

impl std::ops::Deref for Dependency {
	type Target = tg::Referent<Option<Edge<tg::object::Id>>>;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl std::ops::DerefMut for Dependency {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.0
	}
}

impl Graph {
	pub fn serialize(&self) -> tg::Result<Bytes> {
		let mut bytes = Vec::new();
		bytes.push(0);
		tangram_serialize::to_writer(&mut bytes, self)
			.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
		Ok(bytes.into())
	}

	pub fn serialize_json(&self) -> tg::Result<Bytes> {
		let mut bytes = Vec::new();
		serde_json::to_writer(&mut bytes, self)
			.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
		Ok(bytes.into())
	}

	pub fn deserialize<'a>(bytes: impl Into<tg::bytes::Cow<'a>>) -> tg::Result<Self> {
		let bytes = bytes.into();
		let bytes = bytes.as_ref();
		if bytes.is_empty() {
			return Err(tg::error!("missing format byte"));
		}
		let format = bytes[0];
		match format {
			0 => tangram_serialize::from_slice(&bytes[1..])
				.map_err(|error| tg::error!(!error, "failed to deserialize the data")),
			b'{' => serde_json::from_slice(bytes)
				.map_err(|error| tg::error!(!error, "failed to deserialize the data")),
			_ => Err(tg::error!("invalid format")),
		}
	}

	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		match self {
			Self::Leaf(leaf) => leaf.children(children),
			Self::Branch(branch) => branch.children(children),
		}
	}

	/// Get the number of nodes in the graph.
	#[must_use]
	pub fn count(&self) -> u64 {
		match self {
			Self::Leaf(leaf) => leaf.nodes.len().to_u64().unwrap(),
			Self::Branch(branch) => branch.children.iter().map(|child| child.count).sum(),
		}
	}

	/// Get whether any of the graph's own file nodes have solvable dependencies, which is false for a branch, whose nodes are in its leaves.
	#[must_use]
	pub fn solvable(&self) -> bool {
		match self {
			Self::Leaf(leaf) => leaf
				.nodes
				.iter()
				.any(|node| node.try_unwrap_file_ref().is_ok_and(File::solvable)),
			Self::Branch(_) => false,
		}
	}

	/// Get whether all of the graph's own file nodes have solved dependencies, which is true for a branch, whose nodes are in its leaves.
	#[must_use]
	pub fn solved(&self) -> bool {
		match self {
			Self::Leaf(leaf) => leaf
				.nodes
				.iter()
				.all(|node| node.try_unwrap_file_ref().map_or(true, File::solved)),
			Self::Branch(_) => true,
		}
	}
}

impl Leaf {
	/// Split nodes into consecutive leaves that are each within the object limits.
	#[must_use]
	pub fn split(nodes: Vec<Node>) -> Vec<Self> {
		let counts = Self::counts(&nodes);
		let mut nodes = nodes.into_iter();
		counts
			.into_iter()
			.map(|count| Self {
				nodes: nodes.by_ref().take(count).collect(),
			})
			.collect()
	}

	/// Get the number of nodes in each of the consecutive leaves that nodes are split into, so that each leaf is within the object limits.
	#[must_use]
	pub fn counts(nodes: &[Node]) -> Vec<usize> {
		let mut counts = Vec::new();
		let mut count = 0;
		let mut size = 0;
		let mut children = BTreeSet::new();
		for node in nodes {
			// Get the node's size and children.
			let node_size = tangram_serialize::to_vec(node).unwrap().len();
			let mut node_children = BTreeSet::new();
			node.children(&mut node_children);

			// Start a new leaf if the node does not fit in the current one.
			let union = children.union(&node_children).count();
			if count > 0
				&& (size + node_size > MAX_LEAF_NODES_SIZE || union > tg::object::MAX_CHILDREN)
			{
				counts.push(count);
				count = 0;
				size = 0;
				children.clear();
			}

			// Add the node to the current leaf.
			count += 1;
			size += node_size;
			children.extend(node_children);
		}
		if count > 0 || counts.is_empty() {
			counts.push(count);
		}
		counts
	}

	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		for node in &self.nodes {
			node.children(children);
		}
	}
}

impl Branch {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		children.extend(self.children.iter().map(|child| child.graph.clone().into()));
	}
}

impl Node {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		match self {
			Self::Directory(directory) => directory.children(children),
			Self::File(file) => file.children(children),
			Self::Symlink(symlink) => symlink.children(children),
		}
	}

	#[must_use]
	pub fn kind(&self) -> tg::artifact::Kind {
		match self {
			Self::Directory(_) => tg::artifact::Kind::Directory,
			Self::File(_) => tg::artifact::Kind::File,
			Self::Symlink(_) => tg::artifact::Kind::Symlink,
		}
	}
}

impl Directory {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		match self {
			Self::Leaf(leaf) => leaf.children(children),
			Self::Branch(branch) => branch.children(children),
		}
	}
}

impl DirectoryLeaf {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		for edge in self.entries.values() {
			edge.children(children);
		}
	}
}

impl DirectoryBranch {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		for child in &self.children {
			child.directory.children(children);
		}
	}
}

impl File {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		if let Some(contents) = &self.contents {
			children.insert(contents.clone().into());
		}
		for dependency in self.dependencies.values().flatten() {
			if let Some(node) = &dependency.node {
				node.children(children);
			}
		}
	}

	#[must_use]
	pub fn solvable(&self) -> bool {
		self.dependencies.keys().any(tg::Reference::is_solvable)
	}

	#[must_use]
	pub fn solved(&self) -> bool {
		self.dependencies
			.iter()
			.filter(|(reference, _)| reference.is_solvable())
			.all(|(_, option)| option.is_some())
	}
}

impl Symlink {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		if let Some(edge) = &self.artifact {
			edge.children(children);
		}
	}
}

impl Edge<tg::object::Id> {
	pub fn kind(&self, graph: Option<&Leaf>) -> tg::Result<tg::object::Kind> {
		let kind = match self {
			Edge::Index(index) => graph
				.ok_or_else(|| tg::error!("missing graph"))?
				.nodes
				.get(*index)
				.ok_or_else(|| tg::error!("invalid node index"))?
				.kind()
				.into(),
			Edge::Pointer(pointer) => pointer.kind.into(),
			Edge::Object(object) => object.kind(),
		};
		Ok(kind)
	}
}

impl Edge<tg::artifact::Id> {
	pub fn artifact_kind(&self, graph: Option<&Leaf>) -> tg::Result<tg::artifact::Kind> {
		let kind = match self {
			Edge::Index(index) => graph
				.ok_or_else(|| tg::error!("missing graph"))?
				.nodes
				.get(*index)
				.ok_or_else(|| tg::error!("invalid node index"))?
				.kind(),
			Edge::Pointer(pointer) => pointer.kind,
			Edge::Object(object) => object.kind(),
		};
		Ok(kind)
	}
}

impl<T> Edge<T> {
	pub fn resolve(self, graph_id: &tg::graph::Id, graph: &Leaf) -> tg::Result<Self> {
		let Self::Index(index) = self else {
			return Ok(self);
		};
		let node = graph
			.nodes
			.get(index)
			.ok_or_else(|| tg::error!("invalid node index"))?;
		let pointer = Pointer {
			graph: graph_id.clone(),
			index,
			kind: node.kind(),
		};
		Ok(Self::Pointer(pointer))
	}
}

impl<T> Edge<T>
where
	T: Into<tg::object::Id> + Clone,
{
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		match self {
			Self::Index(_) => {},
			Self::Pointer(pointer) => {
				pointer.children(children);
			},
			Self::Object(object) => {
				children.insert(object.clone().into());
			},
		}
	}
}

impl Pointer {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		children.insert(self.graph.clone().into());
	}
}

impl<T> std::fmt::Display for Edge<T>
where
	T: std::fmt::Display,
{
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Index(index) => write!(f, "{index}"),
			Self::Pointer(pointer) => write!(f, "{pointer}"),
			Self::Object(object) => write!(f, "{object}"),
		}
	}
}

impl<T> std::str::FromStr for Edge<T>
where
	T: std::str::FromStr,
{
	type Err = tg::Error;
	fn from_str(s: &str) -> Result<Self, Self::Err> {
		if let Ok(index) = s.parse::<usize>() {
			Ok(Self::Index(index))
		} else if let Ok(pointer) = s.parse() {
			Ok(Self::Pointer(pointer))
		} else if let Ok(object) = s.parse() {
			Ok(Self::Object(object))
		} else {
			Err(tg::error!("expected an edge"))
		}
	}
}

impl std::fmt::Display for Pointer {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "graph={}&", self.graph)?;
		write!(f, "index={}&kind={}", self.index, self.kind)?;
		Ok(())
	}
}

impl std::str::FromStr for Pointer {
	type Err = tg::Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let value = serde_qs::from_str::<BTreeMap<String, String>>(s)
			.map_err(|_| tg::error!("failed to deserialize edge"))?;
		let graph = value
			.get("graph")
			.ok_or_else(|| tg::error!("missing graph"))?
			.parse()?;
		let index = value
			.get("index")
			.ok_or_else(|| tg::error!("missing index"))?
			.parse()
			.map_err(|_| tg::error!("expected a number"))?;
		let kind = value
			.get("kind")
			.ok_or_else(|| tg::error!("missing kind"))?
			.parse()
			.map_err(|error| tg::error!(!error, "invalid kind"))?;
		Ok(Self { graph, index, kind })
	}
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
enum PointerSerde {
	String(String),
	Object {
		graph: tg::graph::Id,
		index: usize,
		kind: tg::artifact::Kind,
	},
}

impl TryFrom<PointerSerde> for Pointer {
	type Error = tg::Error;

	fn try_from(value: PointerSerde) -> Result<Self, Self::Error> {
		match value {
			PointerSerde::String(string) => string.parse(),
			PointerSerde::Object { graph, index, kind } => Ok(Self { graph, index, kind }),
		}
	}
}

impl From<Pointer> for PointerSerde {
	fn from(value: Pointer) -> Self {
		Self::String(value.to_string())
	}
}
