use {
	crate::prelude::*,
	serde_with::{DisplayFromStr, PickFirst, serde_as},
	std::path::PathBuf,
	tangram_uri::Uri,
	tangram_util::serde::is_false,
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
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[tangram_serialize(display, from_str)]
pub struct Reference {
	node: Node,
	options: Options,
	export: Option<String>,
}

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::From,
	derive_more::IsVariant,
	derive_more::TryInto,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Node {
	Id(tg::Id),
	Path(PathBuf),
	Pointer(tg::graph::data::Pointer),
	Specifier(tg::specifier::Pattern),
}

#[serde_as]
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
)]
pub struct Options {
	/// The path from the root to the starting object, excluding that object.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub ancestors: Vec<tg::Id>,

	#[deser(as = deser::adapters::PickFirst<(_, deser::adapters::DisplayFromStr)>)]
	#[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	pub follow: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::object::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub name: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub source: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub store: Option<tg::artifact::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tag: Option<tg::Specifier>,
}

impl Reference {
	#[must_use]
	pub fn without_ancestors(mut self) -> Self {
		self.options.ancestors.clear();
		self
	}

	#[must_use]
	pub fn new(node: Node, options: Options, export: Option<String>) -> Self {
		Self {
			node,
			options,
			export,
		}
	}

	#[must_use]
	pub fn with_node(node: Node) -> Self {
		Self {
			node,
			options: Options::default(),
			export: None,
		}
	}

	#[must_use]
	pub fn with_node_and_options(node: Node, options: Options) -> Self {
		Self {
			node,
			options,
			export: None,
		}
	}

	#[must_use]
	pub fn with_object(object: tg::object::Id) -> Self {
		Self::with_node(Node::Id(object.into()))
	}

	#[must_use]
	pub fn with_pointer(pointer: tg::graph::data::Pointer) -> Self {
		Self::with_node(Node::Pointer(pointer))
	}

	#[must_use]
	pub fn with_path(path: PathBuf) -> Self {
		Self::with_node(Node::Path(path))
	}

	#[must_use]
	pub fn with_process(process: tg::process::Id) -> Self {
		Self::with_node(Node::Id(process.into()))
	}

	#[must_use]
	pub fn with_specifier(specifier: tg::specifier::Pattern) -> Self {
		Self::with_node(Node::Specifier(specifier))
	}

	#[must_use]
	pub fn node(&self) -> &Node {
		&self.node
	}

	#[must_use]
	pub fn options(&self) -> &Options {
		&self.options
	}

	#[must_use]
	pub fn export(&self) -> Option<&str> {
		self.export.as_deref()
	}

	pub fn set_node(&mut self, node: Node) {
		self.node = node;
	}

	pub fn set_options(&mut self, options: Options) {
		self.options = options;
	}

	pub fn with_uri(uri: &Uri) -> tg::Result<Self> {
		let path = uri.path();
		let node = path
			.parse()
			.map_err(|error| tg::error!(!error, "failed to parse the reference node"))?;
		let options = uri
			.query_raw()
			.map(deser_urlencoded::from_str::<Options>)
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to deserialize the query params"))?
			.unwrap_or_default();
		let export = uri.fragment().map(ToOwned::to_owned);
		Ok(Self {
			node,
			options,
			export,
		})
	}

	#[must_use]
	pub fn to_uri(&self) -> Uri {
		let path = self.node.to_string();
		let mut builder = if matches!(self.node, Node::Path(_)) {
			Uri::builder().path(&path.replace('%', "%25"))
		} else {
			Uri::builder().path_raw(&path)
		};
		if self.options != Options::default() {
			builder = builder
				.query_params_unbounded(&self.options)
				.map_err(|error| tg::error!(!error, "failed to serialize the query params"))
				.unwrap();
		}
		if let Some(export) = &self.export {
			builder = builder.fragment(export);
		}
		builder.build().unwrap()
	}

	#[must_use]
	pub fn is_solvable(&self) -> bool {
		self.node().is_specifier()
	}
}

impl std::fmt::Display for Reference {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}", self.to_uri())
	}
}

impl std::str::FromStr for Reference {
	type Err = tg::Error;

	fn from_str(value: &str) -> tg::Result<Self, Self::Err> {
		let uri = Uri::parse(value).map_err(|error| tg::error!(!error, "invalid uri"))?;
		let reference = Self::with_uri(&uri)?;
		Ok(reference)
	}
}

impl std::fmt::Display for Node {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Node::Id(id) => {
				write!(f, "{id}")?;
			},
			Node::Path(path) => {
				if path
					.components()
					.next()
					.is_some_and(|component| matches!(component, std::path::Component::Normal(_)))
				{
					write!(f, "./")?;
				}
				write!(f, "{}", path.display())?;
			},
			Node::Pointer(pointer) => {
				write!(
					f,
					"{}",
					tg::graph::data::Edge::<tg::object::Id>::Pointer(pointer.clone())
				)?;
			},
			Node::Specifier(specifier) => {
				write!(f, "{specifier}")?;
			},
		}
		Ok(())
	}
}

impl std::str::FromStr for Node {
	type Err = tg::Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		if let Ok(id) = s.parse() {
			return Ok(Self::Id(id));
		}
		if matches!(s, "." | "..")
			|| s.starts_with("./")
			|| s.starts_with("../")
			|| s.starts_with('/')
		{
			let path = s.trim_prefix("./").into();
			return Ok(Self::Path(path));
		}
		if let Ok(pointer) = s.parse::<tg::graph::data::Edge<tg::object::Id>>()
			&& let tg::graph::data::Edge::Pointer(pointer) = pointer
		{
			return Ok(Self::Pointer(pointer));
		}
		if let Ok(specifier) = s.parse() {
			return Ok(Self::Specifier(specifier));
		}
		Err(tg::error!(%s, "invalid node"))
	}
}

impl From<Options> for tg::referent::Options {
	fn from(options: Options) -> Self {
		Self {
			ancestors: options.ancestors,
			id: options.id,
			location: None,
			name: options.name,
			path: options.path,
			store: options.store,
			tag: options.tag,
		}
	}
}

impl From<tg::referent::Options> for Options {
	fn from(options: tg::referent::Options) -> Self {
		Self {
			ancestors: options.ancestors,
			follow: false,
			get: None,
			id: options.id,
			location: options.location.map(Into::into),
			name: options.name,
			path: options.path,
			source: None,
			store: options.store,
			tag: options.tag,
		}
	}
}

#[cfg(test)]
mod tests {
	use {
		crate::prelude::*,
		insta::assert_snapshot,
		std::path::{Path, PathBuf},
	};

	// References built from an object id, a path, and a tag each render to the expected uri string.
	#[test]
	fn test() {
		let id = "dir_010000000000000000000000000000000000000000000000000000"
			.parse()
			.unwrap();
		let reference = tg::Reference::with_object(id).to_string();
		assert_snapshot!(reference, @"dir_010000000000000000000000000000000000000000000000000000");

		let path = PathBuf::from("/foo/bar/../baz");
		let reference = tg::Reference::with_path(path).to_string();
		assert_snapshot!(reference, @"/foo/bar/../baz");

		let specifier = "std/<0.0.1".parse().unwrap();
		let reference = tg::Reference::with_specifier(specifier).to_string();
		assert_snapshot!(reference, @"std/<0.0.1");
	}

	// Reference query parameters are parsed into the corresponding options fields.
	#[test]
	fn options() {
		let reference = "dir_010000000000000000000000000000000000000000000000000000?follow=true&id=dir_010200000000000000000000000000000000000000000000000000&name=main&path=lib/main.tg.ts&tag=foo&get=src/util.tg.ts"
			.parse::<tg::Reference>()
			.unwrap();
		assert!(reference.options().follow);
		assert_eq!(
			reference.options().id.as_ref().unwrap().to_string(),
			"dir_010200000000000000000000000000000000000000000000000000"
		);
		assert_eq!(reference.options().name.as_deref(), Some("main"));
		assert_eq!(
			reference.options().path.as_deref(),
			Some(Path::new("lib/main.tg.ts"))
		);
		assert_eq!(reference.options().tag.as_ref().unwrap().to_string(), "foo");
		assert_eq!(
			reference.options().get.as_deref(),
			Some(Path::new("src/util.tg.ts"))
		);
	}

	#[test]
	fn get_and_resolve_preserve_reference_options() {
		let query = "follow=true&get=src&name=main&path=lib&source=source&tag=foo";
		let options = tangram_http::request::query::<tg::reference::Options>(query).unwrap();
		let get = tangram_http::request::query::<tg::get::Arg>(query).unwrap();
		let resolve = tangram_http::request::query::<tg::resolve::Arg>(query).unwrap();
		assert_eq!(get.resolve.options, options);
		assert_eq!(resolve.options, options);
		let expected = deser_json::to_string(&options).unwrap();
		assert_eq!(deser_json::to_string(&get).unwrap(), expected);
		assert_eq!(deser_json::to_string(&resolve).unwrap(), expected);
	}

	// Only dot, dot-dot, ./, ../, and / prefixes parse as paths, while other dot-prefixed strings parse as specifiers and round-trip.
	#[test]
	fn paths_and_dot_prefixed_specifiers() {
		for (input, expected_path, expected_display) in [
			(".", ".", "."),
			("..", "..", ".."),
			("./foo", "foo", "./foo"),
			("./.team", ".team", "./.team"),
			("./..foo", "..foo", "./..foo"),
			("../foo", "../foo", "../foo"),
			("../.team", "../.team", "../.team"),
			("/foo", "/foo", "/foo"),
			("/.team", "/.team", "/.team"),
		] {
			let reference = input.parse::<tg::Reference>().unwrap();
			assert_eq!(
				reference.node(),
				&tg::reference::Node::Path(PathBuf::from(expected_path)),
				"{input}",
			);
			let rendered = reference.to_string();
			assert_eq!(rendered, expected_display, "{input}");
			assert_eq!(
				rendered.parse::<tg::Reference>().unwrap(),
				reference,
				"{input}",
			);
		}

		for input in [
			".team",
			".team/member",
			".localized",
			".Spotlight-V100",
			"._dir_010000000000000000000000000000000000000000000000000000",
			"..foo",
			".team/*",
		] {
			let reference = input.parse::<tg::Reference>().unwrap();
			assert_eq!(
				reference.node(),
				&tg::reference::Node::Specifier(input.parse().unwrap()),
				"{input}",
			);
			let rendered = reference.to_string();
			assert_eq!(rendered, input, "{input}");
			assert_eq!(
				rendered.parse::<tg::Reference>().unwrap(),
				reference,
				"{input}",
			);
		}

		for input in [".foo+bar", ".foo bar", ".*", ".team/"] {
			assert!(input.parse::<tg::Reference>().is_err(), "{input}");
		}
	}
}
