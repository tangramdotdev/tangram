use {
	super::Kind,
	crate::prelude::*,
	std::{collections::BTreeSet, path::PathBuf},
	tangram_uri::Uri,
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
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Module {
	#[tangram_serialize(id = 0)]
	pub kind: Kind,

	#[tangram_serialize(id = 1)]
	pub referent: tg::Referent<Source>,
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
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[tangram_serialize(display, from_str)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Source {
	Edge(tg::graph::data::Edge<tg::object::Id>),
	Path(PathBuf),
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
pub struct Location {
	#[tangram_serialize(id = 0)]
	pub module: tg::module::Data,

	#[tangram_serialize(id = 1)]
	pub range: tg::Range,
}

#[derive(deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize)]
struct Query {
	kind: Kind,
}

impl Module {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		if let Source::Edge(edge) = &self.referent.node {
			edge.children(children);
		}
	}

	#[must_use]
	pub fn without_location(mut self) -> Self {
		self.referent.options.ancestors.clear();
		self.referent.options.clear_location();

		self
	}
}

impl Module {
	#[must_use]
	pub fn has_same_identity(&self, other: &Self) -> bool {
		// Compare identity fields without cloning either module.
		let tg::referent::Options {
			ancestors: _,
			id,
			location,
			name,
			path,
			store,
			tag,
		} = &self.referent.options;
		let options = &other.referent.options;
		self.kind == other.kind
			&& self.referent.node == other.referent.node
			&& *id == options.id
			&& *location == options.location
			&& *name == options.name
			&& *path == options.path
			&& *store == options.store
			&& *tag == options.tag
	}

	#[must_use]
	pub fn to_uri(&self) -> Uri {
		let referent = self.referent.to_uri();
		let mut builder = Uri::builder().path_raw(referent.path_raw());
		let mut query = referent.query_raw().unwrap_or_default().to_owned();
		if !query.is_empty() {
			query.push('&');
		}
		let kind = tangram_uri::query::to_string(&Query { kind: self.kind }).unwrap();
		query.push_str(&kind);
		builder = builder.query_raw(&query);
		builder.build().unwrap()
	}

	pub fn with_uri(uri: &Uri) -> tg::Result<Self> {
		let source = uri
			.path()
			.parse()
			.map_err(|_| tg::error!("failed to parse the source"))?;
		let query = uri
			.query_raw()
			.ok_or_else(|| tg::error!("expected the query to be set"))?;
		let options = deser_urlencoded::from_str(query)
			.map_err(|error| tg::error!(!error, "failed to deserialize the referent options"))?;
		let Query { kind } = deser_urlencoded::from_str(query)
			.map_err(|error| tg::error!(!error, "failed to deserialize the module options"))?;
		Ok(Self {
			kind,
			referent: tg::Referent {
				node: source,
				options,
			},
		})
	}
}

impl std::fmt::Display for Module {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}", self.to_uri())
	}
}

impl std::str::FromStr for Module {
	type Err = tg::Error;

	fn from_str(value: &str) -> tg::Result<Self, Self::Err> {
		let uri = Uri::parse(value).map_err(|error| tg::error!(!error, "invalid uri"))?;
		let reference = Self::with_uri(&uri)?;
		Ok(reference)
	}
}

impl std::fmt::Display for Source {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Edge(edge) => {
				write!(f, "{edge}")?;
			},
			Self::Path(path) => {
				if path
					.components()
					.next()
					.is_some_and(|component| matches!(component, std::path::Component::Normal(_)))
				{
					write!(f, "./")?;
				}
				write!(f, "{}", path.display())?;
			},
		}
		Ok(())
	}
}

impl std::str::FromStr for Source {
	type Err = tg::Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		if s.starts_with('.') || s.starts_with('/') {
			Ok(Self::Path(s.trim_prefix("./").into()))
		} else {
			Ok(Self::Edge(s.parse().map_err(|error| {
				tg::error!(!error, "failed to parse the module edge")
			})?))
		}
	}
}

impl Location {
	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		self.module.children(children);
	}

	#[must_use]
	pub fn without_location(mut self) -> Self {
		self.module = self.module.without_location();

		self
	}
}

impl std::fmt::Display for Location {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}", self.module)?;
		let start_line = self.range.start.line + 1;
		let start_character = self.range.start.character + 1;
		let end_line = self.range.end.line + 1;
		let end_character = self.range.end.character + 1;
		write!(
			f,
			":{start_line}:{start_character}-{end_line}:{end_character}"
		)?;
		Ok(())
	}
}
