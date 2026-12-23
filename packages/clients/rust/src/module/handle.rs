use {
	super::{Data, Kind},
	crate::prelude::*,
	std::path::PathBuf,
};

#[derive(Clone, Debug)]
pub struct Module {
	pub kind: Kind,
	pub referent: tg::Referent<Source>,
}

#[derive(
	Clone,
	Debug,
	derive_more::From,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Source {
	Edge(tg::graph::Edge<tg::Object>),
	Path(PathBuf),
}

#[derive(Clone, Debug)]
pub struct Location {
	pub module: tg::Module,
	pub range: tg::Range,
}

impl Module {
	#[must_use]
	pub fn children(&self) -> Vec<tg::object::Handle> {
		match &self.referent.node {
			Source::Edge(edge) => edge.children(),
			Source::Path(_) => vec![],
		}
	}

	#[must_use]
	pub fn to_data(&self) -> Data {
		let kind = self.kind;
		let mut referent = self.referent.clone().map(|source| match source {
			Source::Edge(edge) => tg::module::data::Source::Edge(edge.to_data()),
			Source::Path(path) => tg::module::data::Source::Path(path),
		});
		if let Some(child) = self.children().first()
			&& let Some(ancestor) = child.state().ancestor()
		{
			referent.options.ancestors = ancestor.ids();
		}
		tg::module::Data { kind, referent }
	}

	pub fn try_from_data(data: Data) -> tg::Result<Self> {
		let ancestor = tg::object::Ancestor::from_ids(&data.referent.options.ancestors);
		let kind = data.kind;
		let referent = data.referent.try_map(|source| {
			let source = match source {
				tg::module::data::Source::Edge(edge) => {
					let edge = tg::graph::Edge::try_from_data_with_ancestor(edge, ancestor)?;
					tg::module::Source::Edge(edge)
				},
				tg::module::data::Source::Path(path) => tg::module::Source::Path(path),
			};
			Ok::<_, tg::Error>(source)
		})?;
		let module = Self { kind, referent };
		Ok(module)
	}
}

impl TryFrom<tg::module::Data> for Module {
	type Error = tg::Error;

	fn try_from(value: tg::module::Data) -> Result<Self, Self::Error> {
		Self::try_from_data(value)
	}
}

impl std::fmt::Display for Module {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let mut printer = tg::value::print::Printer::new(f, tg::value::print::Options::default());
		printer.module(self)?;
		Ok(())
	}
}

impl Location {
	#[must_use]
	pub fn children(&self) -> Vec<tg::Object> {
		self.module.children()
	}

	#[must_use]
	pub fn to_data(&self) -> tg::module::data::Location {
		let module = self.module.to_data();
		let range = self.range;
		tg::module::data::Location { module, range }
	}

	pub fn try_from_data(data: tg::module::data::Location) -> tg::Result<Self> {
		let module = data.module.try_into()?;
		let range = data.range;
		Ok(Self { module, range })
	}
}

impl TryFrom<tg::module::data::Location> for Location {
	type Error = tg::Error;

	fn try_from(value: tg::module::data::Location) -> Result<Self, Self::Error> {
		Self::try_from_data(value)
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

#[cfg(test)]
mod tests {
	use crate::prelude::*;

	#[test]
	fn preserve_literal_path_characters() {
		let path = "a%20?b#c.ts";
		let encoded = "./a%2520%3Fb%23c.ts";
		let source = tg::module::data::Source::Path(path.into());
		let module = tg::module::Data {
			kind: tg::module::Kind::TypeScript,
			referent: tg::Referent::with_node(source),
		};
		assert_eq!(module.referent.to_string(), encoded);
		assert_eq!(
			module.to_string().parse::<tg::module::Data>().unwrap(),
			module
		);
		let json = serde_json::to_string(&module).unwrap();
		assert_eq!(
			serde_json::from_str::<tg::module::Data>(&json).unwrap(),
			module
		);
		let reference = tg::Reference::with_node(tg::reference::Node::Path(path.into()));
		assert_eq!(reference.to_string(), encoded);
		assert_eq!(encoded.parse::<tg::Reference>().unwrap(), reference);
	}

	#[test]
	fn preserve_ancestors_outside_module_identity() {
		let root = tg::directory::Id::new(b"root");
		let ancestors = vec![root.into()];
		let file = tg::file::Id::new(b"file");
		let object = tg::Object::with_id_and_ancestors(file.into(), &ancestors);
		let source = tg::module::Source::Edge(tg::graph::Edge::Object(object));
		let module = tg::Module {
			kind: tg::module::Kind::TypeScript,
			referent: tg::Referent::with_node(source),
		};
		let data = module.to_data();
		let json = serde_json::to_value(&data).unwrap();
		assert!(json["referent"].is_string());
		let parsed: tg::module::Data = serde_json::from_value(json).unwrap();
		let handle = tg::Module::try_from_data(parsed).unwrap();
		assert_eq!(handle.children()[0].state().ancestors(), ancestors);
		let stored = data.clone().without_location();
		assert_eq!(
			stored.referent.options.ancestors,
			Vec::<tg::object::Id>::new()
		);
		assert!(stored.has_same_identity(&data));
	}
}
