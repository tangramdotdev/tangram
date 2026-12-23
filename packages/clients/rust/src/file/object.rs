use {super::Data, crate::prelude::*};

#[derive(Clone, Debug)]
pub struct Dependency(pub tg::Referent<Option<tg::Object>>);

#[derive(Clone, Debug)]
pub enum File {
	Pointer(tg::graph::Pointer),
	Node(Node),
}

pub type Node = tg::graph::File;

impl Dependency {
	#[must_use]
	pub fn into_named_object(self, parent: &tg::Name) -> Option<tg::Named<tg::Object>> {
		let node = self.0.node?;
		let options = self.0.options;
		if !options.ancestors.is_empty() && node.state().ancestor().is_none() {
			node.state()
				.set_ancestor(tg::object::Ancestor::from_ids(&options.ancestors));
		}
		let mut name = tg::Name::from(options);
		name.inherit(parent);
		Some(tg::Named::new(node, name))
	}
}

impl File {
	#[must_use]
	pub fn with_pointer(pointer: tg::graph::Pointer) -> Self {
		Self::Pointer(pointer)
	}

	#[must_use]
	pub fn to_data(&self) -> Data {
		match self {
			Self::Pointer(pointer) => Data::Pointer(pointer.to_data()),
			Self::Node(node) => Data::Node(node.to_data()),
		}
	}

	pub fn try_from_data(data: Data) -> tg::Result<Self> {
		match data {
			Data::Pointer(data) => {
				let pointer = tg::graph::Pointer::try_from_data(data)?;
				Ok(Self::Pointer(pointer))
			},
			Data::Node(data) => {
				let node = tg::graph::File::try_from_data(data)?;
				Ok(Self::Node(node))
			},
		}
	}

	#[must_use]
	pub fn children(&self) -> Vec<tg::Object> {
		match self {
			Self::Pointer(pointer) => pointer.children(),
			Self::Node(node) => node.children(),
		}
	}
}

#[cfg(test)]
mod tests {
	use {super::Dependency, crate::prelude::*, std::path::Path};

	#[test]
	fn named_dependency_keeps_the_path_and_object_ancestors() {
		let root = tg::Id::from(tg::directory::Id::new(b"root"));
		let parent = tg::Name {
			path: Some("pkg/tangram.ts".into()),
			..Default::default()
		};
		let options = tg::referent::Options {
			ancestors: vec![root.clone()],
			path: Some("child.ts".into()),
			..Default::default()
		};
		let child = tg::Object::with_id(tg::file::Id::new(b"child").into());
		let dependency = Dependency(tg::Referent::new(Some(child), options));
		let named = dependency.into_named_object(&parent).unwrap();
		assert_eq!(named.name.path.as_deref(), Some(Path::new("pkg/child.ts")));
		assert_eq!(named.node.state().ancestors(), [root]);
	}
}
