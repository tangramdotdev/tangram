use {crate::prelude::*, bytes::Bytes, std::collections::BTreeSet};

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(untagged)]
pub enum Directory {
	#[tangram_serialize(id = 0)]
	Pointer(tg::graph::data::Pointer),

	#[tangram_serialize(id = 1)]
	Node(Node),
}

pub type Node = tg::graph::data::Directory;

impl Directory {
	#[must_use]
	pub fn with_pointer(pointer: tg::graph::data::Pointer) -> Self {
		Self::Pointer(pointer)
	}

	pub fn serialize(&self) -> tg::Result<Bytes> {
		tg::object::data::serialize(self)
	}

	pub fn serialize_json(&self) -> tg::Result<Bytes> {
		tg::object::data::serialize_json(self)
	}

	pub fn deserialize<'a>(bytes: impl Into<tg::bytes::Cow<'a>>) -> tg::Result<Self> {
		tg::object::data::deserialize(bytes)
	}

	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		match self {
			Self::Pointer(pointer) => pointer.children(children),
			Self::Node(node) => node.children(children),
		}
	}
}
