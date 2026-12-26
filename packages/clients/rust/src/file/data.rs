use {crate::tg, bytes::Bytes, std::collections::BTreeSet};

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(untagged)]
pub enum File {
	#[tangram_serialize(id = 0)]
	Pointer(tg::graph::data::Pointer),

	#[tangram_serialize(id = 1)]
	Node(Node),
}

pub type Node = tg::graph::data::File;

impl File {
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

	pub fn without_location(self) -> tg::Result<Self> {
		Ok(match self {
			Self::Node(node) => Self::Node(node.without_location()?),
			Self::Pointer(pointer) => Self::Pointer(pointer),
		})
	}
}
