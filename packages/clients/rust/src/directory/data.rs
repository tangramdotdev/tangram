use {crate::prelude::*, bytes::Bytes, std::collections::BTreeSet};

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(untagged)]
pub enum Directory {
	#[tangram_serialize(id = 0)]
	Pointer(tg::graph::data::Pointer),

	#[tangram_serialize(id = 1)]
	Node(Node),
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(remote = "Directory", untagged)]
pub(crate) enum DirectoryArg {
	Pointer(tg::graph::data::Pointer),
	Node(#[serde_as(deserialize_as = "crate::graph::data::DirectoryArg")] Node),
}

crate::request::deserialize_as!(DirectoryArg, Directory);

pub type Node = tg::graph::data::Directory;

impl Directory {
	#[must_use]
	pub fn with_pointer(pointer: tg::graph::data::Pointer) -> Self {
		Self::Pointer(pointer)
	}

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
			Self::Pointer(pointer) => pointer.children(children),
			Self::Node(node) => node.children(children),
		}
	}
}
