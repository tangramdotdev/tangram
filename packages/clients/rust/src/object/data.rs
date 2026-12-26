use {super::Kind, crate::prelude::*, bytes::Bytes, std::collections::BTreeSet};

#[cfg(test)]
mod tests;

#[derive(
	Clone,
	Debug,
	derive_more::From,
	derive_more::IsVariant,
	derive_more::TryInto,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Object {
	Blob(tg::blob::Data),
	Directory(tg::directory::Data),
	File(tg::file::Data),
	Symlink(tg::symlink::Data),
	Graph(tg::graph::Data),
	Command(tg::command::Data),
	Error(tg::error::Data),
}

pub(crate) fn serialize<T: tangram_serialize::Serialize>(value: &T) -> tg::Result<Bytes> {
	let mut bytes = vec![0];
	tangram_serialize::to_writer(&mut bytes, value)
		.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
	Ok(bytes.into())
}

pub(crate) fn serialize_json<T: deser::Serialize>(value: &T) -> tg::Result<Bytes> {
	let bytes = tangram_util::json::to_vec(value)
		.map_err(|error| tg::error!(!error, "failed to serialize the data"))?;
	Ok(bytes.into())
}

pub(crate) fn deserialize<'a, T>(bytes: impl Into<tg::bytes::Cow<'a>>) -> tg::Result<T>
where
	T: deser::de::DeserializeOwned + for<'de> tangram_serialize::Deserialize<'de>,
{
	let bytes = bytes.into();
	let bytes = bytes.as_ref();
	match bytes {
		[] => Err(tg::error!("missing format byte")),
		[0, data @ ..] => tangram_serialize::from_slice(data)
			.map_err(|error| tg::error!(!error, "failed to deserialize the data")),
		[b'{', ..] => deser_json::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the data")),
		_ => Err(tg::error!("invalid format")),
	}
}

impl Object {
	#[must_use]
	pub fn kind(&self) -> Kind {
		match self {
			Self::Blob(_) => Kind::Blob,
			Self::Directory(_) => Kind::Directory,
			Self::File(_) => Kind::File,
			Self::Symlink(_) => Kind::Symlink,
			Self::Graph(_) => Kind::Graph,
			Self::Command(_) => Kind::Command,
			Self::Error(_) => Kind::Error,
		}
	}

	pub fn serialize(&self) -> tg::Result<Bytes> {
		match self {
			Self::Blob(data) => Ok(data.serialize()?),
			Self::Directory(data) => Ok(data.serialize()?),
			Self::File(data) => Ok(data.serialize()?),
			Self::Symlink(data) => Ok(data.serialize()?),
			Self::Graph(data) => Ok(data.serialize()?),
			Self::Command(data) => Ok(data.serialize()?),
			Self::Error(data) => Ok(data.serialize()?),
		}
	}

	pub fn deserialize<'a>(kind: Kind, bytes: impl Into<tg::bytes::Cow<'a>>) -> tg::Result<Self> {
		match kind {
			Kind::Blob => Ok(Self::Blob(tg::blob::Data::deserialize(bytes)?)),
			Kind::Directory => Ok(Self::Directory(tg::directory::Data::deserialize(bytes)?)),
			Kind::File => Ok(Self::File(tg::file::Data::deserialize(bytes)?)),
			Kind::Symlink => Ok(Self::Symlink(tg::symlink::Data::deserialize(bytes)?)),
			Kind::Graph => Ok(Self::Graph(tg::graph::Data::deserialize(bytes)?)),
			Kind::Command => Ok(Self::Command(tg::command::Data::deserialize(bytes)?)),
			Kind::Error => Ok(Self::Error(tg::error::Data::deserialize(bytes)?)),
		}
	}

	/// Raw object bytes must already use canonical dependency keys because their ID is fixed.
	pub fn check_dependency_keys(&self) -> tg::Result<()> {
		let check = |file: &tg::graph::data::File| {
			if file
				.dependencies
				.keys()
				.any(|reference| !reference.options().ancestors.is_empty())
			{
				return Err(tg::error!(
					"a stored dependency key cannot contain ancestors"
				));
			}
			Ok(())
		};
		match self {
			Self::File(tg::file::Data::Node(file)) => check(file)?,
			Self::Graph(tg::graph::Data::Leaf(leaf)) => {
				for node in &leaf.nodes {
					if let tg::graph::data::Node::File(file) = node {
						check(file)?;
					}
				}
			},
			_ => (),
		}
		Ok(())
	}

	/// Check that the object's serialized size and its number of unique children are within the limits.
	pub fn check_limits(&self, size: usize) -> tg::Result<()> {
		let mut children = BTreeSet::new();
		self.children(&mut children);
		tg::object::check_limits(size, children.len())
	}

	pub fn children(&self, children: &mut BTreeSet<tg::object::Id>) {
		match self {
			Self::Blob(blob) => blob.children(children),
			Self::Directory(directory) => directory.children(children),
			Self::File(file) => file.children(children),
			Self::Symlink(symlink) => symlink.children(children),
			Self::Graph(graph) => graph.children(children),
			Self::Command(command) => command.children(children),
			Self::Error(error) => error.children(children),
		}
	}

	pub fn without_location(self) -> tg::Result<Self> {
		Ok(match self {
			Self::Command(command) => Self::Command(command.without_location()),
			Self::Error(error) => Self::Error(error.without_location()),
			Self::File(file) => Self::File(file.without_location()?),
			Self::Graph(graph) => Self::Graph(graph.without_location()?),
			value @ (Self::Blob(_) | Self::Directory(_) | Self::Symlink(_)) => value,
		})
	}
}
