use {super::Kind, crate::prelude::*, bytes::Bytes};

/// An artifact ID.
#[derive(
	Clone,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Debug,
	derive_more::Display,
	derive_more::From,
	derive_more::IsVariant,
	derive_more::TryInto,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(deserialize_as = deser::adapters::TryFromInto<tg::Id>, serialize_as = deser::adapters::FromInto<tg::Id>)]
#[serde(into = "tg::Id", try_from = "tg::Id")]
#[tangram_serialize(into = "tg::Id", try_from = "tg::Id")]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Id {
	#[debug(r#"tg::artifact::Id("{_0}")"#)]
	#[display("{_0}")]
	Directory(tg::directory::Id),
	#[debug(r#"tg::artifact::Id("{_0}")"#)]
	#[display("{_0}")]
	File(tg::file::Id),
	#[debug(r#"tg::artifact::Id("{_0}")"#)]
	#[display("{_0}")]
	Symlink(tg::symlink::Id),
}

impl tg::artifact::Id {
	pub fn new(kind: Kind, bytes: &Bytes) -> Self {
		match kind {
			Kind::Directory => tg::directory::Id::new(bytes).into(),
			Kind::File => tg::file::Id::new(bytes).into(),
			Kind::Symlink => tg::symlink::Id::new(bytes).into(),
		}
	}

	#[must_use]
	pub fn kind(&self) -> Kind {
		match self {
			Self::Directory(_) => Kind::Directory,
			Self::File(_) => Kind::File,
			Self::Symlink(_) => Kind::Symlink,
		}
	}

	pub fn from_slice(bytes: &[u8]) -> tg::Result<Self> {
		tg::Id::from_reader(bytes)?.try_into()
	}
}

impl std::ops::Deref for tg::artifact::Id {
	type Target = tg::Id;

	fn deref(&self) -> &Self::Target {
		match self {
			Self::Directory(id) => id,
			Self::File(id) => id,
			Self::Symlink(id) => id,
		}
	}
}

impl std::str::FromStr for tg::artifact::Id {
	type Err = tg::Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		tg::Id::from_str(s)?.try_into()
	}
}

impl TryFrom<String> for tg::artifact::Id {
	type Error = tg::Error;

	fn try_from(value: String) -> tg::Result<Self> {
		value.parse()
	}
}

impl From<tg::artifact::Id> for tg::Id {
	fn from(value: tg::artifact::Id) -> Self {
		match value {
			tg::artifact::Id::Directory(id) => id.into(),
			tg::artifact::Id::File(id) => id.into(),
			tg::artifact::Id::Symlink(id) => id.into(),
		}
	}
}

impl TryFrom<tg::Id> for tg::artifact::Id {
	type Error = tg::Error;

	fn try_from(value: tg::Id) -> tg::Result<Self, Self::Error> {
		match value.kind() {
			tg::id::Kind::Directory => Ok(Self::Directory(value.try_into()?)),
			tg::id::Kind::File => Ok(Self::File(value.try_into()?)),
			tg::id::Kind::Symlink => Ok(Self::Symlink(value.try_into()?)),
			kind => Err(tg::error!(%kind, %value, "expected an artifact ID")),
		}
	}
}

impl From<tg::artifact::Id> for tg::object::Id {
	fn from(value: tg::artifact::Id) -> Self {
		match value {
			tg::artifact::Id::Directory(id) => id.into(),
			tg::artifact::Id::File(id) => id.into(),
			tg::artifact::Id::Symlink(id) => id.into(),
		}
	}
}

impl TryFrom<tg::object::Id> for tg::artifact::Id {
	type Error = tg::Error;

	fn try_from(value: tg::object::Id) -> tg::Result<Self, Self::Error> {
		match value {
			tg::object::Id::Directory(value) => Ok(value.into()),
			tg::object::Id::File(value) => Ok(value.into()),
			tg::object::Id::Symlink(value) => Ok(value.into()),
			value => Err(tg::error!(%value, "expected an artifact ID")),
		}
	}
}

impl TryFrom<Vec<u8>> for tg::artifact::Id {
	type Error = tg::Error;

	fn try_from(value: Vec<u8>) -> tg::Result<Self> {
		Self::from_slice(&value)
	}
}
