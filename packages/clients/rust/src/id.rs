use {
	crate::prelude::*,
	byteorder::{ByteOrder as _, ReadBytesExt as _, WriteBytesExt as _},
	bytes::Bytes,
};

/// An ID.
#[derive(
	Clone,
	Eq,
	Ord,
	PartialEq,
	PartialOrd,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
pub struct Id {
	pub kind: Kind,
	pub body: Body,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum Kind {
	Blob,
	Directory,
	File,
	Symlink,
	Graph,
	Command,
	Error,
	Sandbox,
	Process,
	User,
	Group,
	Indexer,
	Organization,
	Tag,
	Token,
	Runner,
	Scheduler,
	Sync,
	Remote,
	Grant,
	Secret,
	Watch,
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Body {
	UuidV7([u8; 16]),
	Blake3([u8; 32]),
}

pub const ENCODING: data_encoding::Encoding = data_encoding_macro::new_encoding! {
	symbols: "0123456789abcdefghjkmnpqrstvwxyz",
};

impl Id {
	#[must_use]
	pub fn new(kind: Kind, body: Body) -> Self {
		Self { kind, body }
	}

	#[must_use]
	pub fn new_uuidv7(kind: Kind) -> Self {
		let uuid = uuid::Uuid::now_v7();
		let body = Body::UuidV7(uuid.into_bytes());
		Self { kind, body }
	}

	#[must_use]
	pub fn new_blake3(kind: Kind, bytes: &[u8]) -> Self {
		let hash = blake3::hash(bytes);
		let body = Body::Blake3(*hash.as_bytes());
		Self { kind, body }
	}

	#[must_use]
	pub fn kind(&self) -> Kind {
		self.kind
	}

	#[must_use]
	pub fn try_parse_prefix(value: &str) -> Option<(Self, &str)> {
		if value.as_bytes().get(3) != Some(&b'_') {
			return None;
		}
		let length = match value.as_bytes().get(5) {
			Some(b'0') => 32,
			Some(b'1') => 58,
			_ => return None,
		};
		let (prefix, suffix) = value.split_at_checked(length)?;
		let id = prefix.parse().ok()?;
		Some((id, suffix))
	}

	#[must_use]
	pub fn to_bytes(&self) -> Bytes {
		let mut bytes = Vec::new();
		self.to_writer(&mut bytes).unwrap();
		bytes.into()
	}

	pub fn from_slice(bytes: &[u8]) -> tg::Result<Self> {
		Self::from_reader(bytes)
	}

	pub fn to_writer(&self, mut writer: impl std::io::Write) -> tg::Result<()> {
		writer
			.write_u8(0)
			.map_err(|error| tg::error!(!error, "failed to write the version"))?;

		writer
			.write_u8(0)
			.map_err(|error| tg::error!(!error, "failed to write the padding"))?;

		let kind = match self.kind {
			Kind::Blob => 0,
			Kind::Directory => 1,
			Kind::File => 2,
			Kind::Symlink => 3,
			Kind::Graph => 4,
			Kind::Command => 5,
			Kind::Error => 6,
			Kind::Sandbox => 7,
			Kind::Process => 8,
			Kind::User => 9,
			Kind::Group => 10,
			Kind::Indexer => 16,
			Kind::Sync => 17,
			Kind::Organization => 11,
			Kind::Tag => 12,
			Kind::Runner => 13,
			Kind::Scheduler => 14,
			Kind::Token => 15,
			Kind::Remote => 18,
			Kind::Grant => 19,
			Kind::Secret => 20,
			Kind::Watch => 21,
		};
		writer
			.write_u8(kind)
			.map_err(|error| tg::error!(!error, "failed to write the kind"))?;

		let algorithm = match self.body {
			Body::UuidV7(_) => 0,
			Body::Blake3(_) => 1,
		};
		writer
			.write_u8(algorithm)
			.map_err(|error| tg::error!(!error, "failed to write the algorithm"))?;

		let body = match &self.body {
			Body::UuidV7(body) => body.as_slice(),
			Body::Blake3(body) => body.as_slice(),
		};
		writer
			.write_all(body)
			.map_err(|error| tg::error!(!error, "failed to write the body"))?;

		Ok(())
	}

	pub fn from_reader(mut reader: impl std::io::Read) -> tg::Result<Self> {
		let version = reader
			.read_u8()
			.map_err(|error| tg::error!(!error, "failed to read the version"))?;

		if version != 0 {
			return Err(tg::error!(%version, "invalid version"));
		}

		let _padding = reader
			.read_u8()
			.map_err(|error| tg::error!(!error, "failed to read the padding"))?;

		let kind = reader
			.read_u8()
			.map_err(|error| tg::error!(!error, "failed to read the kind"))?;
		let kind = match kind {
			0 => Kind::Blob,
			1 => Kind::Directory,
			2 => Kind::File,
			3 => Kind::Symlink,
			4 => Kind::Graph,
			5 => Kind::Command,
			6 => Kind::Error,
			7 => Kind::Sandbox,
			8 => Kind::Process,
			9 => Kind::User,
			10 => Kind::Group,
			16 => Kind::Indexer,
			17 => Kind::Sync,
			11 => Kind::Organization,
			12 => Kind::Tag,
			13 => Kind::Runner,
			14 => Kind::Scheduler,
			15 => Kind::Token,
			18 => Kind::Remote,
			19 => Kind::Grant,
			20 => Kind::Secret,
			21 => Kind::Watch,
			_ => {
				return Err(tg::error!(%kind, "invalid kind"));
			},
		};

		let algorithm = reader
			.read_u8()
			.map_err(|error| tg::error!(!error, "failed to read the algorithm"))?;

		let body = match algorithm {
			0 => {
				let mut body = [0u8; 16];
				reader
					.read_exact(&mut body)
					.map_err(|error| tg::error!(!error, "failed to read the body"))?;
				Body::UuidV7(body)
			},
			1 => {
				let mut body = [0u8; 32];
				reader
					.read_exact(&mut body)
					.map_err(|error| tg::error!(!error, "failed to read the body"))?;
				Body::Blake3(body)
			},
			_ => {
				return Err(tg::error!(%algorithm, "invalid algorithm"));
			},
		};

		Ok(Self { kind, body })
	}

	#[must_use]
	pub fn body(&self) -> &Body {
		&self.body
	}
}

impl Kind {
	#[must_use]
	pub fn is_object(&self) -> bool {
		matches!(
			self,
			Self::Blob
				| Self::Directory
				| Self::File
				| Self::Symlink
				| Self::Graph
				| Self::Command
				| Self::Error
		)
	}
}

impl Body {
	#[must_use]
	pub fn as_slice(&self) -> &[u8] {
		match self {
			Self::UuidV7(s) => s.as_slice(),
			Self::Blake3(s) => s.as_slice(),
		}
	}
}

impl std::fmt::Debug for Id {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_tuple("Id").field(&self.to_string()).finish()
	}
}

impl std::fmt::Display for Id {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let kind = self.kind();
		let version = "0";
		let algorithm = match self.body {
			Body::UuidV7(_) => "0",
			Body::Blake3(_) => "1",
		};
		let body = match self.body {
			Body::UuidV7(body) => ENCODING.encode(&body),
			Body::Blake3(body) => ENCODING.encode(&body),
		};
		write!(f, "{kind}_{version}{algorithm}{body}")?;
		Ok(())
	}
}

impl std::str::FromStr for Id {
	type Err = tg::Error;

	fn from_str(id: &str) -> tg::Result<Self, Self::Err> {
		let kind = id
			.get(0..=2)
			.ok_or_else(|| tg::error!(%id, "invalid ID"))?
			.parse()
			.map_err(|error| tg::error!(!error, %id, "failed to parse the ID kind"))?;
		let version = id
			.chars()
			.nth(4)
			.ok_or_else(|| tg::error!(%id, "invalid ID"))?;
		if version != '0' {
			return Err(tg::error!(%version, "invalid version"));
		}
		let algorithm = id
			.chars()
			.nth(5)
			.ok_or_else(|| tg::error!(%id, "invalid ID"))?;
		let body = id.get(6..).ok_or_else(|| tg::error!(%id, "invalid ID"))?;
		let body = match algorithm {
			'0' => Body::UuidV7(
				ENCODING
					.decode(body.as_bytes())
					.map_err(|error| tg::error!(!error, "invalid body"))?
					.try_into()
					.ok()
					.ok_or_else(|| tg::error!("invalid body"))?,
			),
			'1' => Body::Blake3(
				ENCODING
					.decode(body.as_bytes())
					.map_err(|error| tg::error!(!error, "invalid body"))?
					.try_into()
					.ok()
					.ok_or_else(|| tg::error!("invalid body"))?,
			),
			_ => {
				return Err(tg::error!(%id, "invalid ID"));
			},
		};
		Ok(Self { kind, body })
	}
}

impl TryFrom<String> for Id {
	type Error = tg::Error;

	fn try_from(value: String) -> tg::Result<Self> {
		value.parse()
	}
}

impl std::fmt::Display for Kind {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let kind = match self {
			Self::Blob => "blb",
			Self::Directory => "dir",
			Self::File => "fil",
			Self::Symlink => "sym",
			Self::Graph => "gph",
			Self::Command => "cmd",
			Self::Error => "err",
			Self::Sandbox => "sbx",
			Self::Sync => "syn",
			Self::Process => "pcs",
			Self::User => "usr",
			Self::Group => "grp",
			Self::Indexer => "idx",
			Self::Organization => "org",
			Self::Tag => "tag",
			Self::Runner => "rnr",
			Self::Scheduler => "sch",
			Self::Token => "tok",
			Self::Remote => "rmt",
			Self::Grant => "grt",
			Self::Secret => "sec",
			Self::Watch => "wch",
		};
		write!(f, "{kind}")?;
		Ok(())
	}
}

impl std::str::FromStr for Kind {
	type Err = tg::Error;

	fn from_str(s: &str) -> tg::Result<Self, Self::Err> {
		Ok(match s {
			"blb" | "blob" => Self::Blob,
			"dir" | "directory" => Self::Directory,
			"fil" | "file" => Self::File,
			"sym" | "symlink" => Self::Symlink,
			"gph" | "graph" => Self::Graph,
			"cmd" | "command" => Self::Command,
			"err" | "error" => Self::Error,
			"sbx" | "sandbox" => Self::Sandbox,
			"syn" | "sync" => Self::Sync,
			"pcs" | "process" => Self::Process,
			"usr" | "user" => Self::User,
			"grp" | "group" => Self::Group,
			"idx" | "indexer" => Self::Indexer,
			"org" | "organization" => Self::Organization,
			"tag" => Self::Tag,
			"rnr" | "runner" => Self::Runner,
			"sch" | "scheduler" => Self::Scheduler,
			"tok" | "token" => Self::Token,
			"rmt" | "remote" => Self::Remote,
			"grt" | "grant" => Self::Grant,
			"sec" | "secret" => Self::Secret,
			"wch" | "watch" => Self::Watch,
			_ => {
				return Err(tg::error!(%s, "invalid kind"));
			},
		})
	}
}

impl tangram_serialize::Serialize for Id {
	fn serialize(&self, serializer: &mut tangram_serialize::Serializer<'_>) -> std::io::Result<()> {
		let bytes = self.to_bytes();
		serializer.serialize_bytes(&bytes)?;
		Ok(())
	}
}

impl tangram_serialize::Deserialize<'_> for Id {
	fn deserialize(
		deserializer: &mut tangram_serialize::Deserializer<'_>,
	) -> std::io::Result<Self> {
		let bytes = deserializer.deserialize_bytes()?;
		let id = Self::from_slice(&bytes).map_err(std::io::Error::other)?;
		Ok(id)
	}
}

impl std::hash::Hash for Id {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		state.write(self.body.as_slice());
	}
}

#[derive(Clone, Copy, Default)]
pub struct BuildHasher;

impl std::hash::BuildHasher for BuildHasher {
	type Hasher = Hasher;

	fn build_hasher(&self) -> Self::Hasher {
		Hasher::default()
	}
}

#[derive(Default)]
pub struct Hasher {
	hash: u64,
}

impl std::hash::Hasher for Hasher {
	fn finish(&self) -> u64 {
		self.hash
	}

	fn write(&mut self, bytes: &[u8]) {
		self.hash = byteorder::NativeEndian::read_u64(bytes);
	}
}
