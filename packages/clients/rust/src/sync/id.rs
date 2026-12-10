use crate::prelude::*;

/// The key derivation context for a runner's sync.
const RUNNER_CONTEXT: &str = "tangram runner sync id v1";

#[derive(
	Clone,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Debug,
	derive_more::Display,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[debug(r#"tg::sync::Id("{_0}")"#)]
#[serde(into = "tg::Id", try_from = "tg::Id")]
#[tangram_serialize(into = "tg::Id", try_from = "tg::Id")]
pub struct Id(tg::Id);

impl tg::sync::Id {
	#[expect(clippy::new_without_default)]
	#[must_use]
	pub fn new() -> Self {
		Self(tg::Id::new_uuidv7(tg::id::Kind::Sync))
	}

	/// Derive the ID of a runner's sync, so that every server computes the same sync for the runner.
	#[must_use]
	pub fn with_runner(runner: &tg::runner::Id) -> Self {
		let hash = blake3::derive_key(RUNNER_CONTEXT, &runner.to_bytes());
		Self(tg::Id::new(tg::id::Kind::Sync, tg::id::Body::Blake3(hash)))
	}

	pub fn from_slice(bytes: &[u8]) -> tg::Result<Self> {
		tg::Id::from_reader(bytes)?.try_into()
	}
}

impl std::ops::Deref for tg::sync::Id {
	type Target = tg::Id;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl From<tg::sync::Id> for tg::Id {
	fn from(value: tg::sync::Id) -> Self {
		value.0
	}
}

impl TryFrom<tg::Id> for tg::sync::Id {
	type Error = tg::Error;

	fn try_from(value: tg::Id) -> tg::Result<Self, Self::Error> {
		if value.kind() != tg::id::Kind::Sync {
			return Err(tg::error!(%value, "invalid kind"));
		}
		Ok(Self(value))
	}
}

impl TryFrom<Vec<u8>> for tg::sync::Id {
	type Error = tg::Error;

	fn try_from(value: Vec<u8>) -> tg::Result<Self> {
		Self::from_slice(&value)
	}
}

impl std::str::FromStr for tg::sync::Id {
	type Err = tg::Error;

	fn from_str(s: &str) -> tg::Result<Self, Self::Err> {
		tg::Id::from_str(s)?.try_into()
	}
}

impl TryFrom<String> for tg::sync::Id {
	type Error = tg::Error;

	fn try_from(value: String) -> tg::Result<Self> {
		value.parse()
	}
}

#[cfg(test)]
mod tests {
	// A sync id round-trips through its byte representation.
	#[test]
	fn roundtrip_bytes() {
		let id = super::Id::new();
		let roundtrip = super::Id::from_slice(&id.to_bytes()).expect("failed to parse the id");
		assert_eq!(roundtrip, id);
	}

	// A sync id round-trips through its string representation and uses the syn_ prefix.
	#[test]
	fn roundtrip_string() {
		let id = super::Id::new();
		let roundtrip = id
			.to_string()
			.parse::<super::Id>()
			.expect("failed to parse the id");
		assert_eq!(roundtrip, id);
		assert!(id.to_string().starts_with("syn_"));
	}
}
