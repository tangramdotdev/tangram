use {
	crate::prelude::*,
	std::path::{Path, PathBuf},
};

const SEGMENT_ENCODE_SET: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS
	.add(b' ')
	.add(b'"')
	.add(b'#')
	.add(b'%')
	.add(b'/')
	.add(b'<')
	.add(b'>')
	.add(b'?')
	.add(b'[')
	.add(b'\\')
	.add(b']')
	.add(b'^')
	.add(b'`')
	.add(b'{')
	.add(b'|')
	.add(b'}');

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::IsVariant,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
pub enum Selector {
	Id(tg::watch::Id),
	Path(PathBuf),
}

impl Selector {
	#[must_use]
	pub fn encode_uri_segment(&self) -> String {
		match self {
			Self::Id(id) => id.to_string(),
			Self::Path(path) => {
				let string = path.to_string_lossy();
				percent_encoding::utf8_percent_encode(&string, SEGMENT_ENCODE_SET).to_string()
			},
		}
	}
}

impl std::fmt::Display for Selector {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Id(id) => write!(f, "{id}"),
			Self::Path(path) => write!(f, "{}", path.display()),
		}
	}
}

impl From<tg::watch::Id> for Selector {
	fn from(value: tg::watch::Id) -> Self {
		Self::Id(value)
	}
}

impl From<PathBuf> for Selector {
	fn from(value: PathBuf) -> Self {
		Self::Path(value)
	}
}

impl From<&Path> for Selector {
	fn from(value: &Path) -> Self {
		Self::Path(value.to_owned())
	}
}

impl std::str::FromStr for Selector {
	type Err = tg::Error;

	fn from_str(s: &str) -> tg::Result<Self, Self::Err> {
		if let Ok(id) = s.parse() {
			return Ok(Self::Id(id));
		}
		if s.is_empty() {
			return Err(tg::error!("the watch path must not be empty"));
		}

		Ok(Self::Path(PathBuf::from(s)))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parse_id_and_path() {
		let id = tg::watch::Id::new();
		let selector = id.to_string().parse::<Selector>().unwrap();
		assert_eq!(selector, Selector::Id(id));

		let path = PathBuf::from("/tmp/foo:bar/baz%20qux");
		let selector = Selector::Path(path.clone());
		let encoded = selector.encode_uri_segment();
		assert!(!encoded.contains('/'));
		let decoded = percent_encoding::percent_decode_str(&encoded)
			.decode_utf8()
			.unwrap();
		let parsed = decoded.parse::<Selector>().unwrap();
		assert_eq!(parsed, Selector::Path(path));
	}
}
