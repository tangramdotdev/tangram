use crate::prelude::*;

pub mod arg;

pub use self::arg::Arg;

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
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[tangram_serialize(display, from_str)]
pub enum Location {
	Local(Local),
	Remote(Remote),
}

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Local {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub region: Option<String>,
}

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Remote {
	#[tangram_serialize(id = 0)]
	pub name: String,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub region: Option<String>,
}

impl Location {
	#[must_use]
	pub fn without_region(mut self) -> Self {
		match &mut self {
			Self::Local(local) => local.region = None,
			Self::Remote(remote) => remote.region = None,
		}

		self
	}
}

impl std::fmt::Display for Location {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let arg = tg::location::Arg::from(self.clone());
		write!(f, "{arg}")?;
		Ok(())
	}
}

impl std::str::FromStr for Location {
	type Err = tg::Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let arg = s.parse::<tg::location::Arg>()?;
		let location = arg
			.to_location()
			.ok_or_else(|| tg::error!("expected exactly one location"))?;
		Ok(location)
	}
}
