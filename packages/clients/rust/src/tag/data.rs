use crate::prelude::*;

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Data {
	pub id: tg::tag::Id,
	pub name: String,
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::Id>,
	pub specifier: tg::Specifier,
	pub target: Target,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case", tag = "kind", content = "id")]
#[serde(rename_all = "snake_case", tag = "kind", content = "id")]
pub enum Target {
	Object(tg::object::Id),
	Process(tg::process::Id),
}

impl From<tg::Either<tg::object::Id, tg::process::Id>> for Target {
	fn from(value: tg::Either<tg::object::Id, tg::process::Id>) -> Self {
		match value {
			tg::Either::Left(id) => id.into(),
			tg::Either::Right(id) => id.into(),
		}
	}
}

impl From<tg::object::Id> for Target {
	fn from(value: tg::object::Id) -> Self {
		Self::Object(value)
	}
}

impl From<tg::process::Id> for Target {
	fn from(value: tg::process::Id) -> Self {
		Self::Process(value)
	}
}

impl std::fmt::Display for Data {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}", self.specifier)
	}
}
