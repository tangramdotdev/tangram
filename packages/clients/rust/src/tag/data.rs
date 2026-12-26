use crate::prelude::*;

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Data {
	#[tangram_serialize(id = 0)]
	pub id: tg::tag::Id,

	#[tangram_serialize(id = 1)]
	pub name: String,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(id = 2)]
	pub parent: Option<tg::Id>,

	#[tangram_serialize(id = 3)]
	pub specifier: tg::Specifier,

	#[tangram_serialize(id = 4)]
	pub target: Target,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case", tag = "kind", content = "id")]
pub enum Target {
	#[tangram_serialize(id = 0)]
	Object(tg::object::Id),

	#[tangram_serialize(id = 1)]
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
