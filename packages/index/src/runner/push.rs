use tangram_client::prelude::*;

pub mod delete;
pub mod put;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Entry {
	#[tangram_serialize(id = 0)]
	pub priority: Priority,

	#[tangram_serialize(id = 1)]
	pub push: Push,

	#[tangram_serialize(id = 2)]
	pub sequence: u64,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Hash,
	PartialEq,
	num_derive::FromPrimitive,
	num_derive::ToPrimitive,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[repr(u8)]
pub enum Priority {
	#[tangram_serialize(id = 0)]
	ScheduledCommand = 0,

	#[tangram_serialize(id = 1)]
	ScheduledOutcome = 1,

	#[tangram_serialize(id = 3)]
	ShortcutCommand = 3,

	#[tangram_serialize(id = 2)]
	ShortcutOutcome = 2,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Push {
	#[tangram_serialize(id = 0)]
	pub created_at: i64,

	#[tangram_serialize(id = 1)]
	pub join: tg::sync::Join,

	#[tangram_serialize(id = 2)]
	pub location: tg::Location,

	#[tangram_serialize(id = 3)]
	pub objects: Vec<tg::Referent<tg::object::Id>>,

	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub principal: Option<tg::Principal>,

	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub process: Option<tg::process::Id>,
}

impl Ord for Priority {
	fn cmp(&self, other: &Self) -> std::cmp::Ordering {
		(*self as u8).cmp(&(*other as u8))
	}
}

impl PartialOrd for Priority {
	fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
		Some(self.cmp(other))
	}
}
