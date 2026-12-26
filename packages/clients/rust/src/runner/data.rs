use crate::prelude::*;

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Data {
	pub created_at: i64,

	pub id: tg::runner::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub owner: Option<tg::Principal>,
}
