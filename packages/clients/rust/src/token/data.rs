use crate::prelude::*;

#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Data {
	pub created_at: i64,

	pub id: tg::token::Id,

	pub principal: tg::Principal,
}
