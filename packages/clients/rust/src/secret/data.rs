use crate::prelude::*;

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Data {
	pub id: tg::secret::Id,
	pub name: String,
	pub parent: Option<tg::Id>,
	pub specifier: tg::Specifier,
}
