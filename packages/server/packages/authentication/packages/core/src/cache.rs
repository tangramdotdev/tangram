use tangram_client::prelude::*;

pub type Hash = String;

#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub enum Invalidation {
	Principal(tg::Principal),
	Token(Hash),
}
