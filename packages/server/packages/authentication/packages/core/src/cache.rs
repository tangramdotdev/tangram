use tangram_client::prelude::*;

pub type Hash = String;

#[derive(Clone, deser::Deserialize, deser::Serialize)]
pub enum Invalidation {
	Principal(tg::Principal),
	Token(Hash),
}
