use tangram_client::prelude::*;

#[derive(Clone, Debug)]
pub struct Arg {
	pub resource: tg::Id,
	pub subject: tg::authorization::Subject,
}

#[derive(Clone, Debug)]
pub struct Output {
	pub expires_at: Option<i64>,
	pub permissions: Vec<tg::authorization::Permission>,
}
