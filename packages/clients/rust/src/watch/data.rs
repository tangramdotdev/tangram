use {crate::prelude::*, std::path::PathBuf};

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Data {
	pub id: tg::watch::Id,
	pub options: tg::checkin::Options,
	pub path: PathBuf,
}
