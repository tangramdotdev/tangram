use {crate::prelude::*, std::path::PathBuf};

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
	pub id: tg::watch::Id,

	#[tangram_serialize(id = 1)]
	pub options: tg::checkin::Options,

	#[tangram_serialize(id = 2)]
	pub path: PathBuf,
}
