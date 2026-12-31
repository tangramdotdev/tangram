use tangram_client::prelude::*;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(id = 0)]
	pub id: tg::indexer::Id,

	#[tangram_serialize(id = 1)]
	pub value: Value,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub enum Value {
	#[tangram_serialize(id = 0)]
	ArchiveReadSequence(u64),

	#[tangram_serialize(id = 1)]
	ArchiveWriteSequence(u64),

	#[tangram_serialize(id = 2)]
	IndexReadSequence(u64),

	#[tangram_serialize(id = 3)]
	IndexWriteSequence(u64),

	#[tangram_serialize(id = 4)]
	PriorityReadSequence(u64),

	#[tangram_serialize(id = 5)]
	PriorityWriteSequence(u64),
}
