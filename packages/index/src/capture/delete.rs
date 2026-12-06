/// A delete of a capture's entry in the capture queue, which the indexer writes once it has captured the entry's permissions.
#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(id = 0)]
	pub id: Vec<u8>,

	#[tangram_serialize(id = 1)]
	pub partition: u64,
}
