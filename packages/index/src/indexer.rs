use tangram_client::prelude::*;

pub mod get;
pub mod put;
pub mod update;

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub struct Indexer {
	#[tangram_serialize(id = 0)]
	pub archive_read_sequence: u64,

	#[tangram_serialize(id = 1)]
	pub archive_write_sequence: u64,

	#[tangram_serialize(id = 2)]
	pub id: tg::indexer::Id,

	#[tangram_serialize(id = 3)]
	pub index_read_sequence: u64,

	#[tangram_serialize(id = 4)]
	pub index_write_sequence: u64,

	#[tangram_serialize(id = 5)]
	pub priority_read_sequence: u64,

	#[tangram_serialize(id = 6)]
	pub priority_write_sequence: u64,
}

#[expect(
	clippy::struct_field_names,
	reason = "the indexer's persisted state consists of its queue sequences"
)]
#[derive(tangram_serialize::Deserialize, tangram_serialize::Serialize)]
struct Data {
	#[tangram_serialize(id = 0)]
	archive_read_sequence: u64,

	#[tangram_serialize(id = 1)]
	archive_write_sequence: u64,

	#[tangram_serialize(id = 3)]
	index_read_sequence: u64,

	#[tangram_serialize(id = 4)]
	index_write_sequence: u64,

	#[tangram_serialize(id = 5)]
	priority_read_sequence: u64,

	#[tangram_serialize(id = 6)]
	priority_write_sequence: u64,
}

pub trait Index {
	fn get_indexers(&self)
	-> impl Future<Output = tg::Result<Vec<crate::indexer::Indexer>>> + Send;

	fn put_indexer(
		&self,
		arg: crate::indexer::put::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send;

	fn try_get_indexer(
		&self,
		arg: crate::indexer::get::Arg,
	) -> impl Future<Output = tg::Result<Option<crate::indexer::Indexer>>> + Send;

	fn update_indexer(
		&self,
		arg: crate::indexer::update::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send;
}

impl Indexer {
	#[must_use]
	pub fn new(id: tg::indexer::Id) -> Self {
		Self {
			archive_read_sequence: 0,
			archive_write_sequence: 0,
			id,
			index_read_sequence: 0,
			index_write_sequence: 0,
			priority_read_sequence: 0,
			priority_write_sequence: 0,
		}
	}

	pub fn deserialize(id: tg::indexer::Id, bytes: &[u8]) -> tg::Result<Self> {
		let data: Data = tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the indexer"))?;
		let indexer = Self {
			archive_read_sequence: data.archive_read_sequence,
			archive_write_sequence: data.archive_write_sequence,
			id,
			index_read_sequence: data.index_read_sequence,
			index_write_sequence: data.index_write_sequence,
			priority_read_sequence: data.priority_read_sequence,
			priority_write_sequence: data.priority_write_sequence,
		};

		Ok(indexer)
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		let data = Data {
			archive_read_sequence: self.archive_read_sequence,
			archive_write_sequence: self.archive_write_sequence,
			index_read_sequence: self.index_read_sequence,
			index_write_sequence: self.index_write_sequence,
			priority_read_sequence: self.priority_read_sequence,
			priority_write_sequence: self.priority_write_sequence,
		};
		let bytes = tangram_serialize::to_vec(&data)
			.map_err(|error| tg::error!(!error, "failed to serialize the indexer"))?;

		Ok(bytes)
	}
}
