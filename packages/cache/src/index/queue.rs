use tangram_client::prelude::*;

pub mod delete;
pub mod get;
pub mod put;

/// A queue has its own sequence space within an indexer.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Id {
	pub indexer: tg::indexer::Id,
	pub priority: bool,
}

impl Id {
	#[must_use]
	pub fn to_bytes(&self) -> bytes::Bytes {
		let mut bytes = bytes::BytesMut::from(self.indexer.to_bytes().as_ref());
		bytes.extend_from_slice(&[u8::from(self.priority)]);
		bytes.freeze()
	}
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Item {
	pub queue: crate::index::queue::Id,
	pub payload: bytes::Bytes,
	pub sequence: u64,
}
