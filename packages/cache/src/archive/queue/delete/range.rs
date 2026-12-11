use tangram_client::prelude::*;

/// The items of an indexer's archive queue with sequences in a range, whose end is exclusive.
#[derive(Clone, Debug)]
pub struct Arg {
	pub indexer: tg::indexer::Id,
	pub sequence_end: u64,
	pub sequence_start: u64,
}
