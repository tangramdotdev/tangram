/// The items of an indexer's index queue with sequences in a range, whose end is exclusive.
#[derive(Clone, Debug)]
pub struct Arg {
	pub queue: crate::index::queue::Id,
	pub sequence_end: u64,
	pub sequence_start: u64,
}
