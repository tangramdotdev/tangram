#[derive(Clone, Debug)]
pub struct Arg {
	pub queue: crate::index::queue::Id,
	pub sequence_end: u64,
	pub sequence_start: u64,
}
