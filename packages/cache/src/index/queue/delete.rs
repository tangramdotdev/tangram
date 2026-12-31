pub mod batch;
pub mod range;

#[derive(Clone, Debug)]
pub struct Arg {
	pub queue: crate::index::queue::Id,
	pub sequence: u64,
}
