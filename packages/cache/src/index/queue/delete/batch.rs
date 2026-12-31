#[derive(Clone, Debug)]
pub struct Arg {
	pub queue: crate::index::queue::Id,
	pub sequences: Vec<u64>,
}
