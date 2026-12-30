use tangram_client::prelude::*;

mod usage;

pub use {tg::index::Update as Kind, usage::UsageKind};

/// Updates through this transaction, including downstream work that inherits its version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Snapshot {
	pub transaction_id: u64,
}

#[derive(Clone, Debug)]
pub struct Arg {
	/// The maximum number of entries to process.
	pub batch_size: usize,

	/// The age after which a usage delta expires, which a usage aggregation uses to drop late deltas.
	pub delta_time_to_live: std::time::Duration,

	pub kind: Kind,

	/// The current time. A usage aggregation processes the entries of the hours that ended before it.
	pub now: jiff::Timestamp,

	pub partition_end: u64,

	pub partition_start: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Output {
	pub count: usize,
	pub processes_with_depth_exceeded: Vec<tg::process::Id>,
}

impl Output {
	pub fn merge(&mut self, other: Self) {
		self.count += other.count;
		self.processes_with_depth_exceeded
			.extend(other.processes_with_depth_exceeded);
	}
}
