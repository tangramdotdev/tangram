#[derive(Clone, Copy)]
pub(super) enum Priority {
	High,
	Low,
	Medium,
}

#[derive(Clone)]
pub(super) enum Request {
	AggregateUsage(tangram_index::usage::aggregate::Arg),
	Write(tangram_index::write::Arg),
	Clean(Clean),
	ExpireUsage(tangram_index::usage::expire::Arg),
	GetUsage {
		account: tangram_index::usage::Account,
		delta_time_to_live: std::time::Duration,
		now: jiff::Timestamp,
		period: tangram_index::usage::Period,
	},
	Update(Update),
}

#[derive(Clone)]
pub(super) struct Clean {
	pub batch_size: usize,
	pub max_object_touched_at: i64,
	pub max_process_touched_at: i64,
	pub max_sandbox_touched_at: i64,
	pub now: i64,
	pub partition_end: u64,
	pub partition_start: u64,
	pub time_to_touch: std::time::Duration,
}

#[derive(Clone)]
pub(super) struct Update {
	pub batch_size: usize,
	pub kind: tangram_index::update::Kind,
	pub partition_end: u64,
	pub partition_start: u64,
}

pub(super) enum Operation {
	AggregateUsage,
	Write(tangram_index::Write),
	Clean,
	ExpireUsage,
	GetUsage,
	Update,
}

pub(super) enum Kind {
	AggregateUsage(tangram_index::usage::aggregate::Arg),
	Write,
	Clean {
		max_object_touched_at: i64,
		max_process_touched_at: i64,
		max_sandbox_touched_at: i64,
		now: i64,
		partition_end: u64,
		partition_start: u64,
		time_to_touch: std::time::Duration,
	},
	ExpireUsage(tangram_index::usage::expire::Arg),
	GetUsage {
		account: tangram_index::usage::Account,
		delta_time_to_live: std::time::Duration,
		now: jiff::Timestamp,
		period: tangram_index::usage::Period,
	},
	Update {
		kind: tangram_index::update::Kind,
		partition_end: u64,
		partition_start: u64,
	},
}

impl Request {
	/// Get whether the request may be split across transactions. A write request with a conditional put may not, because it applies whole or not at all, and neither may a write request with a write that returns an output, nor a request that is one operation.
	#[must_use]
	pub(super) fn splittable(&self) -> bool {
		match self {
			Self::AggregateUsage(_)
			| Self::Clean(_)
			| Self::ExpireUsage(_)
			| Self::GetUsage { .. }
			| Self::Update(_) => true,
			Self::Write(arg) => {
				tangram_index::write::conditional_sandbox_puts(&arg.writes)
					.next()
					.is_none()
					&& !arg.writes.iter().any(tangram_index::Write::has_output)
			},
		}
	}

	#[must_use]
	pub(super) fn priority(&self) -> Priority {
		match self {
			Self::Write(arg) => match arg.priority() {
				tangram_index::write::Priority::High => Priority::High,
				tangram_index::write::Priority::Low => Priority::Low,
				tangram_index::write::Priority::Normal => Priority::Medium,
			},
			Self::AggregateUsage(_) | Self::Clean(_) | Self::ExpireUsage(_) | Self::Update(_) => {
				Priority::Low
			},
			Self::GetUsage { .. } => Priority::High,
		}
	}
}
