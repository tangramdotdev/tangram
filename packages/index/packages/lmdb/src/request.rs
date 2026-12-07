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
	pub time_to_touch: std::time::Duration,
}

#[derive(Clone)]
pub(super) struct Update {
	pub batch_size: usize,
	pub kind: tangram_index::update::Kind,
}

pub(super) enum Operation {
	AggregateUsage,
	Clean,
	ExpireUsage,
	GetUsage,
	Update,
}

pub(super) enum Kind {
	AggregateUsage(tangram_index::usage::aggregate::Arg),
	Clean {
		max_object_touched_at: i64,
		max_process_touched_at: i64,
		max_sandbox_touched_at: i64,
		now: i64,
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
	},
}

impl Request {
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
