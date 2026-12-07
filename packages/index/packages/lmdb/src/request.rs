use tangram_client::prelude::*;

pub(super) type Sender<T> = tokio::sync::oneshot::Sender<tg::Result<T>>;

/// A request to the writer task, with the sender for its output.
pub(super) enum Request {
	AggregateUsage(
		tangram_index::usage::aggregate::Arg,
		Sender<tangram_index::usage::aggregate::Output>,
	),
	Clean(Clean, Sender<tangram_index::clean::Output>),
	ExpireUsage(
		tangram_index::usage::expire::Arg,
		Sender<tangram_index::usage::expire::Output>,
	),
	GetUsage(GetUsage, Sender<tangram_index::usage::Aggregate>),
	Update(Update, Sender<tangram_index::update::Output>),
	Write(
		tangram_index::write::Arg,
		Sender<tg::Result<Vec<tangram_index::write::Output>>>,
	),
}

pub(super) struct Clean {
	pub batch_size: usize,
	pub max_object_touched_at: i64,
	pub max_process_touched_at: i64,
	pub max_sandbox_touched_at: i64,
	pub now: i64,
	pub time_to_touch: std::time::Duration,
}

pub(super) struct GetUsage {
	pub account: tangram_index::usage::Account,
	pub delta_time_to_live: std::time::Duration,
	pub now: jiff::Timestamp,
	pub period: tangram_index::usage::Period,
}

pub(super) struct Update {
	pub batch_size: usize,
	pub kind: tangram_index::update::Kind,
}

#[derive(Clone, Copy)]
pub(super) enum Priority {
	High,
	Low,
	Medium,
}

impl Request {
	/// Get the priority of the request. A caller waits for a high priority write and for a usage get, and the background work is low.
	#[must_use]
	pub(super) fn priority(&self) -> Priority {
		match self {
			Self::AggregateUsage(..)
			| Self::Clean(..)
			| Self::ExpireUsage(..)
			| Self::Update(..) => Priority::Low,
			Self::GetUsage(..) => Priority::High,
			Self::Write(arg, _) => match arg.priority() {
				tangram_index::write::Priority::High => Priority::High,
				tangram_index::write::Priority::Low => Priority::Low,
				tangram_index::write::Priority::Normal => Priority::Medium,
			},
		}
	}
}
