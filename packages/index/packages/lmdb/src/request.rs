use tangram_client::prelude::*;

pub(super) type Sender<T> = tokio::sync::oneshot::Sender<tg::Result<T>>;

/// A request to the writer task, with the sender for its output.
pub(super) enum Request {
	Clean(Clean, Sender<tangram_index::clean::Output>),
	GetUsage(GetUsage, Sender<tangram_index::usage::Aggregate>),
	Update(
		tangram_index::update::Arg,
		Sender<tangram_index::update::Output>,
	),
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
	pub usage: Option<tangram_index::clean::Usage>,
}

pub(super) struct GetUsage {
	pub account: tangram_index::usage::Account,
	pub delta_time_to_live: std::time::Duration,
	pub now: jiff::Timestamp,
	pub period: tangram_index::usage::Period,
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
			Self::Clean(..) | Self::Update(..) => Priority::Low,
			Self::GetUsage(..) => Priority::High,
			Self::Write(arg, _) => match arg.priority() {
				tangram_index::write::Priority::High => Priority::High,
				tangram_index::write::Priority::Low => Priority::Low,
				tangram_index::write::Priority::Normal => Priority::Medium,
			},
		}
	}
}
