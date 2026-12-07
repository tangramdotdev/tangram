use {std::time::Duration, tangram_client::prelude::*};

#[derive(Clone, Debug)]
pub struct Arg {
	pub batch_size: usize,
	pub day_time_to_live: Duration,
	pub delta_time_to_live: Duration,
	pub hour_time_to_live: Duration,
	pub month_time_to_live: Duration,
	pub now: jiff::Timestamp,
	pub partition_end: u64,
	pub partition_start: u64,
	pub week_time_to_live: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct Output {
	pub deleted: usize,
	pub done: bool,
}

impl Arg {
	/// Create the arg for the usage that a clean expires.
	pub fn with_clean(
		batch_size: usize,
		now: i64,
		usage: &crate::clean::Usage,
	) -> tg::Result<Self> {
		let now = jiff::Timestamp::new(now, 0)
			.map_err(|error| tg::error!(!error, "the time is out of range"))?;
		let arg = Self {
			batch_size,
			day_time_to_live: usage.day_time_to_live,
			delta_time_to_live: usage.delta_time_to_live,
			hour_time_to_live: usage.hour_time_to_live,
			month_time_to_live: usage.month_time_to_live,
			now,
			partition_end: usage.partition_end,
			partition_start: usage.partition_start,
			week_time_to_live: usage.week_time_to_live,
		};

		Ok(arg)
	}
}
