use {std::time::Duration, usage_rs as usage};

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(long)]
	pub length: Option<u64>,

	#[usage(flatten)]
	pub locations: crate::location::Args,

	#[usage(long, value_parser = parse_seek_from)]
	pub position: Option<std::io::SeekFrom>,

	#[usage(flatten)]
	pub print: crate::print::Options,

	#[usage(long)]
	pub size: Option<u64>,

	#[usage(flatten)]
	pub timeout: Timeout,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Timeout {
	#[usage(
		long = "timeout",
		overrides = "--no-timeout",
		value_name = "DURATION",
		value_parser = humantime::parse_duration,
	)]
	pub timeout: Option<Duration>,

	#[usage(long = "no-timeout", overrides = "--timeout")]
	pub no_timeout: bool,
}

impl Timeout {
	#[must_use]
	pub fn get(&self) -> Option<Duration> {
		if self.no_timeout {
			None
		} else {
			self.timeout.or(Some(Duration::ZERO))
		}
	}
}

pub fn parse_seek_from(value: &str) -> Result<std::io::SeekFrom, String> {
	tangram_util::io::parse_seek_from(value)
		.map_err(|error| format!("failed to parse the position: {error}"))
}
