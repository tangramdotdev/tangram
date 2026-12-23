use {
	serde_with::serde_as, std::time::Duration, tangram_util::serde::SeekFromNumberOrString,
	usage_rs as usage,
};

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

#[serde_as]
#[derive(serde::Deserialize)]
struct PositionArg {
	#[serde_as(as = "SeekFromNumberOrString")]
	position: std::io::SeekFrom,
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

fn parse_seek_from(value: &str) -> Result<std::io::SeekFrom, String> {
	let value = serde_json::json!({ "position": value });
	let position = serde_json::from_value::<PositionArg>(value)
		.map_err(|error| format!("failed to parse the position: {error}"))?;
	Ok(position.position)
}
