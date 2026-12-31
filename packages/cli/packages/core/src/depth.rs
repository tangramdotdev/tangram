use {tangram_client::prelude::*, usage_rs as usage};

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Args {
	/// The maximum number of levels to traverse. Use inf for unlimited depth.
	#[usage(long, short = 'D')]
	depth: Option<Depth<u32>>,
}

#[derive(Clone, Copy, Debug)]
pub enum Depth<T> {
	Finite(T),
	Infinite,
}

impl Args {
	#[must_use]
	pub fn limit(&self) -> Option<u32> {
		self.depth.and_then(Depth::limit)
	}
}

impl<T> Depth<T> {
	#[must_use]
	pub fn limit(self) -> Option<T> {
		match self {
			Self::Finite(depth) => Some(depth),
			Self::Infinite => None,
		}
	}
}

impl<T: std::str::FromStr> std::str::FromStr for Depth<T> {
	type Err = tg::Error;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let depth = if matches!(s, "inf" | "infinite" | "infinity") {
			Self::Infinite
		} else {
			s.parse()
				.map(Self::Finite)
				.map_err(|_| tg::error!("invalid depth"))?
		};
		Ok(depth)
	}
}
