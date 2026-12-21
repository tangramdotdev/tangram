use {
	super::Cell, crate::Cli, crossterm::style::Stylize as _, std::fmt::Write as _,
	tangram_client::prelude::*,
};

pub const CACHE_HIT: &str = "✦ ";

#[must_use]
pub fn spawn(output: &tg::process::spawn::Output) -> String {
	let options = tg::referent::Options {
		location: output.location.clone(),
		..Default::default()
	};
	let referent = tg::Referent::new(output.process.clone(), options);
	let mut message = String::new();
	if output.cached {
		write!(message, "{}", CACHE_HIT.yellow()).unwrap();
	}
	message.push_str(&Cli::format_referent(&referent, false));
	if let Some(lease) = &output.lease {
		write!(message, " {lease}").unwrap();
	}

	message
}

#[must_use]
pub fn status(status: tg::process::Status) -> Cell {
	match status {
		tg::process::Status::Finished => Cell::text(status),
		tg::process::Status::Queued => Cell::warning(status),
		tg::process::Status::Started => Cell::info(status),
	}
}

#[must_use]
pub fn outcome(data: &tg::process::Data) -> Cell {
	if data.status != tg::process::Status::Finished {
		return status(data.status);
	}
	if data.error.is_some() || data.exit.is_some_and(|exit| exit != 0) {
		Cell::error(data.status)
	} else {
		Cell::success(data.status)
	}
}

#[must_use]
pub fn exit(exit: Option<u8>) -> Cell {
	match exit {
		Some(0) => Cell::success(0).right(),
		Some(code) => Cell::error(code).right(),
		None => Cell::empty().right(),
	}
}
