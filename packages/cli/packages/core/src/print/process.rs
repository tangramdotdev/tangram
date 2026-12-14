use {super::Cell, tangram_client::prelude::*};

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
