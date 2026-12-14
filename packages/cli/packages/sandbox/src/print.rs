use {tangram_cli_core::print::Cell, tangram_client::prelude::*};

pub fn status(status: tg::sandbox::Status) -> Cell {
	match status {
		tg::sandbox::Status::Destroyed | tg::sandbox::Status::Stopped => Cell::muted(status),
		tg::sandbox::Status::Destroying
		| tg::sandbox::Status::Starting
		| tg::sandbox::Status::Stopping => Cell::warning(status),
		tg::sandbox::Status::Started => Cell::info(status),
	}
}
