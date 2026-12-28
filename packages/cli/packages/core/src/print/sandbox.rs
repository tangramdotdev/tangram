use {super::Cell, tangram_client::prelude::*};

#[derive(deser::Serialize)]
pub(super) struct Allocation {
	cpu: tg::sandbox::Cpu,
	memory: tg::sandbox::Resource<String>,
	sandboxes: u64,
	storage: tg::sandbox::Resource<String>,
}

pub(super) fn allocation(value: tg::runner::Capacity) -> Allocation {
	Allocation {
		cpu: value.cpu,
		memory: resource(value.memory),
		sandboxes: value.sandboxes,
		storage: resource(value.storage),
	}
}

pub(super) fn resource(value: tg::sandbox::Resource<u64>) -> tg::sandbox::Resource<String> {
	tg::sandbox::Resource {
		max: value.max.map(tg::bytes::format),
		min: if value.min == 0 {
			String::new()
		} else {
			tg::bytes::format(value.min)
		},
	}
}

#[must_use]
pub fn status(status: tg::sandbox::Status) -> Cell {
	match status {
		tg::sandbox::Status::Destroyed | tg::sandbox::Status::Stopped => Cell::muted(status),
		tg::sandbox::Status::Destroying
		| tg::sandbox::Status::Starting
		| tg::sandbox::Status::Stopping => Cell::warning(status),
		tg::sandbox::Status::Started => Cell::info(status),
	}
}
