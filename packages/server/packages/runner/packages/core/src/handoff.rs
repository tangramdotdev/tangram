use {
	std::{
		collections::HashMap,
		os::fd::OwnedFd,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
};

/// The local-only per-boot state that this server hands off to its local runner.
#[derive(Clone, Default)]
pub struct Handoffs {
	entries: Arc<Mutex<HashMap<(tg::sandbox::Id, u64), Handoff>>>,
}

/// The local-only state for one boot of a sandbox.
#[derive(Clone, Default)]
pub struct Handoff {
	pub mounts: Vec<Arc<OwnedFd>>,
}

impl Handoffs {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub fn insert(&self, sandbox: tg::sandbox::Id, boot: u64, handoff: Handoff) {
		self.entries
			.lock()
			.unwrap()
			.insert((sandbox, boot), handoff);
	}

	#[must_use]
	pub fn take(&self, sandbox: &tg::sandbox::Id, boot: u64) -> Option<Handoff> {
		self.entries
			.lock()
			.unwrap()
			.remove(&(sandbox.clone(), boot))
	}

	pub fn remove(&self, sandbox: &tg::sandbox::Id, boot: u64) {
		self.entries
			.lock()
			.unwrap()
			.remove(&(sandbox.clone(), boot));
	}
}
