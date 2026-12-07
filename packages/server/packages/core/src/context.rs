use {tangram_client::prelude::*, tangram_futures::task::Stopper};

#[derive(Clone, Debug)]
pub struct Context {
	pub billing_ready: bool,

	pub id: Option<String>,

	pub local_process_control: bool,

	pub origin: Origin,

	/// The user and the group of the process at the other end of a connection to a Unix socket.
	pub peer: Option<Peer>,

	pub principal: tg::Principal,

	/// The process that a runner's request acts for, which the process's control service verified.
	pub process: Option<tg::process::Id>,

	/// The sandbox that a runner's request acts for, which the sandbox's control service verified.
	pub sandbox: Option<tg::sandbox::Id>,

	pub stopper: Option<Stopper>,

	pub token: Option<String>,
}

#[derive(Clone, Copy, Debug, derive_more::TryUnwrap, Eq, PartialEq)]
pub enum Origin {
	Host,
	Sandbox(u64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Peer {
	pub gid: u32,
	pub uid: u32,
}

impl Context {
	#[must_use]
	pub fn root() -> Self {
		Self {
			billing_ready: false,
			id: None,
			local_process_control: false,
			origin: Origin::Host,
			peer: None,
			principal: tg::Principal::Root,
			process: None,
			sandbox: None,
			stopper: None,
			token: None,
		}
	}
}
