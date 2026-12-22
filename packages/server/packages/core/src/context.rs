use {tangram_client::prelude::*, tangram_futures::task::Stopper};

#[derive(Clone, derive_more::Debug)]
pub struct Context {
	pub billing_ready: bool,

	/// The client that sent the request, or none when the server acts for itself.
	pub client: Option<Client>,

	pub id: Option<String>,

	pub local_process_control: bool,

	pub origin: Origin,

	pub principal: tg::Principal,

	/// The process that a runner's request acts for, which the process's control service verified.
	pub process: Option<tg::process::Id>,

	/// The sandbox that a runner's request acts for, which the sandbox's control service verified.
	pub sandbox: Option<tg::sandbox::Id>,

	pub stopper: Option<Stopper>,

	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Client {
	/// A client on an arbitrary stream, such as stdio.
	Stream,

	/// A client on a TCP connection.
	Tcp,

	/// A client on a Unix socket, with the credentials of the process at the other end.
	Unix(Credentials),
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Credentials {
	pub gid: u32,
	pub groups: Vec<u32>,
	pub uid: u32,
}

#[derive(Clone, Copy, Debug, derive_more::TryUnwrap, Eq, PartialEq)]
pub enum Origin {
	Host,
	Sandbox(u64),
}

impl Context {
	#[must_use]
	pub fn root() -> Self {
		Self {
			billing_ready: false,
			client: None,
			id: None,
			local_process_control: false,
			origin: Origin::Host,
			principal: tg::Principal::Root,
			process: None,
			sandbox: None,
			stopper: None,
			token: None,
		}
	}
}
