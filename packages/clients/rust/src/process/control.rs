use {
	crate::prelude::*,
	futures::stream::BoxStream,
	std::{collections::BTreeMap, ops::ControlFlow, time::Duration},
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::is_default,
};

pub type ClientResponse = tg::control::Response<ClientResponseOutput, tg::control::Retry>;

mod connection;

pub use connection::{Connection, Priority, Response, Sender};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.process-control";

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Arg {
	#[tangram_serialize(id = 0)]
	pub id: tg::process::Id,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[tangram_serialize(id = 2)]
	pub mode: Mode,

	/// The proof that the runner that opens the connection derived the process's ID, which a runner's start of a process on the shortcut path carries.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "Option::is_none")]
	pub proof: Option<tg::process::id::Proof>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Mode {
	#[tangram_serialize(id = 0)]
	Resume {
		#[tangram_serialize(id = 0)]
		lease: tg::process::Lease,
	},

	#[tangram_serialize(id = 1)]
	Start(StartClientRequestArg),
}

#[derive(
	Clone,
	derive_more::Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Header {
	/// The process's token string, which the server mints for a runner's start of a process on the shortcut path.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientMessage {
	#[tangram_serialize(id = 1)]
	Ack(ClientAck),

	#[tangram_serialize(id = 2)]
	Notification(ClientNotification),

	#[tangram_serialize(id = 3)]
	Request(ClientRequest),

	#[tangram_serialize(id = 0)]
	Response(ClientResponse),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ClientAck {
	#[tangram_serialize(id = 0)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(
	deny_unknown_fields,
	content = "value",
	rename_all = "snake_case",
	tag = "kind"
)]
pub enum ClientNotification {
	#[tangram_serialize(id = 0)]
	BorrowableCapacity(BorrowableCapacityClientNotification),

	#[tangram_serialize(id = 1)]
	ChildSpawned,

	#[tangram_serialize(id = 2)]
	End,
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
#[tangram_serialize(deny_unknown_fields)]
pub struct BorrowableCapacityClientNotification {
	#[tangram_serialize(id = 4)]
	pub available: bool,

	#[serde_as(deserialize_as = "crate::runner::CapacityArg")]
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 0)]
	pub capacity: tg::runner::Capacity,

	#[tangram_serialize(id = 5)]
	pub heartbeat_index: u64,

	#[tangram_serialize(id = 1)]
	pub parent: tg::sandbox::Id,

	#[tangram_serialize(id = 2)]
	pub runner: tg::runner::Id,

	#[tangram_serialize(id = 3)]
	pub scheduler: tg::scheduler::Id,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
#[tangram_serialize(deny_unknown_fields)]
pub struct ClientRequest {
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 2)]
	pub arg: ClientRequestArg,

	#[tangram_serialize(id = 0)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(
	deny_unknown_fields,
	content = "value",
	rename_all = "snake_case",
	tag = "kind"
)]
pub enum ClientRequestArg {
	#[tangram_serialize(id = 0)]
	Finish(FinishClientRequestArg),

	#[tangram_serialize(id = 2)]
	Start(StartClientRequestArg),
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct FinishClientRequestArg {
	#[serde_as(deserialize_as = "Vec<crate::process::data::ChildArg>")]
	#[tangram_serialize(id = 2)]
	pub children: Vec<tg::process::data::Child>,

	#[serde_as(deserialize_as = "crate::process::data::DataArg")]
	#[tangram_serialize(id = 0)]
	pub data: tg::process::Data,

	/// The number of the finish among the runner's writes of the process's boot.
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 1,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub sequence: u64,
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct StartClientRequestArg {
	/// The boot of the process's sandbox that the runner runs the process in.
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "is_default")]
	pub boot: u64,

	#[serde_as(deserialize_as = "crate::process::data::DataArg")]
	#[tangram_serialize(id = 0)]
	pub data: tg::process::Data,

	#[tangram_serialize(id = 1)]
	pub lease: tg::process::Lease,

	#[serde_as(deserialize_as = "crate::name::NameArg")]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_default")]
	pub name: tg::Name,

	/// The number of the start among the runner's writes of the process's boot.
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "is_default")]
	pub sequence: u64,

	/// The proof that the runner that starts a process on the shortcut path runs its parent and hosts its sandbox.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub shortcut: Option<Shortcut>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Shortcut {
	/// The paths supplied for the command roots.
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "BTreeMap::is_empty")]
	pub command_ancestors: BTreeMap<tg::object::Id, Vec<tg::Id>>,

	#[tangram_serialize(id = 0)]
	pub parent: Parent,

	/// Whether the spawn made the process public, so that the home writes the public permission with the process.
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(id = 2, default, skip_serializing_if = "is_default")]
	pub public: bool,

	#[tangram_serialize(id = 1)]
	pub sandbox: Sandbox,
}

#[derive(
	Clone,
	derive_more::Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Parent {
	#[tangram_serialize(id = 0)]
	pub id: tg::process::Id,

	/// The parent's process token, which is absent while the runner waits for it, in which case the parent's control service verifies that the runner started the parent.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(
	Clone,
	derive_more::Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Sandbox {
	/// The sandbox to create, when the process does not run in an existing sandbox.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub create: Option<SandboxCreate>,

	/// The sandbox's token, which is absent while the runner waits for it, in which case the sandbox's control service verifies that the runner hosts the sandbox.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct SandboxCreate {
	/// The resources allocated to this boot by the runner.
	#[serde_as(deserialize_as = "Option<crate::runner::CapacityArg>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub allocation: Option<tg::runner::Capacity>,

	#[tangram_serialize(id = 0)]
	pub arg: tg::sandbox::create::Arg,

	#[tangram_serialize(id = 1)]
	pub created_at: i64,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	#[tangram_serialize(id = 3)]
	pub runner: Option<tg::runner::Id>,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientResponseOutput {
	#[tangram_serialize(id = 6)]
	AcquireLease(AcquireLeaseClientResponseOutput),

	#[tangram_serialize(id = 5)]
	Finish(FinishClientResponseOutput),

	#[tangram_serialize(id = 4)]
	Get(GetClientResponseOutput),

	#[tangram_serialize(id = 8)]
	GetChildren(GetChildrenClientResponseOutput),

	#[tangram_serialize(id = 0)]
	Open(OpenClientResponseOutput),

	#[tangram_serialize(id = 7)]
	ReleaseLease(ReleaseLeaseClientResponseOutput),

	#[tangram_serialize(id = 2)]
	Signal(SignalClientResponseOutput),

	#[tangram_serialize(id = 3)]
	Tty(TtyClientResponseOutput),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct AcquireLeaseClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub data: tg::process::Data,

	#[tangram_serialize(id = 1)]
	pub lease: Option<tg::process::Lease>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct FinishClientResponseOutput {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetClientResponseOutput {
	#[tangram_serialize(id = 1)]
	pub data: tg::process::Data,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub sync: Option<tg::sync::Key>,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct GetChildrenClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub children: Vec<tg::process::data::Child>,

	#[tangram_serialize(id = 1)]
	pub length: u64,

	#[tangram_serialize(id = 2)]
	pub status: tg::process::Status,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct OpenClientResponseOutput {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ReleaseLeaseClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub released: bool,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct SignalClientResponseOutput {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct TtyClientResponseOutput {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerMessage {
	#[tangram_serialize(id = 1)]
	Ack(ServerAck),

	#[tangram_serialize(id = 2)]
	Notification(ServerNotification),

	#[tangram_serialize(id = 0)]
	Request(ServerRequest),

	#[tangram_serialize(id = 3)]
	Response(ServerResponse),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ServerAck {
	#[tangram_serialize(id = 0)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerNotification {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
#[tangram_serialize(deny_unknown_fields)]
pub struct ServerRequest {
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 2)]
	pub arg: ServerRequestArg,

	#[tangram_serialize(id = 0)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(
	deny_unknown_fields,
	content = "value",
	rename_all = "snake_case",
	tag = "kind"
)]
pub enum ServerRequestArg {
	#[tangram_serialize(id = 6)]
	AcquireLease(AcquireLeaseServerRequestArg),

	#[tangram_serialize(id = 5)]
	Finish(FinishServerRequestArg),

	#[tangram_serialize(id = 4)]
	Get(GetServerRequestArg),

	#[tangram_serialize(id = 8)]
	GetChildren(GetChildrenServerRequestArg),

	#[tangram_serialize(id = 0)]
	Open(OpenServerRequestArg),

	#[tangram_serialize(id = 7)]
	ReleaseLease(ReleaseLeaseServerRequestArg),

	#[tangram_serialize(id = 2)]
	Signal(SignalServerRequestArg),

	#[tangram_serialize(id = 3)]
	Tty(TtyServerRequestArg),
}

#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct AcquireLeaseServerRequestArg {}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct FinishServerRequestArg {
	#[serde_as(deserialize_as = "Option<crate::error::data::ErrorArg>")]
	#[tangram_serialize(id = 0)]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 1)]
	pub exit: u8,
}

#[derive(
	Clone,
	Debug,
	Default,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct GetServerRequestArg {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct GetChildrenServerRequestArg {
	#[tangram_serialize(id = 1)]
	pub length: u64,

	#[tangram_serialize(id = 0)]
	pub position: u64,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct OpenServerRequestArg {
	#[tangram_serialize(id = 0)]
	pub arg: tg::process::stdio::read::Arg,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct ReleaseLeaseServerRequestArg {
	#[tangram_serialize(id = 0)]
	pub lease: tg::process::Lease,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct SignalServerRequestArg {
	#[tangram_serialize(id = 1, display, from_str)]
	pub signal: tg::process::signal::Signal,
}

#[serde_with::serde_as]
#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct TtyServerRequestArg {
	#[serde_as(deserialize_as = "crate::process::tty::SizeArg")]
	#[tangram_serialize(id = 1)]
	pub size: tg::process::tty::Size,
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ServerResponse {
	#[tangram_serialize(id = 1)]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 0)]
	pub id: String,

	#[tangram_serialize(id = 2)]
	pub output: Option<ServerResponseOutput>,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerResponseOutput {
	#[tangram_serialize(id = 0)]
	Finish(FinishServerResponseOutput),

	#[tangram_serialize(id = 2)]
	Start(StartServerResponseOutput),
}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct FinishServerResponseOutput {}

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct StartServerResponseOutput {}

#[derive(Clone, Copy, Debug)]
pub struct Config {
	pub event_capacity: usize,
	pub inbox_time_to_live: Duration,
	pub max_deliveries: usize,
	pub max_untracked_messages: usize,
	pub message_capacity: usize,
	pub resend_interval: Duration,
}

impl Config {
	pub fn validate(self) -> tg::Result<Self> {
		if self.event_capacity == 0 {
			return Err(tg::error!(
				"expected the event capacity to be greater than zero"
			));
		}
		if self.inbox_time_to_live.is_zero() {
			return Err(tg::error!("expected the inbox ttl to be greater than zero"));
		}
		if self.max_deliveries == 0 {
			return Err(tg::error!(
				"expected the maximum number of deliveries to be greater than zero"
			));
		}
		if self.max_untracked_messages == 0 {
			return Err(tg::error!(
				"expected the maximum number of untracked messages to be greater than zero"
			));
		}
		if self.message_capacity == 0 {
			return Err(tg::error!(
				"expected the message capacity to be greater than zero"
			));
		}
		if self.resend_interval.is_zero() {
			return Err(tg::error!(
				"expected the resend interval to be greater than zero"
			));
		}
		Ok(self)
	}
}

impl tg::Session {
	pub async fn try_get_process_control_stream(
		&self,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::control::Header,
				impl futures::Stream<Item = tg::Result<tg::process::control::ServerMessage>>
				+ Send
				+ 'static
				+ use<>,
			)>,
			tg::Error,
		>,
	> {
		let method = http::Method::POST;
		let path = "/processes/control";
		let uri = Uri::builder().path(path).build().unwrap();
		let max_frame_size = self.client().sync.max_frame_size;
		let body = crate::frame::encode(stream, max_frame_size);
		let affinity = crate::http::Affinity::Process(arg.id.clone());
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.extension(affinity)
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.header(http::header::CONTENT_TYPE, TANGRAM_CONTENT_TYPE)
			.header(tangram_http::body::arg::HEADER, "true")
			.arg_with_tangram(&arg, body)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = match self
			.send_attempt(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?
		{
			ControlFlow::Break(response) => response,
			ControlFlow::Continue(error) => {
				let error = tg::error!(!error, "failed to send the request");
				return Ok(ControlFlow::Continue(error));
			},
		};
		if response.status() == http::StatusCode::NOT_FOUND {
			return Ok(ControlFlow::Break(None));
		}
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let content_type = response
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()?;
		if content_type != Some(TANGRAM_CONTENT_TYPE.parse().unwrap()) {
			return Err(tg::error!(?content_type, "invalid content type"));
		}
		let Some((header, stream)) = crate::frame::decode_with_header(
			response.into_body(),
			self.client().http.max_header_length,
			max_frame_size,
		)
		.await?
		else {
			let error = tg::error!("the control stream ended before its header");
			return Ok(ControlFlow::Continue(error));
		};

		Ok(ControlFlow::Break(Some((header, stream))))
	}
}

impl Default for Config {
	fn default() -> Self {
		Self {
			event_capacity: 64,
			inbox_time_to_live: Duration::from_mins(1),
			max_deliveries: 64,
			max_untracked_messages: 256,
			message_capacity: 256,
			resend_interval: Duration::from_secs(1),
		}
	}
}

impl TryFrom<ServerMessage> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: ServerMessage) -> Result<Self, Self::Error> {
		let event = match value {
			ServerMessage::Ack(ack) => {
				let data = serde_json::to_string(&ack)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("ack".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Notification(notification) => {
				let data = serde_json::to_string(&notification)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("notification".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Request(request) => {
				let data = serde_json::to_string(&request)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("request".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Response(response) => {
				let data = serde_json::to_string(&response)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("response".to_owned()),
					..Default::default()
				}
			},
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for ServerMessage {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.event.as_deref() {
			Some("ack") => {
				let ack = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Ack(ack))
			},
			Some("notification") => {
				let notification = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Notification(notification))
			},
			Some("request") => {
				let request = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Request(request))
			},
			Some("response") => {
				let response = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Response(response))
			},
			Some("error") => {
				let error = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Err(error)
			},
			_ => Err(tg::error!("invalid message")),
		}
	}
}

impl TryFrom<ClientMessage> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: ClientMessage) -> Result<Self, Self::Error> {
		let event = match value {
			ClientMessage::Ack(ack) => {
				let data = serde_json::to_string(&ack)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("ack".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Notification(notification) => {
				let data = serde_json::to_string(&notification)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("notification".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Request(request) => {
				let data = serde_json::to_string(&request)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("request".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Response(response) => {
				let data = serde_json::to_string(&response)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("response".to_owned()),
					..Default::default()
				}
			},
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for ClientMessage {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.event.as_deref() {
			Some("ack") => {
				let ack = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Ack(ack))
			},
			Some("notification") => {
				let notification = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Notification(notification))
			},
			Some("request") => {
				let request = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Request(request))
			},
			Some("response") => {
				let response = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Response(response))
			},
			Some("error") => {
				let error = serde_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Err(error)
			},
			_ => Err(tg::error!("invalid message")),
		}
	}
}
