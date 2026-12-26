use {
	crate::prelude::*,
	futures::stream::BoxStream,
	serde_with::{DurationSecondsWithFrac, serde_as},
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		time::Duration,
	},
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_uri::Uri,
	tangram_util::serde::is_default,
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.runner-control";

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientMessage {
	#[tangram_serialize(id = 0)]
	Ack(ClientAck),

	#[tangram_serialize(id = 1)]
	Notification(ClientNotification),

	#[tangram_serialize(id = 2)]
	Request(ClientRequest),

	#[tangram_serialize(id = 3)]
	Response(ClientResponse),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerMessage {
	#[tangram_serialize(id = 0)]
	Ack(ServerAck),

	#[tangram_serialize(id = 1)]
	Request(ServerRequest),

	#[tangram_serialize(id = 2)]
	Response(ServerResponse),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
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
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientNotification {
	/// The last message of a runner that shuts down, after which the server removes the runner at once.
	#[tangram_serialize(id = 2)]
	End,

	#[tangram_serialize(id = 0)]
	Heartbeat(HeartbeatClientNotification),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[tangram_serialize(deny_unknown_fields)]
pub struct ClientRequest {
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 0)]
	pub arg: ClientRequestArg,

	#[tangram_serialize(id = 1)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientRequestArg {
	#[tangram_serialize(id = 5)]
	BootEnded(BootEndedClientRequestArg),

	#[tangram_serialize(id = 0)]
	DestroySandbox(DestroySandboxClientRequestArg),

	#[tangram_serialize(id = 6)]
	DestroyStoppedSandbox(DestroyStoppedSandboxClientRequestArg),

	#[tangram_serialize(id = 4)]
	FinishProcesses(FinishProcessesClientRequestArg),

	#[tangram_serialize(id = 2)]
	ReportSandboxUsage(ReportSandboxUsageClientRequestArg),

	#[tangram_serialize(id = 3)]
	SandboxCreated(SandboxCreatedClientRequestArg),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ClientResponse {
	#[tangram_serialize(id = 0)]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 1)]
	pub id: String,

	#[tangram_serialize(id = 2)]
	pub output: Option<ClientResponseOutput>,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ClientResponseOutput {
	#[tangram_serialize(id = 1)]
	DestroySandbox(DestroySandboxClientResponseOutput),

	#[tangram_serialize(id = 0)]
	OfferBoot(OfferBootClientResponseOutput),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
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
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[tangram_serialize(deny_unknown_fields)]
pub struct ServerRequest {
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 0)]
	pub arg: ServerRequestArg,

	#[tangram_serialize(id = 1)]
	pub id: String,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerRequestArg {
	#[tangram_serialize(id = 1)]
	DestroySandbox(DestroySandboxServerRequestArg),

	#[tangram_serialize(id = 0)]
	OfferBoot(OfferBootServerRequestArg),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ServerResponse {
	#[tangram_serialize(id = 0)]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 1)]
	pub id: String,

	#[tangram_serialize(id = 2)]
	pub output: Option<ServerResponseOutput>,

	/// The server's request that the runner send the request again later, because the server cannot decide it yet, such as a report of a boot that a restarted scheduler does not know until it recovers.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub retry: Option<tg::control::Retry>,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ServerResponseOutput {
	#[tangram_serialize(id = 5)]
	BootEnded(BootEndedServerResponseOutput),

	#[tangram_serialize(id = 0)]
	DestroySandbox(DestroySandboxServerResponseOutput),

	#[tangram_serialize(id = 6)]
	DestroyStoppedSandbox(DestroyStoppedSandboxServerResponseOutput),

	#[tangram_serialize(id = 4)]
	FinishProcesses(FinishProcessesServerResponseOutput),

	#[tangram_serialize(id = 2)]
	ReportSandboxUsage(ReportSandboxUsageServerResponseOutput),

	#[tangram_serialize(id = 3)]
	SandboxCreated(SandboxCreatedServerResponseOutput),
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[tangram_serialize(deny_unknown_fields)]
pub struct HeartbeatClientNotification {
	#[tangram_serialize(deserialize_with = "crate::request::deserialize", id = 0)]
	pub capacity: Capacity,

	#[tangram_serialize(id = 1)]
	pub index: u64,

	#[tangram_serialize(id = 2)]
	pub sandboxes: BTreeSet<tg::sandbox::Id>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Capacity {
	#[tangram_serialize(id = 0)]
	pub available: tg::runner::Capacity,

	/// The maximum number of hardware threads that one sandbox can use.
	#[tangram_serialize(id = 1)]
	pub cpu_limit: u64,

	/// The maximum overcommit factor for each resource.
	#[tangram_serialize(id = 2)]
	pub overcommit: tg::runner::Overcommit,

	#[tangram_serialize(id = 3)]
	pub total: tg::runner::Capacity,
}

#[derive(
	Clone,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Process {
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 10, skip_serializing_if = "is_default")]
	pub cacheable: bool,

	#[deser(default, skip_serializing_if = tg::process::Checksum::is_empty)]
	#[serde(default, skip_serializing_if = "tg::process::Checksum::is_empty")]
	#[tangram_serialize(
		default,
		id = 11,
		skip_serializing_if = "tg::process::Checksum::is_empty"
	)]
	pub checksum: tg::process::Checksum,

	#[tangram_serialize(id = 12)]
	pub command: tg::Either<Box<tg::command::Data>, tg::command::Id>,

	/// The paths supplied for the command roots.
	#[deser(default, skip_serializing_if = BTreeMap::is_empty)]
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	#[tangram_serialize(default, id = 24, skip_serializing_if = "BTreeMap::is_empty")]
	pub command_ancestors: BTreeMap<tg::object::Id, Vec<tg::Id>>,

	/// The permissions the spawner proved on the command roots.
	#[tangram_serialize(id = 9)]
	pub command_permissions: BTreeMap<tg::object::Id, tg::authorization::permission::object::Set>,

	#[tangram_serialize(id = 13)]
	pub created_at: i64,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 14, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 15, skip_serializing_if = "Option::is_none")]
	pub debug: Option<tg::process::Debug>,

	#[tangram_serialize(id = 16)]
	pub host: String,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::process::Id>,

	#[tangram_serialize(id = 6)]
	pub lease: tg::process::Lease,

	/// The leases that callers acquired from the scheduler while the process was queued.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 7, default, skip_serializing_if = "Vec::is_empty")]
	pub leases: Vec<tg::process::Lease>,

	/// Whether the queued write links the process to its parent. A candidate racing a cache lookup waits until the spawn chooses a child.
	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(id = 8, default, skip_serializing_if = "is_default")]
	pub link_parent: bool,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "is_default")]
	pub name: tg::Name,

	/// The stdio opens that the runner services when the process starts, as if each arrived over process control.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(id = 2, default, skip_serializing_if = "Vec::is_empty")]
	pub open: Vec<tg::process::control::ServerRequest>,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(default, id = 17, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 4, default, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::process::Id>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 18, skip_serializing_if = "is_default")]
	pub retry: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 19, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<tg::sandbox::Id>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 20, skip_serializing_if = "is_default")]
	pub stderr: tg::process::Stdio,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 21, skip_serializing_if = "is_default")]
	pub stdin: tg::process::Stdio,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 22, skip_serializing_if = "is_default")]
	pub stdout: tg::process::Stdio,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 5, default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 23, skip_serializing_if = "Option::is_none")]
	pub tty: Option<tg::process::Tty>,
}

#[derive(
	Clone,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct OfferBootServerRequestArg {
	#[tangram_serialize(id = 0)]
	pub arg: tg::sandbox::create::Arg,

	/// The boot to start, which is zero when the request creates the sandbox.
	#[deser(default, skip_serializing_if = tangram_util::serde::is_default)]
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 9,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub boot: u64,

	#[tangram_serialize(id = 2)]
	pub capacity: tg::runner::Capacity,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	/// The parent whose capacity the sandbox borrows, if it borrows.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "Option::is_none")]
	pub lender: Option<tg::sandbox::Id>,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[serde(default, skip_serializing_if = "tg::Principal::is_root")]
	#[tangram_serialize(id = 8, default, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 4, default, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::sandbox::Id>,

	/// Whether the index records the sandbox on the runner, because the sandbox was on the runner at an earlier boot, so that a start without the sandbox's files fails instead of creating an empty sandbox.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	#[tangram_serialize(id = 12, default, skip_serializing_if = "std::ops::Not::not")]
	pub placed: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 5, default, skip_serializing_if = "Option::is_none")]
	pub process: Option<Process>,

	#[tangram_serialize(id = 6)]
	pub sandbox: tg::sandbox::Id,

	/// The number of the runner's first write of the boot, which follows the scheduler's writes of the boot.
	#[deser(default, skip_serializing_if = tangram_util::serde::is_default)]
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		id = 11,
		default,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub sequence: u64,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 7, default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct OfferBootClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub answer: Answer,
}

/// A runner's answer to an offer of a boot.
#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Answer {
	/// The runner abandoned the boot or a later boot of the sandbox replaced it, so the runner never holds it again and its holder ended it.
	#[tangram_serialize(id = 0)]
	Ended,

	/// The runner does not take the boot, so the scheduler holds it again.
	#[tangram_serialize(id = 1)]
	No,

	/// The runner holds the boot.
	#[tangram_serialize(id = 2)]
	Yes,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroySandboxClientRequestArg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::Either<tg::error::Data, tg::error::Id>>,

	#[tangram_serialize(id = 0)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroySandboxServerResponseOutput {
	#[tangram_serialize(id = 0)]
	pub destroyed: bool,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroySandboxServerRequestArg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 0)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroySandboxClientResponseOutput {
	#[tangram_serialize(id = 0)]
	pub destroyed: bool,
}

/// A runner's request to destroy a sandbox that is stopped at a boot on the runner, such as one whose ttl expired, which the index applies only while the sandbox is still stopped at the boot.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroyStoppedSandboxClientRequestArg {
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	#[tangram_serialize(id = 1)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroyStoppedSandboxServerResponseOutput {
	/// Whether the index recorded the sandbox as destroying, which hands the removal of its directory to its scheduler.
	#[tangram_serialize(id = 0)]
	pub destroying: bool,
}

/// A runner's report of a sandbox that it started on the shortcut path, so that the runner's scheduler knows the sandbox and sends the spawns into it.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct SandboxCreatedClientRequestArg {
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	/// The proof that the runner derived the sandbox's ID.
	#[tangram_serialize(id = 2)]
	pub proof: tg::sandbox::id::Proof,

	#[tangram_serialize(id = 1)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct SandboxCreatedServerResponseOutput {}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ReportSandboxUsageClientRequestArg {
	/// The sandboxes with directories that the runner does not hold, which the report covers.
	#[tangram_serialize(id = 0)]
	pub sandboxes: Vec<ReportSandboxUsageClientRequestSandbox>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ReportSandboxUsageClientRequestSandbox {
	/// The boot of the sandbox in the runner's local record, after whose stop the runner measured the usage.
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	#[tangram_serialize(id = 1)]
	pub sandbox: tg::sandbox::Id,

	/// The storage usage of the stopped directory since the boot ended, if the runner measured it.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub usage: Option<tg::sandbox::Usage>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ReportSandboxUsageServerResponseOutput {
	/// What the runner does with each sandbox of the report, in the report's order.
	#[tangram_serialize(id = 0)]
	pub sandboxes: Vec<ReportSandboxUsageServerResponseSandbox>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ReportSandboxUsageServerResponseSandbox {
	#[tangram_serialize(id = 0)]
	pub action: StoppedSandboxAction,

	#[tangram_serialize(id = 1)]
	pub sandbox: tg::sandbox::Id,
}

/// What a runner does with the directory of a sandbox that it reported.
#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum StoppedSandboxAction {
	/// Keep the directory.
	#[tangram_serialize(id = 0)]
	Keep,

	/// Remove the directory, and report the sandbox's destruction if the index records the sandbox as destroying or destroyed.
	#[tangram_serialize(id = 1)]
	Remove(StoppedSandboxRemoval),
}

/// The reason that a runner removes the directory of a sandbox.
#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum StoppedSandboxRemoval {
	/// The index records the sandbox as destroyed.
	#[tangram_serialize(id = 0)]
	Destroyed,

	/// The index records the sandbox as destroying, and the directory is all that is left of it.
	#[tangram_serialize(id = 1)]
	Destroying,

	/// The index does not record the sandbox on the runner, so the runner removes the directory without reporting a destruction.
	#[tangram_serialize(id = 2)]
	Unrecorded,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct FinishProcessesClientRequestArg {
	/// The boot that the scheduler offered the processes into.
	#[tangram_serialize(id = 2)]
	pub boot: u64,

	#[tangram_serialize(id = 0)]
	pub error: tg::Either<tg::error::Data, tg::error::Id>,

	/// The processes that the runner accepted and that cannot run, from the runner's memory, which the server finishes as failed with the error if the scheduler offered them into the boot.
	#[tangram_serialize(id = 1)]
	pub processes: Vec<Process>,

	#[tangram_serialize(id = 3)]
	pub sandbox: tg::sandbox::Id,

	/// The number of the finishes among the runner's writes of the boot.
	#[deser(default, skip_serializing_if = tangram_util::serde::is_default)]
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 4,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub sequence: u64,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct FinishProcessesServerResponseOutput {}

/// A runner's report that a boot that it held ended, which left its sandbox stopped or destroyed, which the runner sends after a server accepted the finish of every process of the boot.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct BootEndedClientRequestArg {
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	#[tangram_serialize(id = 1)]
	pub created_at: i64,

	/// The sandbox's data at the end of the boot, with its status and error.
	#[tangram_serialize(id = 2)]
	pub data: tg::sandbox::get::Output,

	/// The processes of the boot.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Vec::is_empty")]
	pub processes: Vec<tg::process::Id>,

	/// The proof that the runner derived the sandbox's ID, for a sandbox that the runner started on the shortcut path.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub proof: Option<tg::sandbox::id::Proof>,

	/// Whether the runner recorded the end at the sandbox's home through the boot's control stream, in which case the server does not record it again.
	#[deser(default, skip_serializing_if = tangram_util::serde::is_default)]
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 8,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub recorded: bool,

	#[tangram_serialize(id = 5)]
	pub sandbox: tg::sandbox::Id,

	/// The number of the end among the runner's writes of the boot.
	#[deser(default, skip_serializing_if = tangram_util::serde::is_default)]
	#[serde(default, skip_serializing_if = "tangram_util::serde::is_default")]
	#[tangram_serialize(
		default,
		id = 6,
		skip_serializing_if = "tangram_util::serde::is_default"
	)]
	pub sequence: u64,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct BootEndedServerResponseOutput {}

#[serde_as]
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	/// Whether this is the first connection of the runner's program since it started, in which case the scheduler ends the boots that the runner no longer holds.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "std::ops::Not::not")]
	pub first: bool,

	#[tangram_serialize(id = 0)]
	pub heartbeat: HeartbeatClientNotification,

	#[tangram_serialize(id = 1)]
	pub host: String,

	#[tangram_serialize(id = 2)]
	pub id: tg::runner::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	/// The boots that the runner holds.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Vec::is_empty")]
	pub sandboxes: Vec<ArgSandbox>,

	#[deser(as = deser::adapters::Seconds<f64>)]
	#[serde_as(as = "DurationSecondsWithFrac")]
	#[tangram_serialize(id = 4)]
	#[deser(alias = "scheduler_ttl")]
	#[serde(alias = "scheduler_ttl")]
	pub scheduler_time_to_live: Duration,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ArgSandbox {
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	#[tangram_serialize(id = 1)]
	pub id: tg::sandbox::Id,

	/// The processes that the sandbox's scheduler offered into the boot and that the runner holds, which a restarted scheduler cancels if the index does not have them.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Vec::is_empty")]
	pub processes: Vec<tg::process::Id>,

	/// The proof that the runner derived the sandbox's ID, for a boot that the runner started on the shortcut path, which a restarted scheduler does not cancel although the index may not have it yet.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub proof: Option<tg::sandbox::id::Proof>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Header {
	/// The reported boots that the runner abandons, because the scheduler ended them when it declared the runner dead, so that the runner writes nothing more for them.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Vec::is_empty")]
	pub abandon: Vec<AbandonBoot>,

	/// How long the scheduler keeps the runner after its last heartbeat, after which the scheduler no longer sends the runner a request again.
	#[deser(as = deser::adapters::Seconds<f64>)]
	#[serde_as(as = "DurationSecondsWithFrac")]
	#[tangram_serialize(id = 2)]
	#[deser(alias = "runner_ttl")]
	#[serde(alias = "runner_ttl")]
	pub runner_time_to_live: Duration,

	#[tangram_serialize(id = 1)]
	pub scheduler: tg::scheduler::Id,

	#[tangram_serialize(id = 3)]
	pub sync: tg::Nonce,
}

/// A boot that the scheduler ended because it declared the runner dead, which the runner abandons.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct AbandonBoot {
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	#[tangram_serialize(id = 1)]
	pub id: tg::sandbox::Id,
}

impl Process {
	#[must_use]
	pub fn to_data(&self, id: &tg::process::Id) -> tg::process::Data {
		tg::process::Data {
			cacheable: self.cacheable,
			checksum: self.checksum.clone(),
			command: self.command.clone(),
			created_at: self.created_at,
			creator: self.creator.clone(),
			debug: self.debug.clone(),
			error: None,
			exit: None,
			finished_at: None,
			host: self.host.clone(),
			id: id.clone(),
			log: None,
			output: None,
			owner: self.owner.clone(),
			retry: self.retry,
			sandbox: self.sandbox.clone(),
			started_at: None,
			status: tg::process::Status::Queued,
			stderr: self.stderr.clone(),
			stdin: self.stdin.clone(),
			stdout: self.stdout.clone(),
			tty: self.tty,
		}
	}
}

impl tg::Session {
	pub async fn get_runner_control_stream(
		&self,
		arg: tg::runner::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::runner::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::runner::control::Header,
				impl futures::Stream<Item = tg::Result<tg::runner::control::ServerMessage>>
				+ Send
				+ 'static
				+ use<>,
			),
			tg::Error,
		>,
	> {
		let method = http::Method::POST;
		let uri = Uri::builder().path("/runners/control").build().unwrap();
		let max_frame_size = self.client().sync.max_frame_size;
		let body = crate::frame::encode(stream, max_frame_size);
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.header(http::header::CONTENT_TYPE, TANGRAM_CONTENT_TYPE)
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

		// Decode the response, which ends early if the connection is lost.
		let Some((header, stream)) = crate::frame::decode_with_header(
			response.into_body(),
			self.client().http.max_header_length,
			max_frame_size,
		)
		.await?
		else {
			let error = tg::error!("the runner control stream ended before its header");
			return Ok(ControlFlow::Continue(error));
		};

		Ok(ControlFlow::Break((header, stream)))
	}
}

impl TryFrom<ClientMessage> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: ClientMessage) -> Result<Self, Self::Error> {
		let event = match value {
			ClientMessage::Ack(ack) => {
				let data = deser_json::to_string(&ack)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("ack".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Notification(notification) => {
				let data = deser_json::to_string(&notification)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("notification".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Request(request) => {
				let data = deser_json::to_string(&request)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("request".to_owned()),
					..Default::default()
				}
			},
			ClientMessage::Response(response) => {
				let data = deser_json::to_string(&response)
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
				let ack = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Ack(ack))
			},
			Some("notification") => {
				let notification = tangram_http::request::json()
					.from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Notification(notification))
			},
			Some("request") => {
				let request = tangram_http::request::json()
					.from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Request(request))
			},
			Some("response") => {
				let response = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Response(response))
			},
			Some("error") => {
				let error = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Err(error)
			},
			_ => Err(tg::error!("invalid message")),
		}
	}
}

impl TryFrom<ServerMessage> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: ServerMessage) -> Result<Self, Self::Error> {
		let event = match value {
			ServerMessage::Request(request) => {
				let data = deser_json::to_string(&request)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("request".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Ack(ack) => {
				let data = deser_json::to_string(&ack)
					.map_err(|error| tg::error!(!error, "failed to serialize the message"))?;
				tangram_http::sse::Event {
					data,
					event: Some("ack".to_owned()),
					..Default::default()
				}
			},
			ServerMessage::Response(response) => {
				let data = deser_json::to_string(&response)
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
				let ack = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Ack(ack))
			},
			Some("request") => {
				let request = tangram_http::request::json()
					.from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Request(request))
			},
			Some("response") => {
				let response = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Ok(Self::Response(response))
			},
			Some("error") => {
				let error = deser_json::from_str(&value.data)
					.map_err(|error| tg::error!(!error, "failed to deserialize the message"))?;
				Err(error)
			},
			_ => Err(tg::error!("invalid message")),
		}
	}
}
