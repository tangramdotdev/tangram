use {std::collections::BTreeSet, tangram_client::prelude::*};

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Notification {
	#[tangram_serialize(id = 0)]
	BorrowableCapacity(BorrowableCapacityNotification),

	#[tangram_serialize(id = 1)]
	Heartbeat(HeartbeatNotification),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct BorrowableCapacityNotification {
	#[tangram_serialize(id = 0)]
	pub available: bool,

	#[tangram_serialize(id = 1)]
	pub capacity: tg::runner::Capacity,

	#[tangram_serialize(id = 2)]
	pub heartbeat_index: u64,

	#[tangram_serialize(id = 3)]
	pub parent: tg::sandbox::Id,

	#[tangram_serialize(id = 4)]
	pub runner: tg::runner::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct HeartbeatAcknowledgement {
	#[tangram_serialize(id = 2)]
	pub offers: std::collections::BTreeSet<String>,

	#[tangram_serialize(id = 0)]
	pub connection: u64,

	#[tangram_serialize(id = 1)]
	pub heartbeat_index: u64,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct HeartbeatNotification {
	#[tangram_serialize(id = 0)]
	pub capacity: tg::runner::control::Capacity,

	#[tangram_serialize(id = 1)]
	pub connection: u64,

	#[tangram_serialize(id = 2)]
	pub heartbeat_index: u64,

	#[tangram_serialize(id = 3)]
	pub runner: tg::runner::Id,

	#[tangram_serialize(id = 4)]
	pub sandboxes: BTreeSet<tg::sandbox::Id>,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum RequestArg {
	#[tangram_serialize(id = 1)]
	AddRunner(AddRunnerRequestArg),

	#[tangram_serialize(id = 9)]
	AddSandboxParent(AddSandboxParentRequestArg),

	#[tangram_serialize(id = 11)]
	DeleteRunner(DeleteRunnerRequestArg),

	#[tangram_serialize(id = 3)]
	DequeueSandbox(DequeueSandboxRequestArg),

	#[tangram_serialize(id = 4)]
	DestroyRunnerSandbox(DestroyRunnerSandboxRequestArg),

	#[tangram_serialize(id = 6)]
	EnqueueSandbox(EnqueueSandboxRequestArg),

	#[tangram_serialize(id = 13)]
	FinishRunnerProcesses(FinishRunnerProcessesRequestArg),

	#[tangram_serialize(id = 14)]
	RecordRunnerSandboxDestruction(RecordRunnerSandboxDestructionRequestArg),

	#[tangram_serialize(id = 8)]
	RemoveRunner(RemoveRunnerRequestArg),

	#[tangram_serialize(id = 12)]
	RunnerBootEnded(RunnerBootEndedRequestArg),

	#[tangram_serialize(id = 10)]
	RunnerSandboxCreated(RunnerSandboxCreatedRequestArg),
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum ResponseOutput {
	#[tangram_serialize(id = 1)]
	AddRunner(AddRunnerResponseOutput),

	#[tangram_serialize(id = 9)]
	AddSandboxParent(AddSandboxParentResponseOutput),

	#[tangram_serialize(id = 11)]
	DeleteRunner(DeleteRunnerResponseOutput),

	#[tangram_serialize(id = 3)]
	DequeueSandbox(DequeueSandboxResponseOutput),

	#[tangram_serialize(id = 4)]
	DestroyRunnerSandbox(DestroyRunnerSandboxResponseOutput),

	#[tangram_serialize(id = 6)]
	EnqueueSandbox(EnqueueSandboxResponseOutput),

	#[tangram_serialize(id = 13)]
	FinishRunnerProcesses(FinishRunnerProcessesResponseOutput),

	#[tangram_serialize(id = 14)]
	RecordRunnerSandboxDestruction(RecordRunnerSandboxDestructionResponseOutput),

	#[tangram_serialize(id = 8)]
	RemoveRunner(RemoveRunnerResponseOutput),

	#[tangram_serialize(id = 12)]
	RunnerBootEnded(RunnerBootEndedResponseOutput),

	#[tangram_serialize(id = 10)]
	RunnerSandboxCreated(RunnerSandboxCreatedResponseOutput),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct AddRunnerRequestArg {
	#[tangram_serialize(id = 0)]
	pub capacity: tg::runner::control::Capacity,

	/// Whether this is the first connection of the runner's program since it started, in which case the scheduler ends the boots that the index records on the runner and that the runner does not report, and decides the unanswered offers to the runner from the index.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "std::ops::Not::not")]
	pub first: bool,

	#[tangram_serialize(id = 1)]
	pub host: String,

	#[tangram_serialize(id = 3)]
	pub runner: tg::runner::Id,

	/// The boots that the runner holds, which a restarted scheduler treats as placed.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Vec::is_empty")]
	pub sandboxes: Vec<tg::runner::control::ArgSandbox>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct AddRunnerResponseOutput {
	/// The reported boots that the runner abandons, because the scheduler ended them when it declared the runner dead, so that the runner writes nothing more for them.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Vec::is_empty")]
	pub abandon: Vec<tg::runner::control::AbandonBoot>,

	/// The number that the scheduler gave the runner's connection, which it keeps only in memory and which the runner's messages carry.
	#[tangram_serialize(id = 5)]
	pub connection: u64,

	#[tangram_serialize(id = 0)]
	pub runner: tg::runner::Id,

	#[tangram_serialize(id = 1)]
	pub scheduler: tg::scheduler::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RemoveRunnerRequestArg {
	#[tangram_serialize(id = 0)]
	pub connection: u64,

	#[tangram_serialize(id = 1)]
	pub runner: tg::runner::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RemoveRunnerResponseOutput {
	#[tangram_serialize(id = 0)]
	pub runner: tg::runner::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct AddSandboxParentRequestArg {
	/// The sandbox whose process waits for the queued sandbox's process.
	#[tangram_serialize(id = 0)]
	pub parent: tg::sandbox::Id,

	#[tangram_serialize(id = 1)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct AddSandboxParentResponseOutput {
	/// The capacity of the sandbox, which is absent if the scheduler does not hold the sandbox's boot.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<tg::runner::Capacity>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DequeueSandboxRequestArg {
	#[tangram_serialize(id = 0)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DequeueSandboxResponseOutput {
	#[tangram_serialize(id = 0)]
	pub dequeued: bool,
}

/// A runner's report of a sandbox that it started on the shortcut path, which the scheduler then knows.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RunnerSandboxCreatedRequestArg {
	#[tangram_serialize(id = 0)]
	pub boot: u64,

	#[tangram_serialize(id = 1)]
	pub connection: u64,

	/// The proof that the runner derived the sandbox's ID.
	#[tangram_serialize(id = 4)]
	pub proof: tg::sandbox::id::Proof,

	#[tangram_serialize(id = 2)]
	pub runner: tg::runner::Id,

	#[tangram_serialize(id = 3)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RunnerSandboxCreatedResponseOutput {
	/// The scheduler's request that the runner send the report again later, because the report came on a connection that a reconnect replaced or the scheduler cannot authorize it yet.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub retry: Option<tg::control::Retry>,
}

/// A deletion of a runner, which its scheduler declares dead, and whose boots it ends.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DeleteRunnerRequestArg {
	#[tangram_serialize(id = 0)]
	pub runner: tg::runner::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DeleteRunnerResponseOutput {}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroyRunnerSandboxRequestArg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 1)]
	pub runner: tg::runner::Id,

	#[tangram_serialize(id = 2)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct DestroyRunnerSandboxResponseOutput {}

/// A runner's report that a boot that it held ended, which the scheduler authorizes from its memory of the boot and records.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RunnerBootEndedRequestArg {
	#[tangram_serialize(id = 0)]
	pub end: tg::runner::control::BootEndedClientRequestArg,

	#[tangram_serialize(id = 1)]
	pub runner: tg::runner::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RunnerBootEndedResponseOutput {
	/// The scheduler's request that the runner send the report again later, because the scheduler cannot authorize it yet.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub retry: Option<tg::control::Retry>,
}

/// A runner's report of processes that it accepted for a boot and that cannot run, which the scheduler authorizes from its memory of the boot and of the processes that it offered into the boot.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct FinishRunnerProcessesRequestArg {
	#[tangram_serialize(id = 0)]
	pub finish: tg::runner::control::FinishProcessesClientRequestArg,

	#[tangram_serialize(id = 1)]
	pub runner: tg::runner::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct FinishRunnerProcessesResponseOutput {
	/// The scheduler's request that the runner send the report again later, because the scheduler cannot authorize it yet.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub retry: Option<tg::control::Retry>,
}

/// A runner's report that it removed the directory of a destroying sandbox, which the scheduler authorizes from its memory of the removal that it asked of the runner.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RecordRunnerSandboxDestructionRequestArg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::error::Data>,

	#[tangram_serialize(id = 1)]
	pub runner: tg::runner::Id,

	#[tangram_serialize(id = 2)]
	pub sandbox: tg::sandbox::Id,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct RecordRunnerSandboxDestructionResponseOutput {
	/// Whether the index records the sandbox as destroyed by this report.
	#[tangram_serialize(id = 0)]
	pub destroyed: bool,

	/// The scheduler's request that the runner send the report again later, because the scheduler cannot authorize it yet.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub retry: Option<tg::control::Retry>,
}

#[derive(
	Clone,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct EnqueueSandboxRequestArg {
	#[tangram_serialize(id = 0)]
	pub arg: tg::sandbox::create::Arg,

	/// The boot to start, which is zero when the request creates the sandbox.
	#[deser(default)]
	#[tangram_serialize(default, id = 1)]
	pub boot: u64,

	#[tangram_serialize(id = 2)]
	pub created_at: i64,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[deser(default, skip_serializing_if = tg::Principal::is_root)]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	/// The owner and its ancestors, which the enqueuing server reads, so that the scheduler can match the sandbox to the runners of its owner's ancestors.
	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[tangram_serialize(default, id = 12, skip_serializing_if = "Vec::is_empty")]
	pub owner_ancestors: Vec<tg::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::sandbox::Id>,

	/// The last allocation, whose storage the runner keeps until it accepts the next boot.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 14, skip_serializing_if = "Option::is_none")]
	pub previous_allocation: Option<tg::runner::Capacity>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub process: Option<tg::runner::control::Process>,

	/// Whether the process is public, so that the scheduler writes the public permission with the queued process.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[tangram_serialize(default, id = 13, skip_serializing_if = "std::ops::Not::not")]
	pub public: bool,

	/// The runner that the sandbox must start on, because its data is on that runner.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "Option::is_none")]
	pub runner: Option<tg::runner::Id>,

	#[tangram_serialize(id = 8)]
	pub sandbox: tg::sandbox::Id,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 9, skip_serializing_if = "Option::is_none")]
	pub scheduler: Option<tg::scheduler::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 11, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(rename_all = "snake_case")]
pub enum EnqueueSandboxResponseOutput {
	/// The scheduler accepted the sandbox.
	#[tangram_serialize(id = 0)]
	Enqueued,

	/// The scheduler's queue is full, so it did nothing, and the sender may ask again.
	#[tangram_serialize(id = 3)]
	Full,

	/// The scheduler did not start the sandbox's next boot, because the sandbox is no longer stopped at the boot before it.
	#[tangram_serialize(id = 2)]
	Superseded,

	/// The scheduler does not accept the sandbox's host, so it did nothing, and the sender may ask another scheduler.
	#[tangram_serialize(id = 1)]
	Unplaceable,
}

/// Create the data of a sandbox from its enqueued request.
#[must_use]
pub fn sandbox_data(
	request: &EnqueueSandboxRequestArg,
	status: tg::sandbox::Status,
) -> tg::sandbox::Data {
	tg::sandbox::Data {
		allocation: request.previous_allocation,
		boot: request.boot,
		cpu: request.arg.cpu,
		creator: request.creator.clone(),
		error: None,
		expires_at: None,
		hostname: request.arg.hostname.clone(),
		id: request.sandbox.clone(),
		memory: request.arg.memory,
		mounts: request.arg.mounts.clone(),
		network: request.arg.network.clone(),
		owner: request.owner.clone(),
		status,
		stopped_at: None,
		storage: request.arg.storage,
		time_to_live: request.arg.time_to_live,
		time_to_stop: request.arg.time_to_stop,
		usage: None,
	}
}

#[must_use]
pub fn runner_heartbeat_subject(scheduler: &tg::scheduler::Id, runner: &tg::runner::Id) -> String {
	format!("schedulers.{scheduler}.runners.{runner}.heartbeat")
}

#[must_use]
pub fn scheduler_notification_subject(scheduler: &tg::scheduler::Id) -> String {
	format!("schedulers.{scheduler}.notifications")
}

impl tangram_messenger::Payload for HeartbeatAcknowledgement {
	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error> {
		tangram_serialize::from_slice(&bytes).map_err(tangram_messenger::Error::deserialization)
	}

	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		tangram_serialize::to_vec(self)
			.map(Into::into)
			.map_err(tangram_messenger::Error::serialization)
	}
}

impl tangram_messenger::Payload for Notification {
	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error> {
		tangram_serialize::from_slice(&bytes).map_err(tangram_messenger::Error::deserialization)
	}

	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		tangram_serialize::to_vec(self)
			.map(Into::into)
			.map_err(tangram_messenger::Error::serialization)
	}
}
