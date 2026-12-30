use tangram_client::prelude::*;

pub type Receiver = tokio::sync::mpsc::Receiver<(Request, ResponseSender)>;
pub type ResponseSender = tokio::sync::oneshot::Sender<tg::Result<Response>>;
pub type Sender = tokio::sync::mpsc::Sender<(Request, ResponseSender)>;

pub enum Request {
	AncestorPaths(Box<crate::ancestors::Paths>),
	CaptureBatch {
		batch_size: usize,
		partition_end: u64,
		partition_start: u64,
	},
	ContainsIds {
		ids: Vec<tg::Id>,
	},
	GetIndexers,
	GetPermissions {
		args: Vec<crate::permission::get::Arg>,
	},
	GetRunnerPushes {
		runner: tg::runner::Id,
	},
	GetRunnerSandboxes {
		runner: tg::runner::Id,
	},
	GetSchedulerProcesses {
		scheduler: tg::scheduler::Id,
	},
	GetSchedulerRunners {
		scheduler: tg::scheduler::Id,
	},
	GetSchedulerSandboxes {
		scheduler: tg::scheduler::Id,
	},
	GetSchedulers,
	GetSubjectsForPrincipal {
		principal: tg::Principal,
	},
	GetTransactionId,
	ListChildren {
		args: Vec<crate::list::Arg>,
		principal: tg::Principal,
	},
	ListProcessesForCreator {
		arg: crate::process::list::Arg,
	},
	ListProcessesForOwner {
		arg: crate::process::list::Arg,
	},
	ListSandboxIds {
		after: Option<tg::sandbox::Id>,
		limit: usize,
	},
	ListSandboxesForCreator {
		arg: crate::sandbox::list::Arg,
	},
	ListSandboxesForOwner {
		arg: crate::sandbox::list::Arg,
	},
	ProcessHasAncestor {
		ancestor: tg::process::Id,
		process: tg::process::Id,
	},
	TryGetAncestors {
		id: tg::Id,
	},
	TryGetCachedProcesses {
		command: tg::object::Id,
	},
	TryGetCheckouts {
		ids: Vec<tg::Id>,
	},
	TryGetGroups {
		ids: Vec<tg::group::Id>,
	},
	TryGetIdsForSpecifiers {
		specifiers: Vec<tg::Specifier>,
	},
	TryGetIndexer(crate::indexer::get::Arg),
	TryGetObjectChildren {
		id: tg::object::Id,
	},
	TryGetObjects {
		ids: Vec<tg::object::Id>,
	},
	TryGetOldestUpdateTransactionId {
		kind: crate::update::Kind,
		now: jiff::Timestamp,
	},
	TryGetOrganizations {
		ids: Vec<tg::organization::Id>,
	},
	TryGetProcessChildren {
		id: tg::process::Id,
		length: u64,
		position: std::io::SeekFrom,
	},
	TryGetProcessChildrenAndObjects {
		id: tg::process::Id,
	},
	TryGetProcessChildrenCount {
		id: tg::process::Id,
	},
	TryGetProcesses {
		ids: Vec<tg::process::Id>,
	},
	TryGetProcessesWithData {
		ids: Vec<tg::process::Id>,
	},
	TryGetRunner {
		runner: tg::runner::Id,
	},
	TryGetRunnerScheduler {
		runner: tg::runner::Id,
	},
	TryGetSandboxProcesses {
		id: tg::sandbox::Id,
		length: u64,
		position: std::io::SeekFrom,
	},
	TryGetSandboxProcessesCount {
		id: tg::sandbox::Id,
	},
	TryGetSandboxScheduler {
		sandbox: tg::sandbox::Id,
	},
	TryGetSandboxes {
		ids: Vec<tg::sandbox::Id>,
	},
	TryGetScheduler(crate::scheduler::get::Arg),
	TryGetSecrets {
		ids: Vec<tg::secret::Id>,
	},
	TryGetSpecifiersForIds {
		ids: Vec<tg::Id>,
	},
	TryGetTags {
		ids: Vec<tg::tag::Id>,
	},
	TryGetUsers {
		ids: Vec<tg::user::Id>,
	},
	VerificationFacts(Vec<crate::verify::facts::Request>),
	Visible {
		ids: Vec<tg::Id>,
		principal: tg::Principal,
	},
}

pub enum Response {
	AncestorPaths(Box<crate::ancestors::Paths>),
	CaptureBatch(Vec<crate::capture::Entry>),
	ContainsIds(Vec<bool>),
	GetIndexers(Vec<crate::indexer::Indexer>),
	GetPermissions(Vec<crate::permission::get::Output>),
	GetRunnerPushes(Vec<crate::runner::push::Entry>),
	GetRunnerSandboxes(Vec<tg::sandbox::Id>),
	GetSchedulerProcesses(Vec<crate::scheduler::process::QueuedProcess>),
	GetSchedulerRunners(Vec<tg::runner::Id>),
	GetSchedulerSandboxes(Vec<crate::runner::SchedulerSandbox>),
	GetSchedulers(Vec<crate::scheduler::Scheduler>),
	GetSubjectsForPrincipal(Vec<tg::authorization::Subject>),
	GetTransactionId(u64),
	ListChildren(Vec<Vec<crate::list::Node>>),
	ListProcesses(crate::process::list::Output),
	ListSandboxIds(Vec<tg::sandbox::Id>),
	ListSandboxes(crate::sandbox::list::Output),
	ProcessHasAncestor(bool),
	TryGetAncestors(Option<Vec<tg::Id>>),
	TryGetCachedProcesses(Vec<(crate::process::Process, tg::process::Data)>),
	TryGetCheckouts(Vec<Option<crate::checkout::Checkout>>),
	TryGetGroups(Vec<Option<crate::group::Group>>),
	TryGetIdsForSpecifiers(Vec<Option<tg::Id>>),
	TryGetIndexer(Option<crate::indexer::Indexer>),
	TryGetObjectChildren(Option<Vec<tg::object::Id>>),
	TryGetObjects(Vec<Option<crate::object::Object>>),
	TryGetOldestUpdateTransactionId(Option<u64>),
	TryGetOrganizations(Vec<Option<crate::organization::Organization>>),
	TryGetProcessChildren(Option<Vec<tg::process::data::Child>>),
	TryGetProcessChildrenAndObjects(Option<crate::process::NodeChildren>),
	TryGetProcessChildrenCount(Option<u64>),
	TryGetProcesses(Vec<Option<crate::process::Process>>),
	TryGetProcessesWithData(Vec<Option<(crate::process::Process, Option<tg::process::Data>)>>),
	TryGetRunner(Option<crate::runner::Runner>),
	TryGetRunnerScheduler(Option<crate::runner::RunnerScheduler>),
	TryGetSandboxProcesses(Option<Vec<tg::process::Id>>),
	TryGetSandboxProcessesCount(Option<u64>),
	TryGetSandboxScheduler(Option<tg::scheduler::Id>),
	TryGetSandboxes(Vec<Option<crate::sandbox::Sandbox>>),
	TryGetScheduler(Option<crate::scheduler::Scheduler>),
	TryGetSecrets(Vec<Option<crate::secret::Secret>>),
	TryGetSpecifiersForIds(Vec<Option<tg::Specifier>>),
	TryGetTags(Vec<Option<crate::tag::Tag>>),
	TryGetUsers(Vec<Option<crate::user::User>>),
	VerificationFacts(Vec<crate::verify::facts::Output>),
	Visible(Vec<bool>),
}
