use {
	crate::Session, futures::future::BoxFuture, tangram_client::prelude::*,
	tangram_futures::task::Stopper,
};

/// How to handle a full scheduler queue when enqueueing a sandbox.
#[derive(Clone, Debug, Default)]
pub enum EnqueueWait {
	/// Fail immediately when every accepting scheduler's queue is full.
	#[default]
	Fail,

	/// Wait with backoff while every accepting scheduler's queue is full, stopping if the stopper stops.
	Wait(Option<Stopper>),
}

/// The outcome of enqueueing a sandbox.
#[derive(Clone, Debug)]
pub enum EnqueueOutput {
	/// Waiting for room in a full queue was stopped before a scheduler accepted the sandbox.
	Cancelled,

	/// Every scheduler that answered declined the sandbox.
	Declined,

	/// A scheduler enqueued the sandbox.
	Enqueued(tg::scheduler::Id),
}

/// The scheduler component.
pub trait Component: crate::Component {
	fn add_sandbox_parent<'a>(
		&'a self,
		session: &'a Session,
		sandbox: &'a tg::sandbox::Id,
		parent: &'a tg::sandbox::Id,
		scheduler: &'a tg::scheduler::Id,
	) -> BoxFuture<'a, tg::Result<Option<tg::runner::Capacity>>>;

	fn destroy_stopped_runner_sandbox<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		sandbox: &'a tg::sandbox::Id,
		error: Option<tg::error::Data>,
	) -> BoxFuture<'a, tg::Result<()>>;

	/// Ask the scheduler that a deleted runner belongs to to declare the runner dead and end its boots.
	fn delete_runner<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn dequeue_sandbox<'a>(
		&'a self,
		session: &'a Session,
		sandbox: &'a tg::sandbox::Id,
		scheduler: &'a tg::scheduler::Id,
	) -> BoxFuture<'a, tg::Result<bool>>;

	/// Get a sandbox owner and its ancestors, which an enqueue request carries.
	fn get_owner_ancestors<'a>(
		&'a self,
		session: &'a Session,
		owner: &'a tg::Principal,
	) -> BoxFuture<'a, tg::Result<Vec<tg::Id>>>;

	fn get_runner_sync<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
	) -> BoxFuture<'a, tg::Result<tg::sync::Key>>;

	/// Select an available scheduler, such as the one that a start of a sandbox without a runner reserves its boot for.
	fn select_scheduler<'a>(
		&'a self,
		session: &'a Session,
	) -> BoxFuture<'a, tg::Result<tg::scheduler::Id>>;

	fn send_scheduler_request<'a>(
		&'a self,
		session: &'a Session,
		arg: tangram_server_scheduler_core::RequestArg,
	) -> BoxFuture<
		'a,
		tg::Result<(
			tg::scheduler::Id,
			tg::Result<tangram_server_scheduler_core::ResponseOutput>,
		)>,
	>;

	fn send_scheduler_request_to<'a>(
		&'a self,
		session: &'a Session,
		scheduler: &'a tg::scheduler::Id,
		arg: tangram_server_scheduler_core::RequestArg,
	) -> BoxFuture<'a, tg::Result<tg::Result<tangram_server_scheduler_core::ResponseOutput>>>;

	fn started(&self) -> BoxFuture<'_, ()>;

	/// Enqueue a sandbox with a scheduler that accepts its host. Sandboxes with a parent bypass the queue capacity limit. When every accepting scheduler's queue is full, other sandboxes wait for room or fail according to `wait`.
	fn try_enqueue_sandbox<'a>(
		&'a self,
		session: &'a Session,
		request: tangram_server_scheduler_core::EnqueueSandboxRequestArg,
		wait: EnqueueWait,
	) -> BoxFuture<'a, tg::Result<EnqueueOutput>>;
}
