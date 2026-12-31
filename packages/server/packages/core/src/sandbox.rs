use {
	crate::{Origin, Server, Session},
	futures::{future::BoxFuture, stream::BoxStream},
	std::{ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_http::body::Boxed as BoxBody,
};

pub type ConnectionFuture = BoxFuture<'static, tg::Result<()>>;

/// The arg of a request to a sandbox's holder.
pub type HolderArg<'a> = crate::holder::Arg<'a, tg::sandbox::control::ServerRequestArg>;

/// The output of a request to a sandbox's holder.
pub type HolderOutput = crate::holder::Output<
	tangram_index::sandbox::Sandbox,
	tg::sandbox::control::ClientResponseOutput,
>;

/// A function that a sandbox's holder handles each message to it with.
pub type HolderHandle = Box<
	dyn FnMut(tg::sandbox::control::ServerMessage) -> BoxFuture<'static, tg::Result<()>> + Send,
>;

/// The kind of a sandbox's holder that a server serves, each of which remembers its own replies, because a sandbox's scheduler and its runner both serve requests for the sandbox.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Holder {
	/// The runner that holds the sandbox's boot, which a sandbox control connection serves.
	Runner,

	/// The sandbox's scheduler, which holds a queued boot and sends the spawns into the sandbox to its runner.
	Scheduler,
}

/// The sandbox component.
pub trait Component: crate::Component {
	fn try_create_sandbox<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::sandbox::create::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::sandbox::create::Output>>>;

	fn try_get_sandbox<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: tg::sandbox::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::sandbox::get::Output>>>;

	fn try_get_sandbox_processes_stream<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			Option<
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
				>,
			>,
		>,
	>;

	fn list_sandboxes<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::sandbox::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::sandbox::list::Output>>;

	fn try_destroy_sandbox<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: tg::sandbox::destroy::Arg,
	) -> BoxFuture<'a, tg::Result<Option<bool>>>;

	/// Destroy a sandbox that is stopped at a boot on a runner, with the write that the index applies only while the sandbox is still stopped at the boot, and return whether it applied.
	fn destroy_stopped_sandbox_at_boot<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		runner: &'a tg::runner::Id,
		boot: u64,
	) -> BoxFuture<'a, tg::Result<bool>>;

	fn try_stop_sandbox<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: tg::sandbox::stop::Arg,
	) -> BoxFuture<'a, tg::Result<Option<bool>>>;

	fn try_start_sandbox<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: tg::sandbox::start::Arg,
	) -> BoxFuture<'a, tg::Result<Option<bool>>>;

	fn try_get_sandbox_status_stream<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			Option<
				BoxStream<'static, tg::Result<ControlFlow<tg::sandbox::status::Event, tg::Error>>>,
			>,
		>,
	>;

	fn try_wait_sandbox_future<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: tg::sandbox::wait::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::sandbox::outcome::Data>>>>>,
	>;

	fn get_sandbox_control_stream<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::sandbox::control::Header,
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>>,
					>,
				),
				tg::Error,
			>,
		>,
	>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn try_get_sandbox_control_runner<'a>(
		&'a self,
		id: &'a tg::sandbox::Id,
	) -> BoxFuture<'a, tg::Result<Option<tg::runner::Id>>>;
	fn authorize_with_sandbox_control_service<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		principal: &'a tg::Principal,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn create_sandbox_status_stream_local_with_wakeups<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		initial: Option<tg::sandbox::Data>,
		wakeups: Option<BoxStream<'static, ()>>,
	) -> BoxStream<'static, tg::Result<ControlFlow<tg::sandbox::status::Event, tg::Error>>>;

	fn create_sandbox_status_wakeup_stream<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		stopper: Option<Stopper>,
		timeout: Option<Duration>,
	) -> BoxFuture<'a, tg::Result<BoxStream<'static, ()>>>;

	fn get_sandbox_from_index<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
	) -> BoxFuture<'a, tg::Result<tangram_index::sandbox::Sandbox>>;

	fn prepare_sandbox_control_index_arg<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		create: tg::process::control::SandboxCreate,
	) -> BoxFuture<'a, tg::Result<tangram_index::sandbox::put::Arg>>;

	fn publish_sandbox_process_spawned<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::sandbox::Id,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn publish_sandbox_holder_ack<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::sandbox::Id,
		holder: Holder,
		ack: tg::sandbox::control::ClientAck,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn publish_sandbox_holder_response<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::sandbox::Id,
		holder: Holder,
		response: tg::sandbox::control::ClientResponse,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn request_sandbox_holder<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
		arg: HolderArg<'a>,
	) -> BoxFuture<'a, tg::Result<Option<HolderOutput>>>;

	fn serve_sandbox_holder<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::sandbox::Id,
		holder: Holder,
		handle: HolderHandle,
	) -> BoxFuture<'a, tg::Result<tangram_futures::task::Task<tg::Result<()>>>>;

	fn spawn_publish_sandbox_status_task(&self, server: &Server, id: &tg::sandbox::Id);

	fn subscribe_sandbox_connection<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
	) -> BoxFuture<'a, tg::Result<ConnectionFuture>>;

	fn try_get_sandbox_from_index<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
	) -> BoxFuture<'a, tg::Result<Option<tangram_index::sandbox::Sandbox>>>;

	fn try_get_sandbox_local_inner<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sandbox::Id,
	) -> BoxFuture<'a, tg::Result<Option<tg::sandbox::get::Output>>>;

	fn validate_sandbox_create_arg_with_parent<'a>(
		&'a self,
		session: &'a Session,
		arg: &'a tg::sandbox::create::Arg,
		parent: &'a tg::sandbox::Id,
	) -> BoxFuture<'a, tg::Result<()>>;
}

impl crate::Server {
	pub fn origin_has_network_access(&self, origin: Origin) -> tg::Result<bool> {
		let sandbox = self.try_get_request_origin_sandbox(origin)?;
		let has_network_access = sandbox.is_none_or(|sandbox| sandbox.create.network.is_some());

		Ok(has_network_access)
	}

	pub fn try_get_request_origin_sandbox(
		&self,
		origin: Origin,
	) -> tg::Result<
		Option<dashmap::mapref::one::Ref<'_, u64, tangram_server_runner_core::sandbox::State>>,
	> {
		let Ok(index) = origin.try_unwrap_sandbox() else {
			return Ok(None);
		};
		let sandbox = self
			.components
			.runner
			.state()
			.sandboxes()
			.get(index)
			.ok_or_else(|| tg::error!(%index, "failed to find the origin sandbox"))?;

		Ok(Some(sandbox))
	}
}
