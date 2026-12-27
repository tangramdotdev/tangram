use {
	crate::{Server, Session},
	futures::{future::BoxFuture, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

pub struct Runner {
	pub changed: tokio::sync::watch::Receiver<()>,
	pub index: u64,
	pub location: tg::Location,
	pub location_arg: tg::location::Arg,
}

/// The control of a sandbox whose boot this server's runner holds, with the boot, both from one lookup.
pub struct SandboxControl {
	pub boot: u64,
	pub sender: tangram_server_sandbox_core::control::local::Local,
}

/// The runner component.
pub trait Component: crate::Component {
	fn is_runner_owner_authorized<'a>(
		&'a self,
		session: &'a Session,
		owner: Option<&'a tg::Id>,
	) -> BoxFuture<'a, tg::Result<bool>>;
	fn try_get_runner_data<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
	) -> BoxFuture<'a, tg::Result<Option<tg::runner::Data>>>;

	fn set_runner_scheduler<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		scheduler: &'a tg::scheduler::Id,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn create_runner<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::runner::create::Arg,
	) -> BoxFuture<'a, tg::Result<tg::runner::create::Output>>;

	fn try_delete_runner<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		arg: tg::runner::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_get_runner<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		arg: tg::runner::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::runner::get::Output>>>;

	fn list_runners<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::runner::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::runner::list::Output>>;

	fn get_runner_control_stream<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::runner::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::runner::control::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::runner::control::Header,
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::runner::control::ServerMessage, tg::Error>>,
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

	/// Get the ID of this server's runner, if the server has the runner role.
	fn local_runner_id(&self, server: &Server) -> Option<tg::runner::Id>;

	fn push_attach_command(
		&self,
		session: &Session,
		location: tg::Location,
		nonce: tg::Nonce,
		objects: Vec<tg::node::Arg<tg::object::Id>>,
	) -> tokio::sync::oneshot::Receiver<tg::Result<()>>;

	fn push_scheduled_command<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
		objects: Vec<tg::node::Arg<tg::object::Id>>,
	) -> BoxFuture<'a, tg::Result<Vec<tg::Id>>>;

	fn resolve_sandbox_backend(&self, server: &Server) -> tg::Result<tangram_sandbox::Backend>;

	#[expect(clippy::too_many_arguments)]
	fn send_runner_control_request<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		scheduler: &'a tg::scheduler::Id,
		connection: u64,
		id: String,
		arg: tg::runner::control::ServerRequestArg,
		options: crate::control::Options,
	) -> BoxFuture<'a, tg::Result<tg::Result<tg::runner::control::ClientResponseOutput>>>;

	fn spawn_sandbox_task<'a>(
		&'a self,
		server: &'a Server,
		arg: tangram_server_runner_core::sandbox::SpawnSandboxTaskArg,
	) -> tangram_server_runner_core::sandbox::SpawnSandboxTaskOutput;

	fn state(&self) -> &tangram_server_runner_core::State;

	fn stop_runner_task(&self);

	fn try_get_process_inner_token<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
	) -> Option<String>;

	fn try_get_sandbox_control_runner(
		&self,
		id: &tg::sandbox::Id,
		location: Option<&tg::location::Arg>,
	) -> Option<SandboxControl>;

	fn try_get_sandbox_runner(
		&self,
		id: &tg::sandbox::Id,
		location: Option<&tg::location::Arg>,
	) -> Option<Runner>;
}
