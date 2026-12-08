use {
	crate::{Server, Session},
	futures::{future::BoxFuture, stream::BoxStream},
	std::{
		ops::ControlFlow,
		path::{Path, PathBuf},
	},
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
pub trait Component: crate::component::Lifecycle {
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

	fn create_runner_token<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		arg: tg::runner::token::create::Arg,
	) -> BoxFuture<'a, tg::Result<tg::runner::token::create::Output>>;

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

	fn try_delete_runner_token<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		token: &'a tg::token::Id,
		arg: tg::runner::token::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_get_runner_token<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		token: &'a tg::token::Id,
		arg: tg::runner::token::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::runner::token::get::Output>>>;

	fn list_runners<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::runner::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::runner::list::Output>>;

	fn list_runner_tokens<'a>(
		&'a self,
		session: &'a Session,
		runner: &'a tg::runner::Id,
		arg: tg::runner::token::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::runner::token::list::Output>>;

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
					BoxStream<'static, tg::Result<tg::runner::control::ServerMessage>>,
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

	fn guest_path_for_host_path(&self, session: &Session, path: &Path) -> tg::Result<PathBuf>;

	fn host_path_for_guest_path(&self, session: &Session, path: &Path) -> tg::Result<PathBuf>;

	fn host_path_for_guest_path_with_store_path(
		&self,
		session: &Session,
		path: &Path,
		store_path: &Path,
	) -> tg::Result<PathBuf>;

	/// Get the ID of this server's runner, if the server has the runner role.
	fn local_runner_id(&self, server: &Server) -> Option<tg::runner::Id>;

	fn push_attach_command(
		&self,
		session: &Session,
		location: tg::Location,
		nonce: tg::process::Nonce,
		objects: Vec<tg::Referent<tg::object::Id>>,
	) -> tokio::sync::oneshot::Receiver<tg::Result<()>>;

	fn push_scheduled_command<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
		objects: Vec<tg::Referent<tg::object::Id>>,
	) -> BoxFuture<'a, tg::Result<tg::Referent<tg::sync::Id>>>;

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
