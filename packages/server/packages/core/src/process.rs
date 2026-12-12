use {
	crate::{Server, Session},
	futures::{future::BoxFuture, stream::BoxStream},
	std::{ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::task::{Stopper, Task},
	tangram_http::body::Boxed as BoxBody,
};

pub struct PushProcessObjectsArg {
	pub eager: bool,

	/// The sync that the push joins, when the push does not know the sync.
	pub join: Option<tg::sync::Join>,

	pub location: tg::Location,

	pub nodes: Vec<tg::Referent<tg::Id>>,

	pub sync: Option<tg::Referent<tg::sync::Id>>,
}

pub struct PushProcessObjectsOutput {
	pub nodes: Vec<tg::Referent<tg::Id>>,
	pub sync: tg::Referent<tg::sync::Id>,
	pub task: Task<tg::Result<()>>,
}

pub struct TryGetProcessRegionsArg<'a> {
	pub availability: bool,
	pub id: &'a tg::process::Id,
	pub metadata: bool,
	pub regions: &'a [String],
	pub tokens: &'a tg::authorization::Tokens,
}

pub struct TryGetProcessRemotesArg<'a> {
	pub availability: bool,
	pub id: &'a tg::process::Id,
	pub metadata: bool,
	pub remotes: &'a [crate::location::Remote],
	pub tokens: &'a tg::authorization::Tokens,
}

/// The arg of a request to a process's holder.
pub type HolderArg<'a> = crate::holder::Arg<'a, tg::process::control::ServerRequestArg>;

/// The output of a request to a process's holder.
pub type HolderOutput = crate::holder::Output<
	(tangram_index::process::Process, Option<tg::process::Data>),
	tg::process::control::ClientResponseOutput,
>;

/// A function that a process's holder handles each message to it with.
pub type HolderHandle = Box<
	dyn FnMut(tg::process::control::ServerMessage) -> BoxFuture<'static, tg::Result<()>> + Send,
>;

/// The process component.
pub trait Component: crate::Component {
	fn try_get_process_local<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		metadata: bool,
		availability: bool,
		tokens: &'a [tg::authorization::Token],
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>>;

	fn try_get_process_attach_stream<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::process::attach::Arg,
		input: BoxStream<'static, tg::Result<tg::process::attach::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<(
					tg::process::attach::Header,
					BoxStream<'static, tg::Result<tg::process::attach::ServerMessage>>,
				)>,
				tg::Error,
			>,
		>,
	>;

	fn try_spawn_process<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::process::spawn::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::process::spawn::Output>>>>,
		>,
	>;

	fn try_get_process_metadata<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: tg::process::metadata::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::Metadata>>>;

	fn try_get_process_availability<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: tg::process::availability::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::Availability>>>;

	fn list_processes<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::process::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::process::list::Output>>;

	fn try_get_process<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: tg::process::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>>;

	fn put_process<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: tg::process::put::Arg,
	) -> BoxFuture<'a, tg::Result<tg::process::put::Output>>;

	fn try_cancel_process<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::cancel::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::cancel::Output>>>;

	fn try_get_process_control_stream<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<(
					tg::process::control::Header,
					BoxStream<'static, tg::Result<tg::process::control::ServerMessage>>,
				)>,
				tg::Error,
			>,
		>,
	>;

	fn try_signal_process<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_get_process_status_stream<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::status::Arg,
	) -> BoxFuture<'a, tg::Result<Option<BoxStream<'static, tg::Result<tg::process::status::Event>>>>>;

	fn try_get_process_children_stream<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<Option<BoxStream<'static, tg::Result<tg::process::children::get::Event>>>>,
	>;

	fn try_set_process_tty_size<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::tty::size::put::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_read_process_stdio<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<BoxStream<'static, tg::Result<tg::process::stdio::read::ServerMessage>>>,
				tg::Error,
			>,
		>,
	>;

	fn try_write_process_stdio<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::write::Data>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<BoxStream<'static, tg::Result<tg::process::stdio::write::Output>>>,
				tg::Error,
			>,
		>,
	>;

	fn try_touch_process<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_wait_process_future<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::Either<tg::process::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>,
	>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn authorize_with_process_control_service<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		principal: &'a tg::Principal,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn create_process_sandbox_permission_arg<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::process::Id,
		sandbox: &'a tg::sandbox::Id,
		created_at: i64,
	) -> tg::Result<tangram_index::permission::put::Arg>;

	fn create_process_status_wakeup_stream<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		stopper: Option<Stopper>,
		timeout: Option<Duration>,
	) -> BoxFuture<'a, tg::Result<BoxStream<'static, ()>>>;

	#[expect(
		clippy::too_many_arguments,
		reason = "the queued record has this many inputs"
	)]
	fn create_queued_process_arg<'a>(
		&'a self,
		session: &'a Session,
		process: &'a tg::runner::control::Process,
		sandbox: &'a tg::sandbox::Id,
		boot: Option<u64>,
		now: i64,
		permissions: bool,
		public: bool,
	) -> BoxFuture<'a, tg::Result<tangram_index::process::put::Arg>>;

	fn expire_process_log_cache<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		data: &'a tg::process::Data,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn finish_queued_process<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::process::Id,
		data: tg::process::Data,
		error: tg::Either<tg::error::Data, tg::error::Id>,
		sequence: u64,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn get_process_local<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		metadata: bool,
	) -> BoxFuture<'a, tg::Result<tg::process::get::Output>>;

	fn notify_process_log(&self, server: &Server, id: &tg::process::Id);

	fn push_process_objects<'a>(
		&'a self,
		session: &'a Session,
		arg: PushProcessObjectsArg,
	) -> BoxFuture<'a, tg::Result<PushProcessObjectsOutput>>;

	fn put_process_local<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: tg::process::put::Arg,
		options: tangram_server_process_core::put::Options,
	) -> BoxFuture<'a, tg::Result<tg::process::put::Output>>;

	fn put_process_local_inner<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: tg::process::put::Arg,
		principal: tg::Principal,
		options: tangram_server_process_core::put::Options,
	) -> BoxFuture<'a, tg::Result<tg::process::put::Output>>;

	fn publish_process_holder_ack<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::process::Id,
		ack: tg::process::control::ClientAck,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn publish_process_holder_response<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::process::Id,
		response: tg::process::control::ClientResponse,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn request_process_holder<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		arg: HolderArg<'a>,
	) -> BoxFuture<'a, tg::Result<Option<HolderOutput>>>;

	fn serve_process_holder<'a>(
		&'a self,
		server: &'a Server,
		id: &'a tg::process::Id,
		handle: HolderHandle,
	) -> BoxFuture<'a, tg::Result<tangram_futures::task::Task<tg::Result<()>>>>;

	fn set_process_children_from_index<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		children_set: bool,
		data: &'a mut tg::process::Data,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn spawn_process_finish_tasks<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
	) -> ();

	fn spawn_publish_process_status_task(&self, server: &Server, id: &tg::process::Id);

	fn store_process_error<'a>(
		&'a self,
		session: &'a Session,
		error: tg::Either<tg::error::Data, tg::Referent<tg::error::Id>>,
	) -> BoxFuture<'a, tg::Either<tg::error::Data, tg::Referent<tg::error::Id>>>;

	/// Touch processes with the permissions that the caller has already proved for each. This does no authorization.
	fn touch_authorized_processes<'a>(
		&'a self,
		session: &'a Session,
		ids: &'a [tg::process::Id],
		permissions: &'a [tg::authorization::permission::Set],
	) -> BoxFuture<'a, tg::Result<Vec<Option<tangram_index::process::Process>>>>;

	/// Touch processes with the permissions that the caller has already proved for each, and get each process's data. This does no authorization.
	fn touch_authorized_processes_with_data<'a>(
		&'a self,
		session: &'a Session,
		ids: &'a [tg::process::Id],
		permissions: &'a [tg::authorization::permission::Set],
	) -> BoxFuture<
		'a,
		tg::Result<Vec<Option<(tangram_index::process::Process, Option<tg::process::Data>)>>>,
	>;

	fn try_acquire_scheduled_sandbox_capacity<'a>(
		&'a self,
		session: &'a Session,
		lender: Option<&'a tg::sandbox::Id>,
		parent: Option<&'a tg::sandbox::Id>,
		requested: tg::runner::Capacity,
	) -> Option<tangram_server_runner_core::capacity::Allocation>;

	fn try_get_process_local_inner<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		metadata: bool,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>>;

	fn try_get_process_local_with_permissions<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		permissions: tg::authorization::permission::Set,
		metadata: bool,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>>;

	fn try_get_process_parent_from_control_service<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::Id>>>;

	fn try_get_process_regions<'a>(
		&'a self,
		session: &'a Session,
		arg: TryGetProcessRegionsArg<'a>,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>>;

	fn try_get_process_remotes<'a>(
		&'a self,
		session: &'a Session,
		arg: TryGetProcessRemotesArg<'a>,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>>;

	fn try_get_process_with_data_from_index<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
	) -> BoxFuture<
		'a,
		tg::Result<Option<(tangram_index::process::Process, Option<tg::process::Data>)>>,
	>;

	fn try_resolve_process_command_sync<'a>(
		&'a self,
		session: &'a Session,
		nonce: &'a tg::process::Nonce,
	) -> BoxFuture<'a, tg::Result<Option<tg::Referent<tg::sync::Id>>>>;

	fn try_resolve_process_control_sync<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::process::Id,
		kind: tg::sync::join::Kind,
	) -> BoxFuture<'a, tg::Result<Option<tg::Referent<tg::sync::Id>>>>;
}
