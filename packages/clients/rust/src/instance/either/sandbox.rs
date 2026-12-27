use {
	crate::prelude::*,
	futures::{FutureExt as _, StreamExt as _, TryFutureExt as _, stream::BoxStream},
	std::ops::ControlFlow,
};

impl<L, R> tg::instance::Sandbox for tg::Either<L, R>
where
	L: tg::instance::Sandbox,
	R: tg::instance::Sandbox,
{
	fn try_create_sandbox(
		&self,
		arg: tg::sandbox::create::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::sandbox::create::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_create_sandbox(arg).left_future(),
			tg::Either::Right(s) => s.try_create_sandbox(arg).right_future(),
		}
	}

	fn try_get_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::sandbox::get::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_get_sandbox(id, arg).left_future(),
			tg::Either::Right(s) => s.try_get_sandbox(id, arg).right_future(),
		}
	}

	fn try_get_sandbox_processes_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl futures::Stream<
					Item = tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
				> + Send
				+ 'static,
			>,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.try_get_sandbox_processes_stream(id, arg.clone())
				.map(|result| result.map(|option| option.map(futures::StreamExt::left_stream)))
				.left_future(),
			tg::Either::Right(s) => s
				.try_get_sandbox_processes_stream(id, arg)
				.map(|result| result.map(|option| option.map(futures::StreamExt::right_stream)))
				.right_future(),
		}
	}

	fn try_wait_sandbox_future(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::wait::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Future<Output = tg::Result<Option<tg::sandbox::outcome::Data>>> + Send + 'static,
			>,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.try_wait_sandbox_future(id, arg.clone())
				.map_ok(|option| option.map(futures::FutureExt::left_future))
				.left_future(),
			tg::Either::Right(s) => s
				.try_wait_sandbox_future(id, arg)
				.map_ok(|option| option.map(futures::FutureExt::right_future))
				.right_future(),
		}
	}

	fn list_sandboxes(
		&self,
		arg: tg::sandbox::list::Arg,
	) -> impl Future<Output = tg::Result<tg::sandbox::list::Output>> {
		match self {
			tg::Either::Left(s) => s.list_sandboxes(arg).left_future(),
			tg::Either::Right(s) => s.list_sandboxes(arg).right_future(),
		}
	}

	fn try_destroy_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::destroy::Arg,
	) -> impl Future<Output = tg::Result<Option<bool>>> {
		match self {
			tg::Either::Left(s) => s.try_destroy_sandbox(id, arg).left_future(),
			tg::Either::Right(s) => s.try_destroy_sandbox(id, arg).right_future(),
		}
	}

	fn try_stop_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::stop::Arg,
	) -> impl Future<Output = tg::Result<Option<bool>>> {
		match self {
			tg::Either::Left(s) => s.try_stop_sandbox(id, arg).left_future(),
			tg::Either::Right(s) => s.try_stop_sandbox(id, arg).right_future(),
		}
	}

	fn try_start_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::start::Arg,
	) -> impl Future<Output = tg::Result<Option<bool>>> {
		match self {
			tg::Either::Left(s) => s.try_start_sandbox(id, arg).left_future(),
			tg::Either::Right(s) => s.try_start_sandbox(id, arg).right_future(),
		}
	}

	fn try_get_sandbox_status_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl futures::Stream<
					Item = tg::Result<ControlFlow<tg::sandbox::status::Event, tg::Error>>,
				> + Send
				+ 'static,
			>,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.try_get_sandbox_status_stream(id, arg.clone())
				.map(|result| result.map(|option| option.map(futures::StreamExt::left_stream)))
				.left_future(),
			tg::Either::Right(s) => s
				.try_get_sandbox_status_stream(id, arg)
				.map(|result| result.map(|option| option.map(futures::StreamExt::right_stream)))
				.right_future(),
		}
	}

	fn get_sandbox_control_stream(
		&self,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> impl Future<
		Output = tg::Result<
			ControlFlow<
				(
					tg::sandbox::control::Header,
					impl futures::Stream<
						Item = tg::Result<
							ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>,
						>,
					> + Send
					+ 'static,
				),
				tg::Error,
			>,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.get_sandbox_control_stream(arg, stream)
				.map_ok(|flow| flow.map_break(|(header, stream)| (header, stream.left_stream())))
				.left_future(),
			tg::Either::Right(s) => s
				.get_sandbox_control_stream(arg, stream)
				.map_ok(|flow| flow.map_break(|(header, stream)| (header, stream.right_stream())))
				.right_future(),
		}
	}
}
