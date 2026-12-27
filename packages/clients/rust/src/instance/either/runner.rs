use {
	crate::prelude::*,
	futures::{FutureExt as _, Stream, StreamExt as _, TryFutureExt as _, stream::BoxStream},
	std::ops::ControlFlow,
};

impl<L, R> tg::instance::Runner for tg::Either<L, R>
where
	L: tg::instance::Runner,
	R: tg::instance::Runner,
{
	fn create_runner(
		&self,
		arg: tg::runner::create::Arg,
	) -> impl Future<Output = tg::Result<tg::runner::create::Output>> {
		match self {
			tg::Either::Left(s) => s.create_runner(arg).left_future(),
			tg::Either::Right(s) => s.create_runner(arg).right_future(),
		}
	}

	fn try_delete_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		match self {
			tg::Either::Left(s) => s.try_delete_runner(runner, arg).left_future(),
			tg::Either::Right(s) => s.try_delete_runner(runner, arg).right_future(),
		}
	}

	fn try_get_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::runner::get::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_get_runner(runner, arg).left_future(),
			tg::Either::Right(s) => s.try_get_runner(runner, arg).right_future(),
		}
	}

	fn list_runners(
		&self,
		arg: tg::runner::list::Arg,
	) -> impl Future<Output = tg::Result<tg::runner::list::Output>> {
		match self {
			tg::Either::Left(s) => s.list_runners(arg).left_future(),
			tg::Either::Right(s) => s.list_runners(arg).right_future(),
		}
	}

	fn get_runner_control_stream(
		&self,
		arg: tg::runner::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::runner::control::ClientMessage>>,
	) -> impl Future<
		Output = tg::Result<
			ControlFlow<
				(
					tg::runner::control::Header,
					impl Stream<
						Item = tg::Result<
							ControlFlow<tg::runner::control::ServerMessage, tg::Error>,
						>,
					> + Send
					+ 'static,
				),
				tg::Error,
			>,
		>,
	> + Send {
		match self {
			tg::Either::Left(s) => s
				.get_runner_control_stream(arg, stream)
				.map_ok(|flow| flow.map_break(|(header, stream)| (header, stream.left_stream())))
				.left_future(),
			tg::Either::Right(s) => s
				.get_runner_control_stream(arg, stream)
				.map_ok(|flow| flow.map_break(|(header, stream)| (header, stream.right_stream())))
				.right_future(),
		}
	}
}
