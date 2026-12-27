use {
	crate::prelude::*,
	futures::{Stream, stream::BoxStream},
	std::ops::ControlFlow,
};

impl tg::instance::Runner for tg::Session {
	fn create_runner(
		&self,
		arg: tg::runner::create::Arg,
	) -> impl Future<Output = tg::Result<tg::runner::create::Output>> {
		self.create_runner(arg)
	}

	fn try_delete_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_delete_runner(runner, arg)
	}

	fn try_get_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::runner::get::Output>>> {
		self.try_get_runner(runner, arg)
	}

	fn list_runners(
		&self,
		arg: tg::runner::list::Arg,
	) -> impl Future<Output = tg::Result<tg::runner::list::Output>> {
		self.list_runners(arg)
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
	> {
		self.get_runner_control_stream(arg, stream)
	}
}
