use {
	super::Instance,
	crate::prelude::*,
	futures::{Stream, future::BoxFuture, stream::BoxStream},
	std::ops::ControlFlow,
};

impl tg::instance::Runner for Instance {
	fn create_runner(
		&self,
		arg: tg::runner::create::Arg,
	) -> impl Future<Output = tg::Result<tg::runner::create::Output>> {
		self.0.create_runner(arg)
	}

	fn try_delete_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_delete_runner(runner, arg)) }
	}

	fn try_get_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::runner::get::Output>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_get_runner(runner, arg)) }
	}

	fn list_runners(
		&self,
		arg: tg::runner::list::Arg,
	) -> impl Future<Output = tg::Result<tg::runner::list::Output>> {
		self.0.list_runners(arg)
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
		unsafe {
			std::mem::transmute::<
				_,
				BoxFuture<'_, tg::Result<ControlFlow<(_, BoxStream<_>), tg::Error>>>,
			>(self.0.get_runner_control_stream(arg, stream))
		}
	}
}
