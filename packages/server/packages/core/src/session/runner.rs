use {
	crate::Session,
	futures::{Stream, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl tg::instance::Runner for Session {
	async fn create_runner(
		&self,
		arg: tg::runner::create::Arg,
	) -> tg::Result<tg::runner::create::Output> {
		self.server.components.runner.create_runner(self, arg).await
	}

	async fn try_delete_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::delete::Arg,
	) -> tg::Result<Option<()>> {
		self.server
			.components
			.runner
			.try_delete_runner(self, runner, arg)
			.await
	}

	async fn try_get_runner(
		&self,
		runner: &tg::runner::Id,
		arg: tg::runner::get::Arg,
	) -> tg::Result<Option<tg::runner::get::Output>> {
		self.server
			.components
			.runner
			.try_get_runner(self, runner, arg)
			.await
	}

	async fn list_runners(
		&self,
		arg: tg::runner::list::Arg,
	) -> tg::Result<tg::runner::list::Output> {
		self.server.components.runner.list_runners(self, arg).await
	}

	async fn get_runner_control_stream(
		&self,
		arg: tg::runner::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::runner::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::runner::control::Header,
				impl Stream<
					Item = tg::Result<ControlFlow<tg::runner::control::ServerMessage, tg::Error>>,
				> + Send
				+ 'static,
			),
			tg::Error,
		>,
	> {
		self.server
			.components
			.runner
			.get_runner_control_stream(self, arg, stream)
			.await
	}
}
