use {
	crate::Server,
	futures::{Stream, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl tg::instance::Process for Server {
	async fn try_get_process_attach_stream(
		&self,
		arg: tg::process::attach::Arg,
		input: BoxStream<'static, tg::Result<tg::process::attach::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::attach::Header,
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::attach::ServerMessage, tg::Error>>,
				>,
			)>,
			tg::Error,
		>,
	> {
		self.session(&self.context)
			.try_get_process_attach_stream(arg, input)
			.await
	}

	async fn try_spawn_process(
		&self,
		arg: tg::process::spawn::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::process::spawn::Output>>>>
		+ Send
		+ 'static,
	> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_spawn_process(&session, arg)
			.await
	}

	async fn try_get_process_metadata(
		&self,
		id: &tg::process::Id,
		arg: tg::process::metadata::Arg,
	) -> tg::Result<Option<tg::process::Metadata>> {
		self.session(&self.context)
			.try_get_process_metadata(id, arg)
			.await
	}

	async fn try_get_process_availability(
		&self,
		id: &tg::process::Id,
		arg: tg::process::availability::Arg,
	) -> tg::Result<Option<tg::process::Availability>> {
		self.session(&self.context)
			.try_get_process_availability(id, arg)
			.await
	}

	async fn list_processes(
		&self,
		arg: tg::process::list::Arg,
	) -> tg::Result<tg::process::list::Output> {
		self.session(&self.context).list_processes(arg).await
	}

	async fn try_get_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::get::Arg,
	) -> tg::Result<Option<tg::process::get::Output>> {
		self.session(&self.context).try_get_process(id, arg).await
	}

	async fn put_process(
		&self,
		arg: tg::process::put::Arg,
	) -> tg::Result<tg::process::put::Output> {
		Box::pin(self.session(&self.context).put_process(arg)).await
	}

	async fn try_cancel_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::cancel::Arg,
	) -> tg::Result<Option<tg::process::cancel::Output>> {
		self.session(&self.context)
			.try_cancel_process(process, arg)
			.await
	}

	async fn try_get_process_control_stream(
		&self,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<(
				tg::process::control::Header,
				impl Stream<
					Item = tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
				> + Send
				+ 'static,
			)>,
			tg::Error,
		>,
	> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_get_process_control_stream(&session, arg, stream)
			.await
	}

	async fn try_signal_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> tg::Result<Option<()>> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_signal_process(&session, process, arg)
			.await
	}

	async fn try_get_process_status_stream(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::status::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>
			+ Send
			+ 'static,
		>,
	> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_get_process_status_stream(&session, process, arg)
			.await
	}

	async fn try_get_process_children_stream(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>>
			+ Send
			+ 'static,
		>,
	> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_get_process_children_stream(&session, process, arg)
			.await
	}

	async fn try_set_process_tty_size(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::tty::size::put::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_set_process_tty_size(process, arg)
			.await
	}

	async fn try_read_process_stdio(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			Option<
				impl Stream<
					Item = tg::Result<
						ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>,
					>,
				> + Send
				+ 'static,
			>,
			tg::Error,
		>,
	> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_read_process_stdio(&session, process, arg, input)
			.await
	}

	async fn try_write_process_stdio(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::write::Data>>,
	) -> tg::Result<
		ControlFlow<
			Option<
				impl Stream<
					Item = tg::Result<ControlFlow<tg::process::stdio::write::Output, tg::Error>>,
				> + Send
				+ 'static,
			>,
			tg::Error,
		>,
	> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_write_process_stdio(&session, process, arg, input)
			.await
	}

	async fn try_touch_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context).try_touch_process(id, arg).await
	}

	async fn try_wait_process_future(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> tg::Result<
		Option<
			impl Future<Output = tg::Result<Option<tg::process::outcome::Data>>> + Send + 'static,
		>,
	> {
		let session = self.session(&self.context);
		self.components
			.process
			.try_wait_process_future(&session, process, arg)
			.await
	}
}
