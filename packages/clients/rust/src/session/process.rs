use {
	crate::prelude::*,
	futures::{Stream, stream::BoxStream},
	std::ops::ControlFlow,
};

impl tg::instance::Process for tg::Session {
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
		self.try_get_process_attach_stream(arg, input).await
	}

	fn try_spawn_process(
		&self,
		arg: tg::process::spawn::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::process::spawn::Output>>>>
			+ Send
			+ 'static,
		>,
	> + Send {
		self.try_spawn_process(arg)
	}

	fn try_get_process_metadata(
		&self,
		id: &tg::process::Id,
		arg: tg::process::metadata::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::Metadata>>> {
		self.try_get_process_metadata(id, arg)
	}

	fn try_get_process_availability(
		&self,
		id: &tg::process::Id,
		arg: tg::process::availability::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::Availability>>> {
		self.try_get_process_availability(id, arg)
	}

	fn list_processes(
		&self,
		arg: tg::process::list::Arg,
	) -> impl Future<Output = tg::Result<tg::process::list::Output>> {
		self.list_processes(arg)
	}

	fn try_get_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::get::Output>>> {
		self.try_get_process(id, arg)
	}

	fn put_process(
		&self,
		arg: tg::process::put::Arg,
	) -> impl Future<Output = tg::Result<tg::process::put::Output>> {
		self.put_process(arg)
	}

	fn try_cancel_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::cancel::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::cancel::Output>>> {
		self.try_cancel_process(process, arg)
	}

	fn try_get_process_control_stream(
		&self,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> impl Future<
		Output = tg::Result<
			ControlFlow<
				Option<(
					tg::process::control::Header,
					impl Stream<
						Item = tg::Result<
							ControlFlow<tg::process::control::ServerMessage, tg::Error>,
						>,
					> + Send
					+ 'static,
				)>,
				tg::Error,
			>,
		>,
	> {
		self.try_get_process_control_stream(arg, stream)
	}

	fn try_signal_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_post_process_signal(process, arg)
	}

	fn try_get_process_status_stream(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::status::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<Item = tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>
				+ Send
				+ 'static,
			>,
		>,
	> {
		self.try_get_process_status_stream(process, arg)
	}

	fn try_get_process_children_stream(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<
					Item = tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
				> + Send
				+ 'static,
			>,
		>,
	> {
		self.try_get_process_children_stream(process, arg)
	}

	fn try_set_process_tty_size(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::tty::size::put::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_set_process_tty_size(process, arg)
	}

	fn try_read_process_stdio(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>,
	) -> impl Future<
		Output = tg::Result<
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
		>,
	> {
		self.try_read_process_stdio(process, arg, input)
	}

	fn try_write_process_stdio(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::write::Data>>,
	) -> impl Future<
		Output = tg::Result<
			ControlFlow<
				Option<
					impl Stream<
						Item = tg::Result<
							ControlFlow<tg::process::stdio::write::Output, tg::Error>,
						>,
					> + Send
					+ 'static,
				>,
				tg::Error,
			>,
		>,
	> {
		self.try_write_process_stdio(process, arg, input)
	}

	fn try_touch_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_touch_process(id, arg)
	}

	fn try_wait_process_future(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Future<Output = tg::Result<Option<tg::process::outcome::Data>>> + Send + 'static,
			>,
		>,
	> {
		self.try_wait_process_future(process, arg)
	}
}
