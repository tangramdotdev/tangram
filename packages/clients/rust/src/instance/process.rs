use {
	crate::prelude::*,
	futures::{Stream, StreamExt as _, stream::BoxStream},
	std::ops::ControlFlow,
};

pub trait Process: Clone + Unpin + Send + Sync + 'static {
	fn get_process_attach_stream(
		&self,
		arg: tg::process::attach::Arg,
		input: BoxStream<'static, tg::Result<tg::process::attach::ClientMessage>>,
	) -> impl Future<
		Output = tg::Result<(
			tg::process::attach::Header,
			BoxStream<
				'static,
				tg::Result<ControlFlow<tg::process::attach::ServerMessage, tg::Error>>,
			>,
		)>,
	> + Send {
		async move {
			let result = self.try_get_process_attach_stream(arg, input).await;
			tangram_futures::retry::once(result)?.ok_or_else(|| {
				tg::error!("failed to find the process, or to prove permission to it")
			})
		}
	}

	/// Get a process's attach stream, continuing if the request could not reach a server.
	fn try_get_process_attach_stream(
		&self,
		arg: tg::process::attach::Arg,
		input: BoxStream<'static, tg::Result<tg::process::attach::ClientMessage>>,
	) -> impl Future<
		Output = tg::Result<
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
		>,
	> + Send;

	fn spawn_process(
		&self,
		arg: tg::process::spawn::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<tg::process::spawn::Output>>>
			+ Send
			+ 'static,
		>,
	> {
		async move {
			let cached = arg.cached == Some(true);
			let host = match &arg.command {
				tg::Either::Left(command) => command.host.clone(),
				tg::Either::Right(_) => None,
			};
			let stream = self.try_spawn_process(arg).await?;
			let stream = stream.map(move |event_result| {
				event_result.and_then(|event| {
					event.try_map_output(|item| {
						item.ok_or_else(|| match &host {
							_ if cached => tg::error!("failed to find a cached process"),
							Some(host) => {
								tg::error!(%host, "no location accepts the process's host")
							},
							None => tg::error!("no location accepts the process's host"),
						})
					})
				})
			});
			Ok(stream)
		}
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
	> + Send;

	fn get_process_metadata(
		&self,
		id: &tg::process::Id,
	) -> impl Future<Output = tg::Result<tg::process::Metadata>> + Send {
		let arg = tg::process::metadata::Arg::default();
		async move {
			self.try_get_process_metadata(id, arg)
				.await?
				.ok_or_else(|| {
					tg::error!(
						?id,
						"failed to find the process, or to prove permission to it"
					)
				})
		}
	}

	fn try_get_process_metadata(
		&self,
		id: &tg::process::Id,
		arg: tg::process::metadata::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::Metadata>>> + Send;

	fn try_get_process_availability(
		&self,
		id: &tg::process::Id,
		arg: tg::process::availability::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::Availability>>> + Send;

	fn get_process(
		&self,
		id: &tg::process::Id,
	) -> impl Future<Output = tg::Result<tg::process::get::Output>> + Send {
		let arg = tg::process::get::Arg::default();
		async move {
			self.try_get_process(id, arg).await?.ok_or_else(|| {
				tg::error!("failed to find the process, or to prove permission to it")
			})
		}
	}

	/// Collect all pages, using the limit as the page size and the cursor as the starting point.
	fn list_all_processes(
		&self,
		mut arg: tg::process::list::Arg,
	) -> impl Future<Output = tg::Result<tg::process::list::Output>> + Send {
		async move {
			let mut output = self.list_processes(arg.clone()).await?;
			while let Some(cursor) = output.cursor.take() {
				arg.cursor = Some(cursor);
				let page = self.list_processes(arg.clone()).await?;
				output.items.extend(page.items);
				output.cursor = page.cursor;
			}
			Ok(output)
		}
	}

	fn list_processes(
		&self,
		arg: tg::process::list::Arg,
	) -> impl Future<Output = tg::Result<tg::process::list::Output>> + Send;

	fn try_get_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::get::Output>>> + Send;

	fn put_process(
		&self,
		arg: tg::process::put::Arg,
	) -> impl Future<Output = tg::Result<tg::process::put::Output>> + Send;

	fn cancel_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::cancel::Arg,
	) -> impl Future<Output = tg::Result<tg::process::cancel::Output>> + Send {
		async move {
			self.try_cancel_process(process, arg).await?.ok_or_else(|| {
				tg::error!("failed to find the process, or to prove permission to it")
			})
		}
	}

	fn try_cancel_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::cancel::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::process::cancel::Output>>> + Send;

	/// Get a process's control stream, continuing if the request could not reach a server.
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
	> + Send;

	fn signal_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			self.try_signal_process(process, arg).await?.ok_or_else(|| {
				tg::error!("failed to find the process, or to prove permission to it")
			})
		}
	}

	fn try_signal_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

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
	> + Send;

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
	> + Send;

	fn set_process_tty_size(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::tty::size::put::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			self.try_set_process_tty_size(process, arg)
				.await?
				.ok_or_else(|| {
					tg::error!("failed to find the process, or to prove permission to it")
				})
		}
	}

	fn try_set_process_tty_size(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::tty::size::put::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

	/// Read a process's stdio, continuing if the request could not reach a server.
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
	> + Send;

	fn write_process_stdio(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::write::Data>>,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<ControlFlow<tg::process::stdio::write::Output, tg::Error>>>
			+ Send
			+ 'static,
		>,
	> + Send {
		async move {
			let result = self.try_write_process_stdio(process, arg, input).await;
			tangram_futures::retry::once(result)?.ok_or_else(|| {
				tg::error!("failed to find the process, or to prove permission to it")
			})
		}
	}

	/// Write a process's stdio, continuing if the request could not reach a server.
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
	> + Send;

	fn touch_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			self.try_touch_process(id, arg).await?.ok_or_else(|| {
				tg::error!("failed to find the process, or to prove permission to it")
			})
		}
	}

	fn try_touch_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

	fn wait_process_future(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Future<Output = tg::Result<Option<tg::process::outcome::Data>>> + Send + 'static,
		>,
	> + Send {
		async move {
			self.try_wait_process_future(process, arg)
				.await?
				.ok_or_else(|| {
					tg::error!("failed to find the process, or to prove permission to it")
				})
		}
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
	> + Send;
}

impl tg::instance::Process for tg::Client {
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
		self.session(&self.context).try_spawn_process(arg).await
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
		self.session(&self.context).put_process(arg).await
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
		self.session(&self.context)
			.try_get_process_control_stream(arg, stream)
			.await
	}

	async fn try_signal_process(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_post_process_signal(process, arg)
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
		self.session(&self.context)
			.try_get_process_status_stream(process, arg)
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
		self.session(&self.context)
			.try_get_process_children_stream(process, arg)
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
		self.session(&self.context)
			.try_read_process_stdio(process, arg, input)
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
		self.session(&self.context)
			.try_write_process_stdio(process, arg, input)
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
		self.session(&self.context)
			.try_wait_process_future(process, arg)
			.await
	}
}
