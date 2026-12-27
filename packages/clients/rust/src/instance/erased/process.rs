use {
	crate::prelude::*,
	futures::{future::BoxFuture, prelude::*, stream::BoxStream},
	std::ops::ControlFlow,
};

pub trait Process: Send + Sync + 'static {
	fn try_get_process_attach_stream(
		&self,
		arg: tg::process::attach::Arg,
		input: BoxStream<'static, tg::Result<tg::process::attach::ClientMessage>>,
	) -> BoxFuture<
		'_,
		tg::Result<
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
	>;

	fn try_spawn_process(
		&self,
		arg: tg::process::spawn::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<
			BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::process::spawn::Output>>>>,
		>,
	>;

	fn try_get_process_metadata<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::metadata::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::Metadata>>>;

	fn try_get_process_availability<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::availability::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::Availability>>>;

	fn list_processes(
		&self,
		arg: tg::process::list::Arg,
	) -> BoxFuture<'_, tg::Result<tg::process::list::Output>>;

	fn try_get_process<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>>;

	fn put_process(
		&self,
		arg: tg::process::put::Arg,
	) -> BoxFuture<'_, tg::Result<tg::process::put::Output>>;

	fn try_cancel_process<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::cancel::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::cancel::Output>>>;

	fn try_get_process_control_stream<'a>(
		&'a self,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<(
					tg::process::control::Header,
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
					>,
				)>,
				tg::Error,
			>,
		>,
	>;

	fn try_signal_process<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_get_process_status_stream<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::status::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			Option<
				BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>,
			>,
		>,
	>;

	fn try_get_process_children_stream<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			Option<
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
				>,
			>,
		>,
	>;

	fn try_set_process_tty_size<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::tty::size::put::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_read_process_stdio<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
					>,
				>,
				tg::Error,
			>,
		>,
	>;

	fn try_write_process_stdio<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::write::Data>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::process::stdio::write::Output, tg::Error>>,
					>,
				>,
				tg::Error,
			>,
		>,
	>;

	fn try_touch_process<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_wait_process_future<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>,
	>;
}

impl<T> Process for T
where
	T: tg::instance::Process,
{
	fn try_get_process_attach_stream(
		&self,
		arg: tg::process::attach::Arg,
		input: BoxStream<'static, tg::Result<tg::process::attach::ClientMessage>>,
	) -> BoxFuture<
		'_,
		tg::Result<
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
	> {
		self.try_get_process_attach_stream(arg, input).boxed()
	}

	fn try_spawn_process(
		&self,
		arg: tg::process::spawn::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<
			BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::process::spawn::Output>>>>,
		>,
	> {
		self.try_spawn_process(arg)
			.map_ok(futures::StreamExt::boxed)
			.boxed()
	}

	fn try_get_process_metadata<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::metadata::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::Metadata>>> {
		self.try_get_process_metadata(id, arg).boxed()
	}

	fn try_get_process_availability<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::availability::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::Availability>>> {
		self.try_get_process_availability(id, arg).boxed()
	}

	fn list_processes(
		&self,
		arg: tg::process::list::Arg,
	) -> BoxFuture<'_, tg::Result<tg::process::list::Output>> {
		self.list_processes(arg).boxed()
	}

	fn try_get_process<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::get::Output>>> {
		self.try_get_process(id, arg).boxed()
	}

	fn put_process(
		&self,
		arg: tg::process::put::Arg,
	) -> BoxFuture<'_, tg::Result<tg::process::put::Output>> {
		self.put_process(arg).boxed()
	}

	fn try_cancel_process<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::cancel::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::process::cancel::Output>>> {
		self.try_cancel_process(process, arg).boxed()
	}

	fn try_get_process_control_stream<'a>(
		&'a self,
		arg: tg::process::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::process::control::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<(
					tg::process::control::Header,
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::process::control::ServerMessage, tg::Error>>,
					>,
				)>,
				tg::Error,
			>,
		>,
	> {
		self.try_get_process_control_stream(arg, stream)
			.map_ok(|flow| {
				flow.map_break(|option| option.map(|(header, stream)| (header, stream.boxed())))
			})
			.boxed()
	}

	fn try_signal_process<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::signal::post::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_signal_process(process, arg).boxed()
	}

	fn try_get_process_status_stream<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::status::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			Option<
				BoxStream<'static, tg::Result<ControlFlow<tg::process::status::Event, tg::Error>>>,
			>,
		>,
	> {
		self.try_get_process_status_stream(process, arg)
			.map_ok(|option| option.map(futures::StreamExt::boxed))
			.boxed()
	}

	fn try_get_process_children_stream<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::children::get::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			Option<
				BoxStream<
					'static,
					tg::Result<ControlFlow<tg::process::children::get::Event, tg::Error>>,
				>,
			>,
		>,
	> {
		self.try_get_process_children_stream(process, arg)
			.map_ok(|option| option.map(futures::StreamExt::boxed))
			.boxed()
	}

	fn try_set_process_tty_size<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::tty::size::put::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_set_process_tty_size(process, arg).boxed()
	}

	fn try_read_process_stdio<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::process::stdio::read::ServerMessage, tg::Error>>,
					>,
				>,
				tg::Error,
			>,
		>,
	> {
		self.try_read_process_stdio(process, arg, input)
			.map_ok(|flow| flow.map_break(|option| option.map(futures::StreamExt::boxed)))
			.boxed()
	}

	fn try_write_process_stdio<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::write::Data>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				Option<
					BoxStream<
						'static,
						tg::Result<ControlFlow<tg::process::stdio::write::Output, tg::Error>>,
					>,
				>,
				tg::Error,
			>,
		>,
	> {
		self.try_write_process_stdio(process, arg, input)
			.map_ok(|flow| flow.map_break(|option| option.map(futures::StreamExt::boxed)))
			.boxed()
	}

	fn try_touch_process<'a>(
		&'a self,
		id: &'a tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_touch_process(id, arg).boxed()
	}

	fn try_wait_process_future<'a>(
		&'a self,
		process: &'a tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::wait::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::process::outcome::Data>>>>>,
	> {
		self.try_wait_process_future(process, arg)
			.map_ok(|option| option.map(futures::FutureExt::boxed))
			.boxed()
	}
}
