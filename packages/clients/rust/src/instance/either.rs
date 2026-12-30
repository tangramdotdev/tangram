use {
	crate::prelude::*,
	futures::{FutureExt as _, Stream, StreamExt as _, stream::BoxStream},
	std::ops::ControlFlow,
	tokio::io::{AsyncBufRead, AsyncRead, AsyncWrite},
};

mod checkpoint;
mod clock;
mod grant;
mod group;
mod module;
mod object;
mod organization;
mod process;
mod remote;
mod runner;
mod sandbox;
mod secret;
mod tag;
mod token;
mod user;
mod watch;

impl<L, R> tg::Instance for tg::Either<L, R>
where
	L: tg::Instance,
	R: tg::Instance,
{
	async fn ancestors(
		&self,
		id: &tg::Id,
		arg: tg::ancestors::Arg,
	) -> tg::Result<tg::ancestors::Output> {
		match self {
			tg::Either::Left(s) => s.ancestors(id, arg).await,
			tg::Either::Right(s) => s.ancestors(id, arg).await,
		}
	}

	fn arg(&self) -> tg::Arg {
		match self {
			tg::Either::Left(instance) => instance.arg(),
			tg::Either::Right(instance) => instance.arg(),
		}
	}

	fn check(&self, arg: tg::check::Arg) -> impl Future<Output = tg::Result<tg::check::Output>> {
		match self {
			tg::Either::Left(s) => s.check(arg).left_future(),
			tg::Either::Right(s) => s.check(arg).right_future(),
		}
	}

	fn checkin(
		&self,
		arg: tg::checkin::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<tg::checkin::Output>>> + Send + 'static,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.checkin(arg)
				.map(|result| result.map(futures::StreamExt::left_stream))
				.left_future(),
			tg::Either::Right(s) => s
				.checkin(arg)
				.map(|result| result.map(futures::StreamExt::right_stream))
				.right_future(),
		}
	}

	fn checkout(
		&self,
		arg: tg::checkout::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<tg::checkout::Output>>> + Send + 'static,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.checkout(arg)
				.map(|result| result.map(futures::StreamExt::left_stream))
				.left_future(),
			tg::Either::Right(s) => s
				.checkout(arg)
				.map(|result| result.map(futures::StreamExt::right_stream))
				.right_future(),
		}
	}

	fn clean(
		&self,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<tg::clean::Output>>> + Send + 'static,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.clean()
				.map(|result| result.map(futures::StreamExt::left_stream))
				.left_future(),
			tg::Either::Right(s) => s
				.clean()
				.map(|result| result.map(futures::StreamExt::right_stream))
				.right_future(),
		}
	}

	fn document(
		&self,
		arg: tg::document::Arg,
	) -> impl Future<Output = tg::Result<tg::document::Output>> {
		match self {
			tg::Either::Left(s) => s.document(arg).left_future(),
			tg::Either::Right(s) => s.document(arg).right_future(),
		}
	}

	fn format(&self, arg: tg::format::Arg) -> impl Future<Output = tg::Result<()>> {
		match self {
			tg::Either::Left(s) => s.format(arg).left_future(),
			tg::Either::Right(s) => s.format(arg).right_future(),
		}
	}

	fn health(&self, arg: tg::health::Arg) -> impl Future<Output = tg::Result<tg::Health>> {
		match self {
			tg::Either::Left(s) => s.health(arg).left_future(),
			tg::Either::Right(s) => s.health(arg).right_future(),
		}
	}

	fn whoami(&self, arg: tg::whoami::Arg) -> impl Future<Output = tg::Result<tg::Principal>> {
		match self {
			tg::Either::Left(s) => s.whoami(arg).left_future(),
			tg::Either::Right(s) => s.whoami(arg).right_future(),
		}
	}

	fn index(
		&self,
		arg: tg::index::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<()>>> + Send + 'static,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.index(arg)
				.map(|result| result.map(futures::StreamExt::left_stream))
				.left_future(),
			tg::Either::Right(s) => s
				.index(arg)
				.map(|result| result.map(futures::StreamExt::right_stream))
				.right_future(),
		}
	}

	fn list(&self, arg: tg::list::Arg) -> impl Future<Output = tg::Result<tg::list::Output>> {
		match self {
			tg::Either::Left(s) => s.list(arg).left_future(),
			tg::Either::Right(s) => s.list(arg).right_future(),
		}
	}

	fn match_(&self, arg: tg::match_::Arg) -> impl Future<Output = tg::Result<tg::match_::Output>> {
		match self {
			tg::Either::Left(s) => s.match_(arg.clone()).left_future(),
			tg::Either::Right(s) => s.match_(arg).right_future(),
		}
	}

	fn lsp(
		&self,
		input: impl AsyncBufRead + Send + Unpin + 'static,
		output: impl AsyncWrite + Send + Unpin + 'static,
	) -> impl Future<Output = tg::Result<()>> {
		match self {
			tg::Either::Left(s) => s.lsp(input, output).left_future(),
			tg::Either::Right(s) => s.lsp(input, output).right_future(),
		}
	}

	fn pull(
		&self,
		arg: tg::pull::Arg,
	) -> impl Future<
		Output = tg::Result<(
			tg::pull::Header,
			impl Stream<Item = tg::Result<tg::progress::Event<tg::pull::Output>>> + Send + 'static,
		)>,
	> {
		match self {
			tg::Either::Left(s) => s
				.pull(arg)
				.map(|result| result.map(|(header, stream)| (header, stream.left_stream())))
				.left_future(),
			tg::Either::Right(s) => s
				.pull(arg)
				.map(|result| result.map(|(header, stream)| (header, stream.right_stream())))
				.right_future(),
		}
	}

	fn push(
		&self,
		arg: tg::push::Arg,
	) -> impl Future<
		Output = tg::Result<(
			tg::push::Header,
			impl Stream<Item = tg::Result<tg::progress::Event<tg::push::Output>>> + Send + 'static,
		)>,
	> {
		match self {
			tg::Either::Left(s) => s
				.push(arg)
				.map(|result| result.map(|(header, stream)| (header, stream.left_stream())))
				.left_future(),
			tg::Either::Right(s) => s
				.push(arg)
				.map(|result| result.map(|(header, stream)| (header, stream.right_stream())))
				.right_future(),
		}
	}

	fn sync(
		&self,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> impl Future<
		Output = tg::Result<
			ControlFlow<
				(
					tg::sync::Header,
					impl Stream<Item = tg::Result<ControlFlow<tg::sync::Message, tg::Error>>>
					+ Send
					+ 'static,
				),
				tg::Error,
			>,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.sync(arg, stream)
				.map(|result| {
					result.map(|flow| {
						flow.map_break(|(header, stream)| (header, stream.left_stream()))
					})
				})
				.left_future(),
			tg::Either::Right(s) => s
				.sync(arg, stream)
				.map(|result| {
					result.map(|flow| {
						flow.map_break(|(header, stream)| (header, stream.right_stream()))
					})
				})
				.right_future(),
		}
	}

	fn try_get(
		&self,
		reference: &tg::Reference,
		arg: tg::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::get::Output>>>>
			+ Send
			+ 'static,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.try_get(reference, arg.clone())
				.map(|result| result.map(futures::StreamExt::left_stream))
				.left_future(),
			tg::Either::Right(s) => s
				.try_get(reference, arg)
				.map(|result| result.map(futures::StreamExt::right_stream))
				.right_future(),
		}
	}

	fn try_resolve(
		&self,
		reference: &tg::Reference,
		arg: tg::resolve::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>
			+ Send
			+ 'static,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.try_resolve(reference, arg.clone())
				.map(|result| result.map(futures::StreamExt::left_stream))
				.left_future(),
			tg::Either::Right(s) => s
				.try_resolve(reference, arg)
				.map(|result| result.map(futures::StreamExt::right_stream))
				.right_future(),
		}
	}

	fn try_read_stream(
		&self,
		arg: tg::read::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<Item = tg::Result<ControlFlow<tg::read::Event, tg::Error>>> + Send + 'static,
			>,
		>,
	> {
		match self {
			tg::Either::Left(s) => s
				.try_read_stream(arg)
				.map(|result| result.map(|option| option.map(futures::StreamExt::left_stream)))
				.left_future(),
			tg::Either::Right(s) => s
				.try_read_stream(arg)
				.map(|result| result.map(|option| option.map(futures::StreamExt::right_stream)))
				.right_future(),
		}
	}

	fn write(
		&self,
		arg: tg::write::Arg,
		reader: impl AsyncRead + Send + 'static,
	) -> impl Future<Output = tg::Result<tg::write::Output>> {
		match self {
			tg::Either::Left(s) => s.write(arg, reader).left_future(),
			tg::Either::Right(s) => s.write(arg, reader).right_future(),
		}
	}
}
