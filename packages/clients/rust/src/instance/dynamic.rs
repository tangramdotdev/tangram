use {
	crate::prelude::*,
	futures::{Stream, future::BoxFuture, stream::BoxStream},
	std::{ops::ControlFlow, sync::Arc},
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

#[derive(Clone)]
pub struct Instance(
	Arc<dyn super::erased::Instance>,
	Option<(tg::process::Id, tg::process::attach::Connection)>,
);

impl Instance {
	#[must_use]
	pub fn new(instance: impl tg::Instance) -> Self {
		Self(Arc::new(instance), None)
	}

	#[must_use]
	pub(crate) fn with_connection(
		instance: impl tg::Instance,
		id: tg::process::Id,
		connection: tg::process::attach::Connection,
	) -> Self {
		Self(Arc::new(instance), Some((id, connection)))
	}

	#[must_use]
	fn try_connection(&self, id: &tg::process::Id) -> Option<&tg::process::attach::Connection> {
		self.1
			.as_ref()
			.filter(|(process, connection)| process == id && !connection.detached())
			.map(|(_, connection)| connection)
	}
}

impl tg::Instance for Instance {
	async fn ancestors(
		&self,
		id: &tg::Id,
		arg: tg::ancestors::Arg,
	) -> tg::Result<tg::ancestors::Output> {
		self.0.ancestors(id, arg).await
	}

	fn arg(&self) -> tg::Arg {
		self.0.arg()
	}

	fn check(&self, arg: tg::check::Arg) -> impl Future<Output = tg::Result<tg::check::Output>> {
		self.0.check(arg)
	}

	fn checkin(
		&self,
		arg: tg::checkin::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<tg::checkin::Output>>> + Send + 'static,
		>,
	> {
		self.0.checkin(arg)
	}

	fn checkout(
		&self,
		arg: tg::checkout::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<tg::checkout::Output>>> + Send + 'static,
		>,
	> {
		self.0.checkout(arg)
	}

	fn clean(
		&self,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<tg::clean::Output>>> + Send + 'static,
		>,
	> {
		self.0.clean()
	}

	fn document(
		&self,
		arg: tg::document::Arg,
	) -> impl Future<Output = tg::Result<tg::document::Output>> {
		self.0.document(arg)
	}

	fn format(&self, arg: tg::format::Arg) -> impl Future<Output = tg::Result<()>> {
		self.0.format(arg)
	}

	fn health(&self, arg: tg::health::Arg) -> impl Future<Output = tg::Result<tg::Health>> {
		self.0.health(arg)
	}

	fn whoami(&self, arg: tg::whoami::Arg) -> impl Future<Output = tg::Result<tg::Principal>> {
		self.0.whoami(arg)
	}

	fn index(
		&self,
		arg: tg::index::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::progress::Event<()>>> + Send + 'static,
		>,
	> {
		self.0.index(arg)
	}

	fn list(&self, arg: tg::list::Arg) -> impl Future<Output = tg::Result<tg::list::Output>> {
		self.0.list(arg)
	}

	fn match_(&self, arg: tg::match_::Arg) -> impl Future<Output = tg::Result<tg::match_::Output>> {
		self.0.match_(arg)
	}

	fn lsp(
		&self,
		input: impl AsyncBufRead + Send + Unpin + 'static,
		output: impl AsyncWrite + Send + Unpin + 'static,
	) -> impl Future<Output = tg::Result<()>> {
		self.0.lsp(Box::pin(input), Box::pin(output))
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
		self.0.pull(arg)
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
		self.0.push(arg)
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
		self.0.sync(arg, stream)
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
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, tg::Result<BoxStream<_>>>>(
				self.0.try_get(reference, arg),
			)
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
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, tg::Result<BoxStream<_>>>>(
				self.0.try_resolve(reference, arg),
			)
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
		unsafe {
			std::mem::transmute::<_, BoxFuture<'_, tg::Result<Option<BoxStream<_>>>>>(
				self.0.try_read_stream(arg),
			)
		}
	}

	fn write(
		&self,
		arg: tg::write::Arg,
		reader: impl AsyncRead + Send + 'static,
	) -> impl Future<Output = tg::Result<tg::write::Output>> {
		self.0.write(arg, Box::pin(reader))
	}
}
