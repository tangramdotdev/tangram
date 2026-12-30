use {
	crate::prelude::*,
	futures::{future::BoxFuture, prelude::*, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_futures::{BoxAsyncBufRead, BoxAsyncRead, BoxAsyncWrite},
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

pub use self::{
	checkpoint::Checkpoint, clock::Clock, grant::Grant, group::Group, module::Module,
	object::Object, organization::Organization, process::Process, remote::Remote, runner::Runner,
	sandbox::Sandbox, secret::Secret, tag::Tag, token::Token, user::User, watch::Watch,
};

pub trait Instance:
	Checkpoint
	+ Clock
	+ Grant
	+ Group
	+ Module
	+ Object
	+ Organization
	+ Process
	+ Remote
	+ Runner
	+ Sandbox
	+ Secret
	+ Tag
	+ Token
	+ User
	+ Watch
	+ Send
	+ Sync
	+ 'static
{
	fn ancestors<'a>(
		&'a self,
		id: &'a tg::Id,
		arg: tg::ancestors::Arg,
	) -> BoxFuture<'a, tg::Result<tg::ancestors::Output>>;

	fn arg(&self) -> tg::Arg;

	fn check(&self, arg: tg::check::Arg) -> BoxFuture<'_, tg::Result<tg::check::Output>>;

	fn checkin(
		&self,
		arg: tg::checkin::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::checkin::Output>>>>,
	>;

	fn checkout(
		&self,
		arg: tg::checkout::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::checkout::Output>>>>,
	>;

	fn clean(
		&self,
	) -> BoxFuture<
		'_,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::clean::Output>>>>,
	>;

	fn document(&self, arg: tg::document::Arg) -> BoxFuture<'_, tg::Result<tg::document::Output>>;

	fn format(&self, arg: tg::format::Arg) -> BoxFuture<'_, tg::Result<()>>;

	fn health(&self, arg: tg::health::Arg) -> BoxFuture<'_, tg::Result<tg::Health>>;

	fn whoami(&self, arg: tg::whoami::Arg) -> BoxFuture<'_, tg::Result<tg::Principal>>;

	fn index(
		&self,
		arg: tg::index::Arg,
	) -> BoxFuture<'_, tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<()>>>>>;

	fn list(&self, arg: tg::list::Arg) -> BoxFuture<'_, tg::Result<tg::list::Output>>;

	fn match_(&self, arg: tg::match_::Arg) -> BoxFuture<'_, tg::Result<tg::match_::Output>>;

	fn lsp<'a>(
		&'a self,
		input: BoxAsyncBufRead<'static>,
		output: BoxAsyncWrite<'static>,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn pull(
		&self,
		arg: tg::pull::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<(
			tg::pull::Header,
			BoxStream<'static, tg::Result<tg::progress::Event<tg::pull::Output>>>,
		)>,
	>;

	fn push(
		&self,
		arg: tg::push::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<(
			tg::push::Header,
			BoxStream<'static, tg::Result<tg::progress::Event<tg::push::Output>>>,
		)>,
	>;

	fn sync<'a>(
		&'a self,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::sync::Header,
					BoxStream<'static, tg::Result<ControlFlow<tg::sync::Message, tg::Error>>>,
				),
				tg::Error,
			>,
		>,
	>;

	fn try_get<'a>(
		&'a self,
		reference: &'a tg::Reference,
		arg: tg::get::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::get::Output>>>>>,
	>;

	fn try_resolve<'a>(
		&'a self,
		reference: &'a tg::Reference,
		arg: tg::resolve::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>,
		>,
	>;

	fn try_read_stream(
		&self,
		arg: tg::read::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<Option<BoxStream<'static, tg::Result<ControlFlow<tg::read::Event, tg::Error>>>>>,
	>;

	fn write<'a>(
		&'a self,
		arg: tg::write::Arg,
		reader: BoxAsyncRead<'static>,
	) -> BoxFuture<'a, tg::Result<tg::write::Output>>;
}

impl<T> Instance for T
where
	T: tg::instance::Instance,
{
	fn ancestors<'a>(
		&'a self,
		id: &'a tg::Id,
		arg: tg::ancestors::Arg,
	) -> BoxFuture<'a, tg::Result<tg::ancestors::Output>> {
		self.ancestors(id, arg).boxed()
	}

	fn arg(&self) -> tg::Arg {
		tg::instance::Instance::arg(self)
	}

	fn check(&self, arg: tg::check::Arg) -> BoxFuture<'_, tg::Result<tg::check::Output>> {
		self.check(arg).boxed()
	}

	fn checkin(
		&self,
		arg: tg::checkin::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::checkin::Output>>>>,
	> {
		self.checkin(arg).map_ok(futures::StreamExt::boxed).boxed()
	}

	fn checkout(
		&self,
		arg: tg::checkout::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::checkout::Output>>>>,
	> {
		self.checkout(arg).map_ok(futures::StreamExt::boxed).boxed()
	}

	fn clean(
		&self,
	) -> BoxFuture<
		'_,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::clean::Output>>>>,
	> {
		self.clean().map_ok(futures::StreamExt::boxed).boxed()
	}

	fn document(&self, arg: tg::document::Arg) -> BoxFuture<'_, tg::Result<tg::document::Output>> {
		self.document(arg).boxed()
	}

	fn format(&self, arg: tg::format::Arg) -> BoxFuture<'_, tg::Result<()>> {
		self.format(arg).boxed()
	}

	fn health(&self, arg: tg::health::Arg) -> BoxFuture<'_, tg::Result<tg::Health>> {
		self.health(arg).boxed()
	}

	fn whoami(&self, arg: tg::whoami::Arg) -> BoxFuture<'_, tg::Result<tg::Principal>> {
		self.whoami(arg).boxed()
	}

	fn index(
		&self,
		arg: tg::index::Arg,
	) -> BoxFuture<'_, tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<()>>>>> {
		self.index(arg).map_ok(futures::StreamExt::boxed).boxed()
	}

	fn list(&self, arg: tg::list::Arg) -> BoxFuture<'_, tg::Result<tg::list::Output>> {
		self.list(arg).boxed()
	}

	fn match_(&self, arg: tg::match_::Arg) -> BoxFuture<'_, tg::Result<tg::match_::Output>> {
		self.match_(arg).boxed()
	}

	fn lsp<'a>(
		&'a self,
		input: BoxAsyncBufRead<'static>,
		output: BoxAsyncWrite<'static>,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.lsp(input, output).boxed()
	}

	fn pull(
		&self,
		arg: tg::pull::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<(
			tg::pull::Header,
			BoxStream<'static, tg::Result<tg::progress::Event<tg::pull::Output>>>,
		)>,
	> {
		self.pull(arg)
			.map_ok(|(header, stream)| (header, stream.boxed()))
			.boxed()
	}

	fn push(
		&self,
		arg: tg::push::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<(
			tg::push::Header,
			BoxStream<'static, tg::Result<tg::progress::Event<tg::push::Output>>>,
		)>,
	> {
		self.push(arg)
			.map_ok(|(header, stream)| (header, stream.boxed()))
			.boxed()
	}

	fn sync<'a>(
		&'a self,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::sync::Header,
					BoxStream<'static, tg::Result<ControlFlow<tg::sync::Message, tg::Error>>>,
				),
				tg::Error,
			>,
		>,
	> {
		self.sync(arg, stream)
			.map_ok(|flow| flow.map_break(|(header, stream)| (header, stream.boxed())))
			.boxed()
	}

	fn try_get<'a>(
		&'a self,
		reference: &'a tg::Reference,
		arg: tg::get::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::get::Output>>>>>,
	> {
		self.try_get(reference, arg)
			.map_ok(futures::StreamExt::boxed)
			.boxed()
	}

	fn try_resolve<'a>(
		&'a self,
		reference: &'a tg::Reference,
		arg: tg::resolve::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>,
		>,
	> {
		self.try_resolve(reference, arg)
			.map_ok(futures::StreamExt::boxed)
			.boxed()
	}

	fn try_read_stream(
		&self,
		arg: tg::read::Arg,
	) -> BoxFuture<
		'_,
		tg::Result<Option<BoxStream<'static, tg::Result<ControlFlow<tg::read::Event, tg::Error>>>>>,
	> {
		self.try_read_stream(arg)
			.map_ok(|option| option.map(futures::StreamExt::boxed))
			.boxed()
	}

	fn write<'a>(
		&'a self,
		arg: tg::write::Arg,
		reader: BoxAsyncRead<'static>,
	) -> BoxFuture<'a, tg::Result<tg::write::Output>> {
		self.write(arg, reader).boxed()
	}
}
