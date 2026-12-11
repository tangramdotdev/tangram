use {
	crate::{Server, Session, context::Credentials},
	futures::future::BoxFuture,
	std::{path::PathBuf, sync::Arc},
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
	tangram_server_checkin_core::{Graph, Solutions},
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Key {
	/// The credentials of the callers that share the watch, so that a caller never reuses a watch of another user's view of the filesystem.
	pub credentials: Option<Credentials>,

	pub options: tg::checkin::Options,

	pub path: PathBuf,

	pub principal: tg::Principal,
}

pub struct Snapshot {
	pub graph: Graph,
	pub id: tg::watch::Id,
	pub lock: Option<Arc<tg::graph::data::Leaf>>,
	pub solutions: Solutions,
	pub version: u64,
}

pub struct CreateArg<'a> {
	pub graph: Graph,

	/// The enqueue of the checkin's index writes, which the watch awaits without holding its state, and whose result a snapshot of the checkin's version waits for, so that none is created before an indexer accepts its writes.
	pub index: BoxFuture<'a, tg::Result<()>>,

	pub lock: Option<Arc<tg::graph::data::Leaf>>,

	pub next: usize,

	pub solutions: Solutions,
}

pub struct UpdateArg<'a> {
	pub graph: Graph,

	/// The enqueue of the checkin's index writes, which the watch awaits without holding its state, and whose result a snapshot of the checkin's version waits for, so that none is created before an indexer accepts its writes.
	pub index: BoxFuture<'a, tg::Result<()>>,

	pub lock: Option<Arc<tg::graph::data::Leaf>>,

	pub lock_write: Option<LockWrite>,

	pub next: usize,

	pub solutions: Solutions,

	pub version: u64,
}

pub struct LockWrite {
	on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
	version: u64,
}

/// The watch component.
pub trait Component: crate::Component {
	fn begin_lock_write<'a>(
		&'a self,
		key: &'a Key,
		id: &'a tg::watch::Id,
		graph: &'a Graph,
		version: u64,
	) -> BoxFuture<'a, tg::Result<LockWrite>>;

	fn create<'a>(
		&'a self,
		server: &'a Server,
		key: Key,
		arg: CreateArg<'a>,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn invalidate_objects<'a>(&'a self, objects: &'a [tg::object::Id]) -> BoxFuture<'a, ()>;

	fn is_current<'a>(
		&'a self,
		key: &'a Key,
		id: &'a tg::watch::Id,
		graph: &'a Graph,
		version: u64,
	) -> BoxFuture<'a, bool>;

	fn list_watches<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::watch::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::watch::list::Output>>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn reset_timeout<'a>(&'a self, key: &'a Key, id: &'a tg::watch::Id) -> BoxFuture<'a, ()>;

	fn touch_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn try_delete_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_get_snapshot<'a>(&'a self, key: &'a Key) -> BoxFuture<'a, tg::Result<Option<Snapshot>>>;

	fn try_get_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<tg::watch::get::Output>>>;

	fn update<'a>(
		&'a self,
		key: &'a Key,
		id: &'a tg::watch::Id,
		arg: UpdateArg<'a>,
	) -> BoxFuture<'a, tg::Result<()>>;
}

impl LockWrite {
	#[must_use]
	pub fn new(version: u64, on_drop: impl FnOnce() + Send + Sync + 'static) -> Self {
		let on_drop = Some(Box::new(on_drop) as Box<dyn FnOnce() + Send + Sync>);

		Self { on_drop, version }
	}

	#[must_use]
	pub fn version(&self) -> u64 {
		self.version
	}

	pub fn finish(mut self) {
		self.on_drop.take();
	}
}

impl Drop for LockWrite {
	fn drop(&mut self) {
		if let Some(on_drop) = self.on_drop.take() {
			on_drop();
		}
	}
}
