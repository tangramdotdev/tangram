use {
	crate::{Server, Session},
	futures::future::BoxFuture,
	std::{
		path::{Path, PathBuf},
		sync::Arc,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Shared,
	tangram_http::body::Boxed as BoxBody,
	tangram_server_checkin_core::{Graph, Solutions},
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Key {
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
	pub lock: Option<Arc<tg::graph::data::Leaf>>,
	pub next: usize,
	pub solutions: Solutions,
	pub spawn_index_task: Box<dyn FnOnce() -> Shared<tg::Result<()>> + Send + 'a>,
}

pub struct UpdateArg<'a> {
	pub graph: Graph,
	pub lock: Option<Arc<tg::graph::data::Leaf>>,
	pub lock_write_guard: Option<LockWriteGuard>,
	pub next: usize,
	pub solutions: Solutions,
	pub spawn_index_task: Box<dyn FnOnce() -> Shared<tg::Result<()>> + Send + 'a>,
	pub version: u64,
}

pub struct LockWriteGuard {
	on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
	version: u64,
}

/// The watch component.
pub trait Component: crate::component::Lifecycle {
	fn can_reuse(&self, key: &Key, id: &tg::watch::Id, graph: &Graph, version: u64) -> bool;

	fn create(&self, server: &Server, key: Key, arg: CreateArg<'_>) -> tg::Result<()>;

	fn directory_matches_disk(
		&self,
		graph: &Graph,
		path: &Path,
		root: &Path,
		ignore: bool,
		store_path: Option<&Path>,
	) -> bool;

	fn invalidate_objects(&self, objects: &[tg::object::Id]);

	fn list_watches<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::watch::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::watch::list::Output>>;

	fn metadata_matches_disk(&self, graph: &Graph, path: &Path) -> bool;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn reset_timeout(&self, key: &Key, id: &tg::watch::Id);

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

	fn try_reserve_lock_write(
		&self,
		key: &Key,
		id: &tg::watch::Id,
		graph: &Graph,
		version: u64,
	) -> tg::Result<LockWriteGuard>;

	fn update(&self, key: &Key, id: &tg::watch::Id, arg: UpdateArg<'_>) -> tg::Result<()>;
}

impl LockWriteGuard {
	#[must_use]
	pub fn new(version: u64, on_drop: impl FnOnce() + Send + Sync + 'static) -> Self {
		let on_drop = Some(Box::new(on_drop) as Box<dyn FnOnce() + Send + Sync>);

		Self { on_drop, version }
	}

	#[must_use]
	pub fn version(&self) -> u64 {
		self.version
	}

	pub fn commit(mut self) {
		self.on_drop.take();
	}
}

impl Drop for LockWriteGuard {
	fn drop(&mut self) {
		if let Some(on_drop) = self.on_drop.take() {
			on_drop();
		}
	}
}
