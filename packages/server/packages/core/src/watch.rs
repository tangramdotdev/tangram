use {
	crate::Session, futures::future::BoxFuture, tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

pub use tangram_server_watch_core::{
	Checkpoint, Event, EventKind, Expire, Key, LockWriteGuard, Message, NewArg, Snapshot, State,
	UpdateArg, Watch, Watches, directory_matches_disk, metadata_matches_disk,
};

/// The watch component.
pub trait Component: crate::component::Lifecycle {
	fn watches(&self) -> &Watches;

	fn list_watches<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::watch::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::watch::list::Output>>;

	fn try_get_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<tg::watch::get::Output>>>;

	fn try_delete_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn touch_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;
}
