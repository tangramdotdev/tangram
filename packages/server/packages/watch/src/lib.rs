use {
	futures::{FutureExt as _, future::BoxFuture},
	std::{path::PathBuf, sync::Arc},
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
	tangram_server_core::{
		Session,
		watch::{Event, EventKind, Message, Watches},
	},
};

pub mod delete;
pub mod get;
pub mod list;
pub mod touch;

/// The component.
#[derive(Clone)]
pub struct Component(Arc<State>);

pub struct State {
	pub watches: Watches,
}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		let watches = Watches::new();
		let state = State { watches };

		Self(Arc::new(state))
	}

	pub(crate) async fn request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		match (method, path_components.as_slice()) {
			(http::Method::GET, ["watches"]) => self.list_watches_request(session, request).await,
			(http::Method::GET, ["watches", watch]) => {
				self.try_get_watch_request(session, request, watch).await
			},
			(http::Method::DELETE, ["watches", watch]) => {
				self.try_delete_watch_request(session, request, watch).await
			},
			(http::Method::POST, ["watches", watch, "touch"]) => {
				self.touch_watch_request(session, request, watch).await
			},
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}

	pub(crate) fn parse_selector(segment: &str) -> tg::Result<tg::watch::Selector> {
		let decoded = percent_encoding::percent_decode_str(segment)
			.decode_utf8()
			.map_err(|error| tg::error!(argument, !error, "failed to decode the watch selector"))?;
		let selector = decoded
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the watch selector"))?;

		Ok(selector)
	}

	pub(crate) async fn canonicalize_watch_path(path: &std::path::Path) -> tg::Result<PathBuf> {
		if !path.is_absolute() {
			return Err(tg::error!(argument, path = ?path, "the path must be absolute"));
		}
		let path = tangram_util::fs::canonicalize_parent(path).await.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to canonicalize the path's parent"),
		)?;

		Ok(path)
	}
}

impl Default for Component {
	fn default() -> Self {
		Self::new()
	}
}

impl std::ops::Deref for Component {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl tangram_server_core::component::Lifecycle for Component {
	fn stop<'a>(&'a self, _server: &'a tangram_server_core::Server) -> BoxFuture<'a, ()> {
		async move {
			self.watches.clear();
		}
		.boxed()
	}

	fn abort(&self) {
		self.watches.clear();
	}
}

impl tangram_server_core::watch::Component for Component {
	fn watches(&self) -> &Watches {
		&self.watches
	}

	fn list_watches<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: tg::watch::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::watch::list::Output>> {
		self.list_watches(session, arg).boxed()
	}

	fn try_get_watch<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<tg::watch::get::Output>>> {
		self.try_get_watch(session, watch).boxed()
	}

	fn try_delete_watch<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_delete_watch(session, watch).boxed()
	}

	fn touch_watch<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		watch: &'a tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.touch_watch(session, watch, arg).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}
}
