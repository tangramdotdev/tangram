use {
	self::{
		watch::{Checkpoint, Expire, NewArg, Watch},
		watches::Watches,
	},
	futures::{FutureExt as _, future::BoxFuture},
	std::{
		path::{Path, PathBuf},
		sync::Arc,
	},
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
	tangram_server_checkin_core::Graph,
	tangram_server_core::{
		Server, Session,
		watch::{CreateArg, Key, LockWrite, Snapshot, UpdateArg},
	},
};

#[cfg(target_os = "macos")]
mod darwin;
mod event;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(test)]
mod tests;
mod watch;
mod watches;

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

	pub(crate) async fn canonicalize_watch_path(
		session: &Session,
		path: &Path,
	) -> tg::Result<PathBuf> {
		if !path.is_absolute() {
			return Err(tg::error!(argument, path = ?path, "the path must be absolute"));
		}
		let filesystem = session.filesystem()?;
		let path = path.to_owned();
		let path = tokio::task::spawn_blocking(move || filesystem.canonicalize_parent(&path))
			.await
			.map_err(|error| tg::error!(!error, "the canonicalize task panicked"))??;

		Ok(path)
	}

	fn watch_expire(&self, server: &Server, id: tg::watch::Id) -> Expire {
		let component = self.clone();
		let server = server.clone();
		Arc::new(move || {
			let component = component.clone();
			let id = id.clone();
			let server = server.clone();
			async move {
				component.watches.remove(&id);
				tangram_server_core::checkpoint!(server, "watch.removed").await;
			}
			.boxed()
		})
	}

	fn watch_checkpoint(server: &Server) -> Option<Checkpoint> {
		server.checkpoints.as_ref()?;
		let server = server.clone();
		let checkpoint: Checkpoint = Arc::new(move |path| {
			let server = server.clone();
			async move {
				tangram_server_core::checkpoint!(server, "watch.event", path = %path.display())
					.await;
			}
			.boxed()
		});

		Some(checkpoint)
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

impl tangram_server_core::Component for Component {
	fn stop<'a>(&'a self, server: &'a Server) -> BoxFuture<'a, ()> {
		async move {
			self.watches.close();
			#[cfg(target_os = "macos")]
			tokio::fs::remove_dir_all(server.path.join("watch/sentinels"))
				.await
				.ok();
			#[cfg(not(target_os = "macos"))]
			let _ = server;
		}
		.boxed()
	}

	fn abort(&self) {
		self.watches.close();
	}
}

impl tangram_server_core::watch::Component for Component {
	fn begin_lock_write<'a>(
		&'a self,
		key: &'a Key,
		id: &'a tg::watch::Id,
		graph: &'a Graph,
		version: u64,
	) -> BoxFuture<'a, tg::Result<LockWrite>> {
		async move {
			let watch = self
				.watches
				.get_by_key(key)
				.filter(|watch| watch.id() == id)
				.ok_or_else(|| tg::error!("the watch changed during checkin"))?;
			let lock_write = watch
				.begin_lock_write(graph, version)
				.await
				.ok_or_else(|| tg::error!("files were modified during checkin"))?;

			Ok(lock_write)
		}
		.boxed()
	}

	fn create<'a>(
		&'a self,
		server: &'a Server,
		key: Key,
		arg: CreateArg<'a>,
	) -> BoxFuture<'a, tg::Result<()>> {
		async move {
			let CreateArg {
				graph,
				lock,
				next,
				index,
				solutions,
			} = arg;
			let checkpoint = Self::watch_checkpoint(server);
			let clock = server.clock.clone();
			let config = server.config.watch.clone().unwrap_or_default();
			let id = tg::watch::Id::new();
			let expire = self.watch_expire(server, id.clone());
			let new_arg = NewArg {
				checkpoint,
				clock,
				config,
				expire,
				graph,
				id,
				lock,
				next,
				#[cfg(target_os = "macos")]
				sentinel_dir: server.path.join("watch/sentinels"),
				solutions,
			};

			// Create the watch, which watches its paths. If it cannot be created, then index the checkin without a watch.
			let watch = match Watch::new(key.clone(), new_arg).await {
				Ok(watch) => Arc::new(watch),
				Err(error) => {
					tracing::warn!(%error, "failed to create the watch");
					return index.await;
				},
			};

			// Insert the watch and begin its index while holding the watch's state, so that no snapshot is created before an indexer accepts the index writes.
			let mut state = watch.lock().await;
			if !self.watches.try_insert_vacant(key.clone(), watch.clone()) {
				return Err(tg::error!("the watch changed during checkin"));
			}
			let sender = state.begin_index();
			drop(state);

			// Enqueue the index writes without holding the watch's state, and send the result to the snapshots that wait for it. Remove the watch if the enqueue fails.
			let result = index.await;
			sender.send_replace(Some(result.clone()));
			if result.is_err() {
				self.watches.remove_if_id(&key, watch.id());
			}
			result?;

			Ok(())
		}
		.boxed()
	}

	fn invalidate_objects<'a>(&'a self, objects: &'a [tg::object::Id]) -> BoxFuture<'a, ()> {
		async move {
			for watch in self.watches.all() {
				watch.invalidate_objects(objects).await;
			}
		}
		.boxed()
	}

	fn is_current<'a>(
		&'a self,
		key: &'a Key,
		id: &'a tg::watch::Id,
		graph: &'a Graph,
		version: u64,
	) -> BoxFuture<'a, bool> {
		async move {
			let Some(watch) = self
				.watches
				.get_by_key(key)
				.filter(|watch| watch.id() == id)
			else {
				return false;
			};
			watch.is_current(graph, version).await
		}
		.boxed()
	}

	fn list_watches<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::watch::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::watch::list::Output>> {
		self.list_watches(session, arg).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}

	fn reset_timeout<'a>(&'a self, key: &'a Key, id: &'a tg::watch::Id) -> BoxFuture<'a, ()> {
		async move {
			if let Some(watch) = self
				.watches
				.get_by_key(key)
				.filter(|watch| watch.id() == id)
			{
				watch.reset_timeout().await;
			}
		}
		.boxed()
	}

	fn touch_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.touch_watch(session, watch, arg).boxed()
	}

	fn try_delete_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_delete_watch(session, watch).boxed()
	}

	fn try_get_snapshot<'a>(&'a self, key: &'a Key) -> BoxFuture<'a, tg::Result<Option<Snapshot>>> {
		async move {
			let Some(watch) = self.watches.get_by_key(key) else {
				return Ok(None);
			};
			let id = watch.id().clone();
			let snapshot = watch.get();
			drop(watch);
			match snapshot.await {
				Ok(snapshot) => Ok(Some(snapshot)),
				Err(error) => {
					if self.watches.remove_if_id(key, &id).is_none() {
						return Err(tg::error!(!error, "the watch changed during indexing"));
					}
					Ok(None)
				},
			}
		}
		.boxed()
	}

	fn try_get_watch<'a>(
		&'a self,
		session: &'a Session,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<tg::watch::get::Output>>> {
		self.try_get_watch(session, watch).boxed()
	}

	fn update<'a>(
		&'a self,
		key: &'a Key,
		id: &'a tg::watch::Id,
		arg: UpdateArg<'a>,
	) -> BoxFuture<'a, tg::Result<()>> {
		async move {
			let watch = self
				.watches
				.get_by_key(key)
				.filter(|watch| watch.id() == id)
				.ok_or_else(|| tg::error!("the watch changed during checkin"))?;
			if !watch.update(arg).await? {
				return Err(tg::error!("files were modified during checkin"));
			}

			Ok(())
		}
		.boxed()
	}
}
