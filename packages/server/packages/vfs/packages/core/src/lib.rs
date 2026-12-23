use {futures::future::BoxFuture, tangram_client::prelude::*};

#[cfg(target_os = "linux")]
pub struct Detached {
	pub files: Vec<std::os::fd::OwnedFd>,
	pub state: std::sync::Arc<str>,
}

/// A running vfs.
pub trait Server: Send {
	#[cfg(target_os = "linux")]
	fn can_detach(&self) -> bool;

	#[cfg(target_os = "linux")]
	fn detach(&mut self) -> BoxFuture<'_, tg::Result<Detached>>;

	#[cfg(target_os = "linux")]
	fn prepare_detach(&self, prefix: String) -> tg::Result<usize>;

	fn provider(&self) -> std::sync::Arc<dyn Provider>;

	fn stop(&self);

	fn wait(self: Box<Self>) -> BoxFuture<'static, ()>;
}

/// A handle to a vfs provider that does not keep the provider alive.
pub trait Provider: Send + Sync {
	fn cache_subtree(&self, id: &tg::object::Id, expires_at: i64);

	fn set_principal(&self, principal: tg::Principal);

	fn try_authorize_subtree(&self, id: &tg::artifact::Id) -> Option<i64>;

	fn try_get_pointer(&self, id: &tg::artifact::Id) -> Option<tg::graph::data::Pointer>;
}
