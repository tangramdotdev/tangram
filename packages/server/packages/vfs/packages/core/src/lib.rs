use {futures::future::BoxFuture, tangram_client::prelude::*};

/// A running vfs.
pub trait Server: Send {
	fn provider(&self) -> std::sync::Arc<dyn Provider>;

	fn stop(&self);

	fn wait(self: Box<Self>) -> BoxFuture<'static, ()>;
}

/// A handle to a vfs provider that does not keep the provider alive.
pub trait Provider: Send + Sync {
	fn remote_tokens(&self, id: &tg::object::Id) -> tg::authorization::Tokens;

	fn root_tokens(&self, id: &tg::artifact::Id) -> tg::authorization::Tokens;

	fn seed_tokens(&self, id: &tg::Id, tokens: &tg::authorization::Tokens);

	fn set_principal(&self, principal: tg::Principal);
}
