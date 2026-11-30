use {crate::Session, tangram_client::prelude::*};

impl tg::instance::Watch for Session {
	async fn list_watches(&self, arg: tg::watch::list::Arg) -> tg::Result<tg::watch::list::Output> {
		self.server.components.watch.list_watches(self, arg).await
	}

	async fn try_get_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> tg::Result<Option<tg::watch::get::Output>> {
		self.server
			.components
			.watch
			.try_get_watch(self, watch)
			.await
	}

	async fn try_delete_watch(&self, watch: &tg::watch::Selector) -> tg::Result<Option<()>> {
		self.server
			.components
			.watch
			.try_delete_watch(self, watch)
			.await
	}

	async fn touch_watch(
		&self,
		watch: &tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> tg::Result<()> {
		self.server
			.components
			.watch
			.touch_watch(self, watch, arg)
			.await
	}
}
