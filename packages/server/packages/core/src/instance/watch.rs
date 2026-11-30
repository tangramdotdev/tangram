use {crate::Server, tangram_client::prelude::*};

impl tg::instance::Watch for Server {
	async fn list_watches(&self, arg: tg::watch::list::Arg) -> tg::Result<tg::watch::list::Output> {
		self.session(&self.context).list_watches(arg).await
	}

	async fn try_get_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> tg::Result<Option<tg::watch::get::Output>> {
		self.session(&self.context).try_get_watch(watch).await
	}

	async fn try_delete_watch(&self, watch: &tg::watch::Selector) -> tg::Result<Option<()>> {
		self.session(&self.context).try_delete_watch(watch).await
	}

	async fn touch_watch(
		&self,
		watch: &tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> tg::Result<()> {
		self.session(&self.context).touch_watch(watch, arg).await
	}
}
