use crate::prelude::*;

impl tg::instance::Watch for tg::Session {
	fn list_watches(
		&self,
		arg: tg::watch::list::Arg,
	) -> impl Future<Output = tg::Result<tg::watch::list::Output>> {
		self.list_watches(arg)
	}

	fn try_get_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> impl Future<Output = tg::Result<Option<tg::watch::get::Output>>> {
		self.try_get_watch(watch)
	}

	fn try_delete_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_delete_watch(watch)
	}

	fn touch_watch(
		&self,
		watch: &tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send {
		self.touch_watch(watch, arg)
	}
}
