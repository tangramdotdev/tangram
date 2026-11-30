use {super::Instance, crate::prelude::*, futures::future::BoxFuture};

impl tg::instance::Watch for Instance {
	fn list_watches(
		&self,
		arg: tg::watch::list::Arg,
	) -> impl Future<Output = tg::Result<tg::watch::list::Output>> {
		self.0.list_watches(arg)
	}

	fn try_get_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> impl Future<Output = tg::Result<Option<tg::watch::get::Output>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_get_watch(watch)) }
	}

	fn try_delete_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_delete_watch(watch)) }
	}

	fn touch_watch(
		&self,
		watch: &tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> impl Future<Output = tg::Result<()>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.touch_watch(watch, arg)) }
	}
}
