use {
	crate::prelude::*,
	futures::{future::BoxFuture, prelude::*},
};

pub trait Watch: Send + Sync + 'static {
	fn list_watches(
		&self,
		arg: tg::watch::list::Arg,
	) -> BoxFuture<'_, tg::Result<tg::watch::list::Output>>;

	fn try_get_watch<'a>(
		&'a self,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<tg::watch::get::Output>>>;

	fn try_delete_watch<'a>(
		&'a self,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn touch_watch<'a>(
		&'a self,
		watch: &'a tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> BoxFuture<'a, tg::Result<()>>;
}

impl<T> Watch for T
where
	T: tg::instance::Watch,
{
	fn list_watches(
		&self,
		arg: tg::watch::list::Arg,
	) -> BoxFuture<'_, tg::Result<tg::watch::list::Output>> {
		self.list_watches(arg).boxed()
	}

	fn try_get_watch<'a>(
		&'a self,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<tg::watch::get::Output>>> {
		self.try_get_watch(watch).boxed()
	}

	fn try_delete_watch<'a>(
		&'a self,
		watch: &'a tg::watch::Selector,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_delete_watch(watch).boxed()
	}

	fn touch_watch<'a>(
		&'a self,
		watch: &'a tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.touch_watch(watch, arg).boxed()
	}
}
