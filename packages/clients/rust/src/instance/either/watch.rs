use {crate::prelude::*, futures::FutureExt as _};

impl<L, R> tg::instance::Watch for tg::Either<L, R>
where
	L: tg::instance::Watch,
	R: tg::instance::Watch,
{
	fn list_watches(
		&self,
		arg: tg::watch::list::Arg,
	) -> impl Future<Output = tg::Result<tg::watch::list::Output>> {
		match self {
			tg::Either::Left(s) => s.list_watches(arg).left_future(),
			tg::Either::Right(s) => s.list_watches(arg).right_future(),
		}
	}

	fn try_get_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> impl Future<Output = tg::Result<Option<tg::watch::get::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_get_watch(watch).left_future(),
			tg::Either::Right(s) => s.try_get_watch(watch).right_future(),
		}
	}

	fn try_delete_watch(
		&self,
		watch: &tg::watch::Selector,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		match self {
			tg::Either::Left(s) => s.try_delete_watch(watch).left_future(),
			tg::Either::Right(s) => s.try_delete_watch(watch).right_future(),
		}
	}

	fn touch_watch(
		&self,
		watch: &tg::watch::Selector,
		arg: tg::watch::touch::Arg,
	) -> impl Future<Output = tg::Result<()>> {
		match self {
			tg::Either::Left(s) => s.touch_watch(watch, arg).left_future(),
			tg::Either::Right(s) => s.touch_watch(watch, arg).right_future(),
		}
	}
}
