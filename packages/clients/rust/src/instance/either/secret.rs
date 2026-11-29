use {crate::prelude::*, futures::FutureExt as _};

impl<L, R> tg::instance::Secret for tg::Either<L, R>
where
	L: tg::instance::Secret,
	R: tg::instance::Secret,
{
	fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> impl Future<Output = tg::Result<tg::secret::create::Output>> {
		match self {
			tg::Either::Left(s) => s.create_secret(arg).left_future(),
			tg::Either::Right(s) => s.create_secret(arg).right_future(),
		}
	}

	fn try_get_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::get::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_get_secret(secret, arg).left_future(),
			tg::Either::Right(s) => s.try_get_secret(secret, arg).right_future(),
		}
	}

	fn try_read_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::read::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_read_secret(secret, arg).left_future(),
			tg::Either::Right(s) => s.try_read_secret(secret, arg).right_future(),
		}
	}

	fn try_write_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::write::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_write_secret(secret, arg).left_future(),
			tg::Either::Right(s) => s.try_write_secret(secret, arg).right_future(),
		}
	}

	fn try_delete_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		match self {
			tg::Either::Left(s) => s.try_delete_secret(secret, arg).left_future(),
			tg::Either::Right(s) => s.try_delete_secret(secret, arg).right_future(),
		}
	}
}
