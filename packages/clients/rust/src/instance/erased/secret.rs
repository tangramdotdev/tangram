use {
	crate::prelude::*,
	futures::{future::BoxFuture, prelude::*},
};

pub trait Secret: Send + Sync + 'static {
	fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> BoxFuture<'_, tg::Result<tg::secret::create::Output>>;

	fn try_get_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::get::Output>>>;

	fn try_read_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::read::Output>>>;

	fn try_write_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::write::Output>>>;

	fn try_delete_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;
}

impl<T> Secret for T
where
	T: tg::instance::Secret,
{
	fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> BoxFuture<'_, tg::Result<tg::secret::create::Output>> {
		self.create_secret(arg).boxed()
	}

	fn try_get_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::get::Output>>> {
		self.try_get_secret(secret, arg).boxed()
	}

	fn try_read_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::read::Output>>> {
		self.try_read_secret(secret, arg).boxed()
	}

	fn try_write_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::write::Output>>> {
		self.try_write_secret(secret, arg).boxed()
	}

	fn try_delete_secret<'a>(
		&'a self,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_delete_secret(secret, arg).boxed()
	}
}
