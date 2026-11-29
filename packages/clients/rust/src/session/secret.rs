use crate::prelude::*;

impl tg::instance::Secret for tg::Session {
	fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> impl Future<Output = tg::Result<tg::secret::create::Output>> {
		self.create_secret(arg)
	}

	fn try_get_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::get::Output>>> {
		self.try_get_secret(secret, arg)
	}

	fn try_read_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::read::Output>>> {
		self.try_read_secret(secret, arg)
	}

	fn try_write_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::write::Output>>> {
		self.try_write_secret(secret, arg)
	}

	fn try_delete_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_delete_secret(secret, arg)
	}
}
