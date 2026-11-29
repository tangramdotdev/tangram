use {super::Instance, crate::prelude::*, futures::future::BoxFuture};

impl tg::instance::Secret for Instance {
	fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> impl Future<Output = tg::Result<tg::secret::create::Output>> {
		self.0.create_secret(arg)
	}

	fn try_get_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::get::Output>>> {
		// SAFETY: The erased future borrows the instance and secret for the returned future's lifetime.
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_get_secret(secret, arg)) }
	}

	fn try_read_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::read::Output>>> {
		// SAFETY: The erased future borrows the instance and secret for the returned future's lifetime.
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_read_secret(secret, arg)) }
	}

	fn try_write_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::write::Output>>> {
		// SAFETY: The erased future borrows the instance and secret for the returned future's lifetime.
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_write_secret(secret, arg)) }
	}

	fn try_delete_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		// SAFETY: The erased future borrows the instance and secret for the returned future's lifetime.
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_delete_secret(secret, arg)) }
	}
}
