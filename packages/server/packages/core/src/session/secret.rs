use {crate::Session, tangram_client::prelude::*};

impl tg::instance::Secret for Session {
	async fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> tg::Result<tg::secret::create::Output> {
		self.server.components.secret.create_secret(self, arg).await
	}

	async fn try_get_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> tg::Result<Option<tg::secret::get::Output>> {
		self.server
			.components
			.secret
			.try_get_secret(self, secret, arg)
			.await
	}

	async fn try_read_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> tg::Result<Option<tg::secret::read::Output>> {
		self.server
			.components
			.secret
			.try_read_secret(self, secret, arg)
			.await
	}

	async fn try_write_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		self.server
			.components
			.secret
			.try_write_secret(self, secret, arg)
			.await
	}

	async fn try_delete_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> tg::Result<Option<()>> {
		self.server
			.components
			.secret
			.try_delete_secret(self, secret, arg)
			.await
	}
}
