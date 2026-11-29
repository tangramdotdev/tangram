use crate::prelude::*;

pub trait Secret: Clone + Unpin + Send + Sync + 'static {
	fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> impl Future<Output = tg::Result<tg::secret::create::Output>> + Send;

	fn try_get_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::get::Output>>> + Send;

	fn try_read_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::read::Output>>> + Send;

	fn try_write_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::secret::write::Output>>> + Send;

	fn try_delete_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;
}

impl tg::instance::Secret for tg::Client {
	async fn create_secret(
		&self,
		arg: tg::secret::create::Arg,
	) -> tg::Result<tg::secret::create::Output> {
		self.session(&self.context).create_secret(arg).await
	}

	async fn try_get_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> tg::Result<Option<tg::secret::get::Output>> {
		self.session(&self.context)
			.try_get_secret(secret, arg)
			.await
	}

	async fn try_read_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> tg::Result<Option<tg::secret::read::Output>> {
		self.session(&self.context)
			.try_read_secret(secret, arg)
			.await
	}

	async fn try_write_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		self.session(&self.context)
			.try_write_secret(secret, arg)
			.await
	}

	async fn try_delete_secret(
		&self,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_delete_secret(secret, arg)
			.await
	}
}
