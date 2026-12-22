use crate::prelude::*;

pub trait User: Clone + Unpin + Send + Sync + 'static {
	fn create_login(
		&self,
		arg: tg::user::login::create::Arg,
	) -> impl Future<Output = tg::Result<tg::user::login::create::Output>> + Send;

	fn logout(&self, arg: tg::user::logout::Arg) -> impl Future<Output = tg::Result<()>> + Send;

	fn try_get_user(
		&self,
		user: &tg::user::Selector,
		arg: tg::user::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::user::get::Output>>> + Send;

	fn try_get_user_usage(
		&self,
		user: Option<&tg::user::Selector>,
		arg: tg::usage::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::usage::Output>>> + Send;

	fn manage_user_billing(
		&self,
		arg: tg::user::billing::manage::Arg,
	) -> impl Future<Output = tg::Result<tg::user::billing::manage::Output>> + Send;

	fn wait_login(
		&self,
		arg: tg::user::login::wait::Arg,
	) -> impl Future<Output = tg::Result<tg::user::login::wait::Output>> + Send;
}

impl tg::instance::User for tg::Client {
	async fn create_login(
		&self,
		arg: tg::user::login::create::Arg,
	) -> tg::Result<tg::user::login::create::Output> {
		self.session(&self.context).create_login(arg).await
	}

	async fn logout(&self, arg: tg::user::logout::Arg) -> tg::Result<()> {
		self.session(&self.context).logout(arg).await
	}

	async fn try_get_user(
		&self,
		user: &tg::user::Selector,
		arg: tg::user::get::Arg,
	) -> tg::Result<Option<tg::user::get::Output>> {
		self.session(&self.context).try_get_user(user, arg).await
	}

	async fn try_get_user_usage(
		&self,
		user: Option<&tg::user::Selector>,
		arg: tg::usage::Arg,
	) -> tg::Result<Option<tg::usage::Output>> {
		self.session(&self.context)
			.try_get_user_usage(user, arg)
			.await
	}

	async fn manage_user_billing(
		&self,
		arg: tg::user::billing::manage::Arg,
	) -> tg::Result<tg::user::billing::manage::Output> {
		self.session(&self.context).manage_user_billing(arg).await
	}

	async fn wait_login(
		&self,
		arg: tg::user::login::wait::Arg,
	) -> tg::Result<tg::user::login::wait::Output> {
		self.session(&self.context).wait_login(arg).await
	}
}
