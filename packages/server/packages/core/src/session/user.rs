use {crate::Session, tangram_client::prelude::*};

impl tg::instance::User for Session {
	async fn create_login(
		&self,
		arg: tg::user::login::create::Arg,
	) -> tg::Result<tg::user::login::create::Output> {
		self.server.components.user.create_login(self, arg).await
	}

	async fn logout(&self, arg: tg::user::logout::Arg) -> tg::Result<()> {
		self.server.components.user.logout(self, arg).await
	}

	async fn try_get_user(
		&self,
		user: &tg::user::Selector,
		arg: tg::user::get::Arg,
	) -> tg::Result<Option<tg::user::get::Output>> {
		self.server
			.components
			.user
			.try_get_user(self, user, arg)
			.await
	}

	async fn try_get_user_usage(
		&self,
		user: Option<&tg::user::Selector>,
		arg: tg::usage::Arg,
	) -> tg::Result<Option<tg::usage::Output>> {
		self.server
			.components
			.user
			.try_get_user_usage(self, user, arg)
			.await
	}

	async fn manage_user_billing(
		&self,
		arg: tg::user::billing::manage::Arg,
	) -> tg::Result<tg::user::billing::manage::Output> {
		self.server
			.components
			.user
			.manage_user_billing(self, arg)
			.await
	}

	async fn wait_login(
		&self,
		arg: tg::user::login::wait::Arg,
	) -> tg::Result<tg::user::login::wait::Output> {
		self.server.components.user.wait_login(self, arg).await
	}
}
