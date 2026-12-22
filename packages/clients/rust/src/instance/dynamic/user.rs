use {super::Instance, crate::prelude::*, futures::future::BoxFuture};

impl tg::instance::User for Instance {
	fn create_login(
		&self,
		arg: tg::user::login::create::Arg,
	) -> impl Future<Output = tg::Result<tg::user::login::create::Output>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.create_login(arg)) }
	}

	fn logout(&self, arg: tg::user::logout::Arg) -> impl Future<Output = tg::Result<()>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.logout(arg)) }
	}

	fn try_get_user(
		&self,
		user: &tg::user::Selector,
		arg: tg::user::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::user::get::Output>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_get_user(user, arg)) }
	}

	fn try_get_user_usage(
		&self,
		user: Option<&tg::user::Selector>,
		arg: tg::usage::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::usage::Output>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_get_user_usage(user, arg)) }
	}

	fn manage_user_billing(
		&self,
		arg: tg::user::billing::manage::Arg,
	) -> impl Future<Output = tg::Result<tg::user::billing::manage::Output>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.manage_user_billing(arg)) }
	}

	fn wait_login(
		&self,
		arg: tg::user::login::wait::Arg,
	) -> impl Future<Output = tg::Result<tg::user::login::wait::Output>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.wait_login(arg)) }
	}
}
