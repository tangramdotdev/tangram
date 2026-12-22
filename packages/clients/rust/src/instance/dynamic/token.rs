use {super::Instance, crate::prelude::*, futures::future::BoxFuture};

impl tg::instance::Token for Instance {
	fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> impl Future<Output = tg::Result<tg::token::create::Output>> {
		self.0.create_token(arg)
	}

	fn try_delete_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_delete_token(token, arg)) }
	}

	fn try_get_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::token::get::Output>>> {
		unsafe { std::mem::transmute::<_, BoxFuture<'_, _>>(self.0.try_get_token(token, arg)) }
	}

	fn list_tokens(
		&self,
		arg: tg::token::list::Arg,
	) -> impl Future<Output = tg::Result<tg::token::list::Output>> {
		self.0.list_tokens(arg)
	}
}
