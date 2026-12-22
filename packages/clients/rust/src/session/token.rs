use crate::prelude::*;

impl tg::instance::Token for tg::Session {
	fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> impl Future<Output = tg::Result<tg::token::create::Output>> {
		self.create_token(arg)
	}

	fn try_delete_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		self.try_delete_token(token, arg)
	}

	fn try_get_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::token::get::Output>>> {
		self.try_get_token(token, arg)
	}

	fn list_tokens(
		&self,
		arg: tg::token::list::Arg,
	) -> impl Future<Output = tg::Result<tg::token::list::Output>> {
		self.list_tokens(arg)
	}
}
