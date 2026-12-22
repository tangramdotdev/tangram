use {crate::prelude::*, futures::FutureExt as _};

impl<L, R> tg::instance::Token for tg::Either<L, R>
where
	L: tg::instance::Token,
	R: tg::instance::Token,
{
	fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> impl Future<Output = tg::Result<tg::token::create::Output>> {
		match self {
			tg::Either::Left(s) => s.create_token(arg).left_future(),
			tg::Either::Right(s) => s.create_token(arg).right_future(),
		}
	}

	fn try_delete_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> {
		match self {
			tg::Either::Left(s) => s.try_delete_token(token, arg).left_future(),
			tg::Either::Right(s) => s.try_delete_token(token, arg).right_future(),
		}
	}

	fn try_get_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::token::get::Output>>> {
		match self {
			tg::Either::Left(s) => s.try_get_token(token, arg).left_future(),
			tg::Either::Right(s) => s.try_get_token(token, arg).right_future(),
		}
	}

	fn list_tokens(
		&self,
		arg: tg::token::list::Arg,
	) -> impl Future<Output = tg::Result<tg::token::list::Output>> {
		match self {
			tg::Either::Left(s) => s.list_tokens(arg).left_future(),
			tg::Either::Right(s) => s.list_tokens(arg).right_future(),
		}
	}
}
