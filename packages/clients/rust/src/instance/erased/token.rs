use {
	crate::prelude::*,
	futures::{future::BoxFuture, prelude::*},
};

pub trait Token: Send + Sync + 'static {
	fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> BoxFuture<'_, tg::Result<tg::token::create::Output>>;

	fn try_delete_token<'a>(
		&'a self,
		token: &'a tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn try_get_token<'a>(
		&'a self,
		token: &'a tg::token::Id,
		arg: tg::token::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::token::get::Output>>>;

	fn list_tokens(
		&self,
		arg: tg::token::list::Arg,
	) -> BoxFuture<'_, tg::Result<tg::token::list::Output>>;
}

impl<T> Token for T
where
	T: tg::instance::Token,
{
	fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> BoxFuture<'_, tg::Result<tg::token::create::Output>> {
		self.create_token(arg).boxed()
	}

	fn try_delete_token<'a>(
		&'a self,
		token: &'a tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_delete_token(token, arg).boxed()
	}

	fn try_get_token<'a>(
		&'a self,
		token: &'a tg::token::Id,
		arg: tg::token::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::token::get::Output>>> {
		self.try_get_token(token, arg).boxed()
	}

	fn list_tokens(
		&self,
		arg: tg::token::list::Arg,
	) -> BoxFuture<'_, tg::Result<tg::token::list::Output>> {
		self.list_tokens(arg).boxed()
	}
}
