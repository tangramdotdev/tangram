use {crate::Session, tangram_client::prelude::*};

impl tg::instance::Token for Session {
	async fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> tg::Result<tg::token::create::Output> {
		self.server.components.token.create_token(self, arg).await
	}

	async fn try_delete_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> tg::Result<Option<()>> {
		self.server
			.components
			.token
			.try_delete_token(self, token, arg)
			.await
	}

	async fn try_get_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::get::Arg,
	) -> tg::Result<Option<tg::token::get::Output>> {
		self.server
			.components
			.token
			.try_get_token(self, token, arg)
			.await
	}

	async fn list_tokens(&self, arg: tg::token::list::Arg) -> tg::Result<tg::token::list::Output> {
		self.server.components.token.list_tokens(self, arg).await
	}
}
