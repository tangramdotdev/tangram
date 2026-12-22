use crate::prelude::*;

pub trait Token: Clone + Unpin + Send + Sync + 'static {
	fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> impl Future<Output = tg::Result<tg::token::create::Output>> + Send;

	fn try_delete_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> impl Future<Output = tg::Result<Option<()>>> + Send;

	fn try_get_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::token::get::Output>>> + Send;

	/// Collect all pages, using the limit as the page size and the cursor as the starting point.
	fn list_all_tokens(
		&self,
		mut arg: tg::token::list::Arg,
	) -> impl Future<Output = tg::Result<tg::token::list::Output>> + Send {
		async move {
			let mut output = self.list_tokens(arg.clone()).await?;
			while let Some(cursor) = output.cursor.take() {
				arg.cursor = Some(cursor);
				let page = self.list_tokens(arg.clone()).await?;
				output.items.extend(page.items);
				output.cursor = page.cursor;
			}
			Ok(output)
		}
	}

	fn list_tokens(
		&self,
		arg: tg::token::list::Arg,
	) -> impl Future<Output = tg::Result<tg::token::list::Output>> + Send;
}

impl tg::instance::Token for tg::Client {
	async fn create_token(
		&self,
		arg: tg::token::create::Arg,
	) -> tg::Result<tg::token::create::Output> {
		self.session(&self.context).create_token(arg).await
	}

	async fn try_delete_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> tg::Result<Option<()>> {
		self.session(&self.context)
			.try_delete_token(token, arg)
			.await
	}

	async fn try_get_token(
		&self,
		token: &tg::token::Id,
		arg: tg::token::get::Arg,
	) -> tg::Result<Option<tg::token::get::Output>> {
		self.session(&self.context).try_get_token(token, arg).await
	}

	async fn list_tokens(&self, arg: tg::token::list::Arg) -> tg::Result<tg::token::list::Output> {
		self.session(&self.context).list_tokens(arg).await
	}
}
