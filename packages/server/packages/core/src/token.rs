use {
	crate::Session, futures::future::BoxFuture, std::ops::ControlFlow, tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

/// The token component.
pub trait Component: crate::Component {
	fn create_token<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::token::create::Arg,
	) -> BoxFuture<'a, tg::Result<tg::token::create::Output>>;

	fn create_token_with_transaction<'a>(
		&'a self,
		transaction: &'a crate::database::Transaction<'_>,
		created_at: i64,
		principal: tg::Principal,
	) -> BoxFuture<'a, tg::Result<ControlFlow<tg::token::create::Output, crate::database::Error>>>;

	fn try_delete_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn revoke_session_token<'a>(&'a self, session: &'a Session) -> BoxFuture<'a, tg::Result<()>>;

	fn try_get_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::token::Id,
		arg: tg::token::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::token::get::Output>>>;

	fn list_tokens<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::token::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::token::list::Output>>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;
}
