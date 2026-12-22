use {
	crate::Session, futures::future::BoxFuture, tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

/// The token component.
pub trait Component: crate::Component {
	fn create_token<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::token::create::Arg,
	) -> BoxFuture<'a, tg::Result<tg::token::create::Output>>;

	fn try_delete_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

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
