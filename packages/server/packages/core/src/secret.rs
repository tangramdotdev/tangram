use {
	crate::Session, futures::future::BoxFuture, tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

/// The secret component.
pub trait Component: crate::component::Lifecycle {
	fn create_secret<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::secret::create::Arg,
	) -> BoxFuture<'a, tg::Result<tg::secret::create::Output>>;

	fn try_get_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::get::Output>>>;

	fn try_read_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::read::Output>>>;

	fn try_write_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::write::Output>>>;

	fn try_delete_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;
}
