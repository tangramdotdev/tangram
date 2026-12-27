use {
	crate::Session,
	futures::{future::BoxFuture, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

pub use tangram_server_read_core::{File, Loader, Object, ReadFuture, Reader};

/// The read component.
pub trait Component: crate::Component {
	fn reader<'a>(
		&'a self,
		session: &'a Session,
		blob: tg::Blob,
	) -> BoxFuture<'a, tg::Result<Reader>>;

	fn reader_sync(&self, session: &Session, blob: tg::Blob) -> tg::Result<Reader>;

	fn try_read_stream<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::read::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<Option<BoxStream<'static, tg::Result<ControlFlow<tg::read::Event, tg::Error>>>>>,
	>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;
}
