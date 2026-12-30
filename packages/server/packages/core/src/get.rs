use {
	crate::Session,
	futures::{future::BoxFuture, stream::BoxStream},
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

/// The get component.
pub trait Component: crate::Component {
	fn ancestors<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::Id,
		arg: tg::ancestors::Arg,
	) -> BoxFuture<'a, tg::Result<tg::ancestors::Output>>;

	fn try_get<'a>(
		&'a self,
		session: &'a Session,
		reference: &'a tg::Reference,
		arg: tg::get::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::get::Output>>>>>,
	>;

	fn try_resolve<'a>(
		&'a self,
		session: &'a Session,
		reference: &'a tg::Reference,
		arg: tg::resolve::Arg,
	) -> BoxFuture<
		'a,
		tg::Result<
			BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>,
		>,
	>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn match_tags_for_resolve<'a>(
		&'a self,
		session: &'a Session,
		pattern: &'a tg::specifier::Pattern,
		location: Option<&'a tg::location::Arg>,
		cached: bool,
		length: Option<u64>,
		time_to_live: tg::response::TimeToLive,
	) -> BoxFuture<'a, tg::Result<tg::match_::Output>>;

	fn try_resolve_with_selector<'a>(
		&'a self,
		session: &'a Session,
		selector: &'a tg::Selector<tg::Id>,
		location: Option<&'a tg::location::Arg>,
		cached: bool,
		time_to_live: tg::response::TimeToLive,
	) -> BoxFuture<'a, tg::Result<Option<tg::resolve::Output>>>;
}
