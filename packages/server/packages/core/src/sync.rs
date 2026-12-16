use {
	crate::Session,
	futures::{future::BoxFuture, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

/// The sync component.
pub trait Component: crate::Component {
	fn sync_roots<'a>(
		&'a self,
		session: &'a Session,
		roots: Roots,
	) -> BoxFuture<'a, tg::Result<()>>;
	fn sync<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::sync::Header,
					BoxStream<'static, tg::Result<tg::sync::Message>>,
				),
				tg::Error,
			>,
		>,
	>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn prepare_sync<'a>(
		&'a self,
		session: &'a Session,
		sync: Option<tg::Referent<tg::sync::Id>>,
	) -> BoxFuture<'a, tg::Result<tg::Referent<tg::sync::Id>>>;

	fn refresh_sync<'a>(
		&'a self,
		session: &'a Session,
		id: tg::sync::Id,
	) -> tg::Result<tg::Referent<tg::sync::Id>>;

	fn request_sync_verification<'a>(
		&'a self,
		sync: &'a tg::sync::Id,
		arg: tg::sync::service::VerifyArg,
		ack: &'a tokio::sync::Notify,
	) -> BoxFuture<'a, tg::Result<Option<tg::sync::service::Output>>>;

	fn sync_inner<'a>(
		&'a self,
		session: &'a Session,
		arg: InnerArg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<
				(
					tg::sync::Header,
					BoxStream<'static, tg::Result<tg::sync::Message>>,
				),
				tg::Error,
			>,
		>,
	>;
}

#[derive(Default)]
pub struct InnerArg {
	pub arg: tg::sync::Arg,
	pub authenticated_region: bool,
	pub process: bool,
	pub trust: bool,
}

pub struct Submission {
	pub completion: tokio::sync::oneshot::Sender<tg::Result<()>>,
	pub root: Root,
}

pub struct Root {
	pub availability: tg::object::Availability,
	pub kind: Option<tg::sync::PushKind>,
	pub node: tg::Referent<tg::object::Id>,
	pub principal: tg::Principal,
	pub priority: tg::sync::Priority,
	pub public: bool,
}

pub enum Direction {
	Pull,
	Push(tg::runner::Id),
}

pub struct Roots {
	pub direction: Direction,
	pub location: tg::Location,
	pub submissions: tokio::sync::mpsc::Receiver<Submission>,
}
