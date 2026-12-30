use {
	crate::Session,
	futures::future::BoxFuture,
	tangram_client::prelude::*,
	tangram_server_response_core::{Request, Response},
};

pub trait Component: crate::Component {
	fn try_get_response<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
		request: &'a Request,
		time_to_live: tg::response::TimeToLive,
	) -> BoxFuture<'a, tg::Result<Option<Response>>>;

	fn put_response<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
		request: &'a Request,
		response: &'a Response,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn invalidate_responses<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
	) -> BoxFuture<'a, ()>;

	fn delete_responses<'a>(
		&'a self,
		session: &'a Session,
		location: Option<tg::Location>,
	) -> BoxFuture<'a, tg::Result<u64>>;
}
