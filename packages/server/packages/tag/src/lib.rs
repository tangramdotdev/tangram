use {
	futures::{FutureExt as _, future::BoxFuture},
	std::ops::ControlFlow,
	tangram_client as tg,
	tangram_http::body::Boxed as BoxBody,
	tangram_server_core::Session,
};

mod permissions;

pub mod batch;
pub mod delete;
pub mod get;
pub mod pull;
pub mod put;

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub(crate) fn tag_target_to_string(target: &tg::tag::data::Target) -> String {
		match target {
			tg::tag::data::Target::Object(id) => id.to_string(),
			tg::tag::data::Target::Process(id) => id.to_string(),
		}
	}

	pub(crate) async fn request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		match (method, path_components.as_slice()) {
			(http::Method::POST, ["tags", "batch"]) => {
				self.post_tag_batch_request(session, request).await
			},
			(http::Method::GET, ["tags", path @ ..]) => {
				self.try_get_tag_request(session, request, path).await
			},
			(http::Method::PUT, ["tags"]) => self.put_tag_request(session, request).await,
			(http::Method::DELETE, ["tags"]) => self.delete_tags_request(session, request).await,
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::tag::Component for Component {
	fn cache_tag_target_permissions<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		id: &'a tg::tag::Id,
		target: &'a tg::Id,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.cache_tag_target_permissions(session, id, target)
			.boxed()
	}

	fn delete_tags<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: tg::tag::delete::Arg,
	) -> BoxFuture<'a, tg::Result<tg::tag::delete::Output>> {
		self.delete_tags(session, arg).boxed()
	}

	fn pull_tag<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		pattern: tg::specifier::Pattern,
		location: Option<tg::location::Arg>,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.pull_tag(session, pattern, location).boxed()
	}

	fn read_indexed_tag_targets<'a>(
		&'a self,
		session: &'a Session,
		targets: &'a mut [tangram_server_core::tag::Target],
	) -> BoxFuture<'a, tg::Result<()>> {
		self.read_tag_targets(session, targets, permissions::SnapshotSource::Index)
			.boxed()
	}

	fn try_get_tag_local<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		id: &'a tg::tag::Id,
	) -> BoxFuture<'a, tg::Result<Option<tg::tag::get::Output>>> {
		self.try_get_tag_local(session, id).boxed()
	}

	fn try_get_tag_at_location<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		id: &'a tg::tag::Id,
		arg: tg::tag::get::Arg,
		location: tg::Location,
	) -> BoxFuture<'a, tg::Result<Option<tg::tag::get::Output>>> {
		self.try_get_tag_at_location(session, id, arg, location)
			.boxed()
	}

	fn put_tag<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: tg::tag::put::Arg,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.put_tag(session, arg).boxed()
	}

	fn post_tag_batch<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: tg::tag::batch::Arg,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.post_tag_batch(session, arg).boxed()
	}

	fn try_get_tag<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		tag: &'a tg::tag::Selector,
		arg: tg::tag::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::tag::get::Output>>> {
		self.try_get_tag(session, tag, arg).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}

	fn try_get_tag_data_with_transaction<'a>(
		&'a self,
		transaction: &'a tangram_server_core::database::Transaction<'_>,
		id: &'a tg::tag::Id,
	) -> BoxFuture<
		'a,
		tg::Result<ControlFlow<Option<tg::tag::Data>, tangram_server_core::database::Error>>,
	> {
		Self::try_get_tag_data_with_transaction(transaction, id).boxed()
	}

	fn get_tag_data_with_transaction<'a>(
		&'a self,
		transaction: &'a tangram_server_core::database::Transaction<'_>,
		id: &'a tg::tag::Id,
	) -> BoxFuture<'a, tg::Result<ControlFlow<tg::tag::Data, tangram_server_core::database::Error>>>
	{
		Self::get_tag_data_with_transaction(transaction, id).boxed()
	}
}
