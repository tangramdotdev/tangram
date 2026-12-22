use {
	futures::{FutureExt as _, future::BoxFuture},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
	tangram_server_core::Session,
};

mod create;
mod delete;
mod get;
mod list;

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	async fn token_principal(
		session: &Session,
		principal: Option<tg::Principal>,
	) -> tg::Result<tg::Principal> {
		let principal = principal.unwrap_or_else(|| session.context.principal.clone());
		if !Self::can_manage_tokens(session, &principal).await? {
			return Err(tg::error!(
				unauthorized,
				"cannot manage tokens for the principal"
			));
		}
		Ok(principal)
	}

	async fn can_manage_tokens(session: &Session, principal: &tg::Principal) -> tg::Result<bool> {
		match principal {
			tg::Principal::Runner(id) => {
				let runner = &session.server.components.runner;
				let Some(data) = runner.try_get_runner_data(session, id).await? else {
					return Ok(false);
				};
				let owner = data.owner.as_ref().and_then(tg::Principal::to_id);
				runner
					.is_runner_owner_authorized(session, owner.as_ref())
					.await
			},
			tg::Principal::User(_) => Ok(principal == &session.context.principal),
			_ => Ok(false),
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
			(http::Method::POST, ["tokens"]) => self.create_token_request(session, request).await,
			(http::Method::GET, ["tokens"]) => self.list_tokens_request(session, request).await,
			(http::Method::DELETE, ["tokens", token]) => {
				self.try_delete_token_request(session, request, token).await
			},
			(http::Method::GET, ["tokens", token]) => {
				self.try_get_token_request(session, request, token).await
			},
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::token::Component for Component {
	fn create_token<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::token::create::Arg,
	) -> BoxFuture<'a, tg::Result<tg::token::create::Output>> {
		self.create_token(session, arg).boxed()
	}

	fn create_token_with_transaction<'a>(
		&'a self,
		transaction: &'a tangram_server_core::database::Transaction<'_>,
		created_at: i64,
		principal: tg::Principal,
	) -> BoxFuture<
		'a,
		tg::Result<ControlFlow<tg::token::create::Output, tangram_server_core::database::Error>>,
	> {
		Self::create_token_with_transaction(transaction, created_at, principal).boxed()
	}

	fn try_delete_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_delete_token(session, token, arg).boxed()
	}

	fn revoke_session_token<'a>(&'a self, session: &'a Session) -> BoxFuture<'a, tg::Result<()>> {
		self.revoke_session_token(session).boxed()
	}

	fn try_get_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::token::Id,
		arg: tg::token::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::token::get::Output>>> {
		self.try_get_token(session, token, arg).boxed()
	}

	fn list_tokens<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::token::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::token::list::Output>> {
		self.list_tokens(session, arg).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}
}
