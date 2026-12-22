use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

#[derive(Clone)]
enum Selector {
	Hash(String),
	Id(tg::token::Id),
}

impl Component {
	pub(crate) async fn try_delete_token(
		&self,
		session: &Session,
		token: &tg::token::Id,
		mut arg: tg::token::delete::Arg,
	) -> tg::Result<Option<()>> {
		let location = session.default_location(arg.location.as_ref()).await?;
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				let client = session.get_region_session(&region).await?;
				arg.location = Some(tg::Location::Local(tg::location::Local::default()).into());
				client.try_delete_token(token, arg).await
			},
			tg::Location::Local(_) => {
				arg.location = Some(tg::Location::Local(tg::location::Local::default()).into());
				self.try_delete_token_local(session, token, arg).await
			},
			tg::Location::Remote(remote) => {
				let client = session
					.server
					.components
					.remote
					.get_remote_session(session, &remote.name)
					.await?;
				arg.location = Some(
					tg::Location::Local(tg::location::Local {
						region: remote.region,
					})
					.into(),
				);
				client.try_delete_token(token, arg).await
			},
		}
	}

	async fn try_delete_token_local(
		&self,
		session: &Session,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> tg::Result<Option<()>> {
		if !session.server.is_primary_region() {
			return self
				.try_delete_token_primary_region(session, token, arg)
				.await;
		}
		let Some(output) = self.try_get_token_local(session, token).await? else {
			return Ok(None);
		};
		let selector = Selector::Id(token.clone());
		Self::try_revoke_token(session, selector, &output.data.principal).await
	}

	async fn try_delete_token_primary_region(
		&self,
		session: &Session,
		token: &tg::token::Id,
		arg: tg::token::delete::Arg,
	) -> tg::Result<Option<()>> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		let output = client.try_delete_token(token, arg).await.map_err(|error| {
			tg::error!(!error, "failed to delete the token in the primary region")
		})?;

		Ok(output)
	}

	pub(crate) async fn revoke_session_token(&self, session: &Session) -> tg::Result<()> {
		let principal = &session.context.principal;
		if !matches!(principal, tg::Principal::User(_)) {
			return Err(tg::error!("not logged in"));
		}
		let token = session
			.context
			.token
			.as_deref()
			.ok_or_else(|| tg::error!("missing the session token"))?;
		let tg::token::String::Secret(secret) = token.parse()? else {
			return Err(tg::error!("expected a token secret"));
		};
		let selector = Selector::Hash(secret.hash().to_string());
		Self::try_revoke_token(session, selector, principal)
			.await?
			.ok_or_else(|| tg::error!("invalid session"))?;
		Ok(())
	}

	async fn try_revoke_token(
		session: &Session,
		selector: Selector,
		principal: &tg::Principal,
	) -> tg::Result<Option<()>> {
		let deleted = session
			.server
			.database
			.run(|transaction| {
				let selector = selector.clone();
				let principal = principal.clone();
				async move {
					Self::try_revoke_token_with_transaction(transaction, &selector, &principal)
						.await
				}
				.boxed()
			})
			.await?;

		let Some(hash) = deleted else {
			return Ok(None);
		};
		session
			.server
			.components
			.authentication
			.invalidate_authentication(
				&session.server,
				tangram_server_core::authentication::cache::Invalidation::Token(hash),
			)
			.await;

		Ok(Some(()))
	}

	async fn try_revoke_token_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		selector: &Selector,
		principal: &tg::Principal,
	) -> tg::Result<
		ControlFlow<
			Option<tangram_server_core::authentication::cache::Hash>,
			tangram_server_core::database::Error,
		>,
	> {
		let (column, value) = match selector {
			Selector::Hash(hash) => ("hash", hash.clone()),
			Selector::Id(id) => ("id", id.to_string()),
		};
		let p = transaction.p();
		let statement = formatdoc!(
			r"
				delete from tokens
				where {column} = {p}1 and principal = {p}2 returning hash;
			"
		);
		let result = transaction
			.query_optional_value_into::<String>(
				statement.into(),
				db::params![value, principal.to_string()],
			)
			.await;
		let hash = tangram_server_core::database::retry!(result, "failed to execute the statement");

		Ok(ControlFlow::Break(hash))
	}

	pub(crate) async fn try_delete_token_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		token: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let token = token
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the token ID"))?;
		let output = self.try_delete_token(session, &token, arg).await?;
		let response = if output.is_some() {
			http::Response::builder().empty().unwrap().boxed_body()
		} else {
			http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body()
		};

		Ok(response)
	}
}
