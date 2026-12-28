use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	oauth2::TokenResponse as _,
	std::{borrow::Cow, collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::{body::Boxed as BoxBody, response::Ext as _, response::builder::Ext as _},
	tangram_server_core::{Session, config::Github},
};

struct ClaimedGithubLogin {
	claimed: bool,
	code: String,
	pkce_verifier: Option<String>,
}

#[derive(Clone)]
struct GithubIdentity {
	access_token: String,
	avatar_url: String,
	email: Option<String>,
	expires_at: Option<i64>,
	github_user_id: String,
	html_url: String,
	login: String,
	name: Option<String>,
	refresh_token: Option<String>,
	refresh_token_expires_at: Option<i64>,
	scope: String,
	token_type: String,
	user: tg::user::Id,
}

impl Component {
	pub(crate) async fn oauth_github_authorize_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		if !session.server.is_primary_region() {
			return session.forward_request_to_primary_region(request).await;
		}
		session.verify_request_with_network_access()?;

		// Get the GitHub config.
		let github = Self::github_config(session)?;

		// Get the query params.
		let query = parse_query(request.uri().query().unwrap_or(""))
			.map_err(|error| tg::error!(argument, !error, "failed to parse the query"))?;
		let code = required_form_value(&query, "code")
			.map_err(|error| {
				tg::error!(argument, !error, "failed to parse the code query parameter")
			})?
			.to_owned();

		// Create the state and PKCE challenge.
		let state = crate::login::create_state();
		let (pkce_challenge, pkce_verifier) = oauth2::PkceCodeChallenge::new_random_sha256();
		let now = session.server.clock.unix_timestamp();

		// Update the login.
		session
			.server
			.database
			.run(|transaction| {
				let code = code.clone();
				let pkce_verifier = pkce_verifier.secret().clone();
				let state = state.clone();
				async move {
					Self::oauth_github_authorize_with_transaction(
						transaction,
						&code,
						&state,
						&pkce_verifier,
						now,
					)
					.await
				}
				.boxed()
			})
			.await?;

		// Create the authorization URL.
		let client = github_client(github)?;
		let (url, _) = client
			.authorize_url(|| oauth2::CsrfToken::new(state))
			.set_pkce_challenge(pkce_challenge)
			.url();

		// Create the response.
		let response = http::Response::builder()
			.status(http::StatusCode::FOUND)
			.header(http::header::LOCATION, url.to_string())
			.empty()
			.unwrap()
			.boxed_body();

		Ok(response)
	}

	async fn oauth_github_authorize_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		code: &str,
		state: &str,
		pkce_verifier: &str,
		now: i64,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			expires_at: i64,
			provider: String,
			status: String,
		}

		let p = transaction.p();
		let statement = formatdoc!(
			"
				select expires_at, provider, status
				from logins
				where code = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![code])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement")
			.ok_or_else(|| tg::error!("invalid login code"))?;
		if row.provider != "github" {
			return Err(tg::error!("invalid login provider"));
		}
		if row.status != "started" {
			return Err(tg::error!("the login has not started"));
		}
		if now >= row.expires_at {
			return Err(tg::error!("the login has expired"));
		}
		let statement = formatdoc!(
			"
				update logins
				set state = {p}1, pkce_verifier = {p}2, updated_at = {p}3
				where code = {p}4 and status = 'started';
			"
		);
		let result = transaction
			.execute(
				statement.into(),
				db::params![state, pkce_verifier, now, code],
			)
			.await;
		tangram_server_core::database::retry!(result, "failed to execute the statement");

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn oauth_github_callback_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		if !session.server.is_primary_region() {
			return session.forward_request_to_primary_region(request).await;
		}
		session.verify_request_with_network_access()?;

		// Get the GitHub config.
		let github = Self::github_config(session)?.clone();

		// Get the query params.
		let query = parse_query(request.uri().query().unwrap_or(""))
			.map_err(|error| tg::error!(argument, !error, "failed to parse the query"))?;
		let authorization_code = required_form_value(&query, "code")
			.map_err(|error| {
				tg::error!(argument, !error, "failed to parse the code query parameter")
			})?
			.to_owned();
		let state = required_form_value(&query, "state")
			.map_err(|error| {
				tg::error!(
					argument,
					!error,
					"failed to parse the state query parameter"
				)
			})?
			.to_owned();

		// Claim the login state.
		let ClaimedGithubLogin {
			claimed,
			code,
			pkce_verifier,
		} = self.claim_github_login_state(session, &state).await?;
		if !claimed {
			if self.login_succeeded(session, &code).await? {
				return Self::login_redirect(session, "succeeded", &code, None);
			}
			return Err(tg::error!("the login has not succeeded"));
		}

		// Complete the login.
		if let Err(error) = self
			.complete_github_login_with_code(
				session,
				github,
				authorization_code,
				code.clone(),
				pkce_verifier,
			)
			.await
		{
			self.finish_login_with_error(session, &code, error.to_string())
				.await?;
			return Self::login_redirect(session, "failed", &code, Some(&error.to_string()));
		}

		// Create the response.
		Self::login_redirect(session, "succeeded", &code, None)
	}

	fn github_config(session: &Session) -> tg::Result<&Github> {
		session
			.server
			.config
			.authentication
			.users
			.as_ref()
			.and_then(|authentication| authentication.providers.github.as_ref())
			.ok_or_else(|| tg::error!("the GitHub authentication provider is not configured"))
	}

	fn login_web_url(session: &Session) -> tg::Result<String> {
		session
			.server
			.config
			.authentication
			.users
			.as_ref()
			.and_then(|authentication| authentication.web_url.as_deref())
			.map(|url| url.trim_end_matches('/').to_owned())
			.ok_or_else(|| tg::error!("missing login web URL"))
	}

	fn login_redirect(
		session: &Session,
		status: &str,
		code: &str,
		message: Option<&str>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Create the location.
		let code = tangram_uri::encode_query_value(code);
		let mut location = format!(
			"{}/login/callback?status={status}&login={code}",
			Self::login_web_url(session)?
		);
		if let Some(message) = message {
			let message = tangram_uri::encode_query_value(message);
			location.push_str("&message=");
			location.push_str(&message);
		}

		// Create the response.
		let response = http::Response::builder()
			.status(http::StatusCode::FOUND)
			.header(http::header::LOCATION, location)
			.empty()
			.unwrap()
			.boxed_body();

		Ok(response)
	}

	async fn claim_github_login_state(
		&self,
		session: &Session,
		state: &str,
	) -> tg::Result<ClaimedGithubLogin> {
		// Claim the login state.
		let now = session.server.clock.unix_timestamp();
		let login = session
			.server
			.database
			.run(|transaction| {
				let state = state.to_owned();
				async move {
					Self::claim_github_login_state_with_transaction(transaction, &state, now).await
				}
				.boxed()
			})
			.await?;
		Ok(login)
	}

	async fn claim_github_login_state_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		state: &str,
		now: i64,
	) -> tg::Result<ControlFlow<ClaimedGithubLogin, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			claimed_at: Option<i64>,
			code: String,
			expires_at: i64,
			pkce_verifier: Option<String>,
		}

		let p = transaction.p();
		let statement = formatdoc!(
			"
				select claimed_at, code, expires_at, pkce_verifier
				from logins
				where provider = 'github' and state = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![state])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement")
			.ok_or_else(|| tg::error!("invalid login state"))?;
		if now >= row.expires_at {
			return Err(tg::error!("the login has expired"));
		}
		if row.claimed_at.is_some() {
			let login = ClaimedGithubLogin {
				claimed: false,
				code: row.code,
				pkce_verifier: None,
			};
			return Ok(ControlFlow::Break(login));
		}
		let statement = formatdoc!(
			"
				update logins
				set claimed_at = {p}1, updated_at = {p}1
				where state = {p}2 and provider = 'github' and claimed_at is null;
			"
		);
		let result = transaction
			.execute(statement.into(), db::params![now, state])
			.await;
		let n = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let claimed = n == 1;
		let pkce_verifier = if claimed { row.pkce_verifier } else { None };
		let login = ClaimedGithubLogin {
			claimed,
			code: row.code,
			pkce_verifier,
		};

		Ok(ControlFlow::Break(login))
	}

	async fn login_succeeded(&self, session: &Session, code: &str) -> tg::Result<bool> {
		// Get the login.
		let succeeded = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let code = code.to_owned();
				async move { Self::login_succeeded_with_transaction(transaction, &code).await }
					.boxed()
			})
			.await?;

		Ok(succeeded)
	}

	async fn login_succeeded_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		code: &str,
	) -> tg::Result<ControlFlow<bool, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			error: Option<String>,
			status: String,
			token: Option<String>,
			user: Option<String>,
		}

		let p = transaction.p();
		let statement = formatdoc!(
			r#"
				select error, status, token, "user"
				from logins
				where code = {p}1;
			"#
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![code])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let succeeded = row.is_some_and(|row| {
			row.status == "finished"
				&& row.error.is_none()
				&& row.token.is_some()
				&& row.user.is_some()
		});

		Ok(ControlFlow::Break(succeeded))
	}

	async fn complete_github_login_with_code(
		&self,
		session: &Session,
		github: Github,
		authorization_code: String,
		code: String,
		pkce_verifier: Option<String>,
	) -> tg::Result<()> {
		// Exchange the code.
		let pkce_verifier =
			pkce_verifier.ok_or_else(|| tg::error!("missing login pkce verifier"))?;
		let client = github_client(&github)?;
		let http_client = reqwest::Client::builder()
			.redirect(reqwest::redirect::Policy::none())
			.user_agent(tg::Client::user_agent(env!("CARGO_PKG_VERSION")))
			.build()
			.map_err(|error| tg::error!(!error, "failed to build the HTTP client"))?;
		let token = client
			.exchange_code(oauth2::AuthorizationCode::new(authorization_code))
			.set_pkce_verifier(oauth2::PkceCodeVerifier::new(pkce_verifier))
			.request_async(&move |request: oauth2::HttpRequest| {
				let http_client = http_client.clone();
				async move { send_oauth_request(http_client, request).await }
			})
			.await
			.map_err(|error| match error {
				oauth2::RequestTokenError::ServerResponse(response) => tg::error!(
					error = %response.error(),
					description = ?response.error_description(),
					"failed to exchange the authorization code"
				),
				error => tg::error!(!error, "failed to exchange the authorization code"),
			})?;

		// Get the token data.
		let access_token = token.access_token().secret().to_owned();
		let refresh_token = token.refresh_token().map(|token| token.secret().to_owned());
		let scope = token.scopes().map_or_default(|scopes| {
			scopes
				.iter()
				.map(|scope| scope.as_str().to_owned())
				.collect::<Vec<_>>()
				.join(",")
		});
		let now = session.server.clock.unix_timestamp();
		let expires_at = token
			.expires_in()
			.map(|duration| now + i64::try_from(duration.as_secs()).unwrap_or(i64::MAX));

		// Get the GitHub user.
		let github = octocrab::Octocrab::builder()
			.personal_token(access_token.clone())
			.build()
			.map_err(|error| tg::error!(!error, "failed to build the GitHub client"))?;
		let github_user = github
			.current()
			.user()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the GitHub user"))?;

		// Get the GitHub emails.
		let mut emails = github
			.users("current_user")
			.emails()
			.list()
			.await
			.inspect_err(|error| tracing::warn!(%error, "failed to get the GitHub emails"))
			.map_or_default(|page| {
				page.items
					.into_iter()
					.filter(|email| email.verified)
					.map(|email| email.email)
					.collect::<Vec<_>>()
			});
		if let Some(email) = &github_user.email {
			emails.push(email.clone());
		}
		emails.sort();
		emails.dedup();

		// Finish the login.
		let user = self
			.finish_login(
				session,
				crate::login::FinishLoginArg {
					code,
					default_specifier: github_user.login.parse()?,
					emails,
					identity: Some(crate::login::LoginIdentity {
						provider: "github".to_owned(),
						subject: github_user.id.to_string(),
					}),
				},
			)
			.await?;

		// Upsert the GitHub identity.
		self.upsert_github_identity(
			session,
			GithubIdentity {
				access_token,
				avatar_url: github_user.avatar_url.to_string(),
				email: github_user.email,
				expires_at,
				github_user_id: github_user.id.to_string(),
				html_url: github_user.html_url.to_string(),
				login: github_user.login,
				name: github_user.name,
				refresh_token,
				refresh_token_expires_at: None,
				scope,
				token_type: "Bearer".to_owned(),
				user: user.id,
			},
		)
		.await?;

		Ok(())
	}

	async fn finish_login_with_error(
		&self,
		session: &Session,
		code: &str,
		error: String,
	) -> tg::Result<()> {
		// Fail the login.
		let now = session.server.clock.unix_timestamp();
		session
			.server
			.database
			.run(|transaction| {
				let error = error.clone();
				let code = code.to_owned();
				async move {
					Self::finish_login_with_error_with_transaction(transaction, &code, &error, now)
						.await
				}
				.boxed()
			})
			.await?;
		Ok(())
	}

	async fn finish_login_with_error_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		code: &str,
		error: &str,
		now: i64,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let p = transaction.p();
		let statement = formatdoc!(
			"
				update logins
				set status = 'finished', error = {p}1, updated_at = {p}2
				where code = {p}3 and status = 'started';
			"
		);
		let result = transaction
			.execute(statement.into(), db::params![error, now, code])
			.await;
		tangram_server_core::database::retry!(result, "failed to execute the statement");

		Ok(ControlFlow::Break(()))
	}

	async fn upsert_github_identity(
		&self,
		session: &Session,
		identity: GithubIdentity,
	) -> tg::Result<()> {
		// Upsert the GitHub identity.
		let now = session.server.clock.unix_timestamp();
		session
			.server
			.database
			.run(|transaction| {
				let identity = identity.clone();
				async move {
					Self::upsert_github_identity_with_transaction(transaction, &identity, now).await
				}
				.boxed()
			})
			.await?;
		Ok(())
	}

	async fn upsert_github_identity_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		identity: &GithubIdentity,
		now: i64,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let p = transaction.p();
		let statement = formatdoc!(
			r#"
				insert into github_identities (
					"user", github_user_id, login, name, email, avatar_url, html_url,
					access_token, refresh_token, token_type, scope, expires_at,
					refresh_token_expires_at, updated_at
				)
				values ({p}1, {p}2, {p}3, {p}4, {p}5, {p}6, {p}7, {p}8, {p}9, {p}10, {p}11, {p}12, {p}13, {p}14)
				on conflict ("user") do update set
					github_user_id = excluded.github_user_id,
					login = excluded.login,
					name = excluded.name,
					email = excluded.email,
					avatar_url = excluded.avatar_url,
					html_url = excluded.html_url,
					access_token = excluded.access_token,
					refresh_token = excluded.refresh_token,
					token_type = excluded.token_type,
					scope = excluded.scope,
					expires_at = excluded.expires_at,
					refresh_token_expires_at = excluded.refresh_token_expires_at,
					updated_at = excluded.updated_at;
			"#
		);
		let result = transaction
			.execute(
				statement.into(),
				db::params![
					identity.user.to_string(),
					identity.github_user_id.clone(),
					identity.login.clone(),
					identity.name.clone(),
					identity.email.clone(),
					identity.avatar_url.clone(),
					identity.html_url.clone(),
					identity.access_token.clone(),
					identity.refresh_token.clone(),
					identity.token_type.clone(),
					identity.scope.clone(),
					identity.expires_at,
					identity.refresh_token_expires_at,
					now,
				],
			)
			.await;
		tangram_server_core::database::retry!(result, "failed to execute the statement");

		Ok(ControlFlow::Break(()))
	}
}

fn github_client(
	github: &Github,
) -> tg::Result<
	oauth2::Client<
		oauth2::StandardErrorResponse<oauth2::basic::BasicErrorResponseType>,
		oauth2::StandardTokenResponse<oauth2::EmptyExtraTokenFields, oauth2::basic::BasicTokenType>,
		oauth2::StandardTokenIntrospectionResponse<
			oauth2::EmptyExtraTokenFields,
			oauth2::basic::BasicTokenType,
		>,
		oauth2::StandardRevocableToken,
		oauth2::StandardErrorResponse<oauth2::RevocationErrorResponseType>,
		oauth2::EndpointSet,
		oauth2::EndpointNotSet,
		oauth2::EndpointNotSet,
		oauth2::EndpointNotSet,
		oauth2::EndpointSet,
	>,
> {
	// Create the client.
	Ok(
		oauth2::basic::BasicClient::new(oauth2::ClientId::new(github.client_id.clone()))
			.set_client_secret(oauth2::ClientSecret::new(github.client_secret.clone()))
			.set_auth_uri(
				oauth2::AuthUrl::new(github.auth_url.clone())
					.map_err(|error| tg::error!(!error, "invalid GitHub auth URL"))?,
			)
			.set_token_uri(
				oauth2::TokenUrl::new(github.token_url.clone())
					.map_err(|error| tg::error!(!error, "invalid GitHub token URL"))?,
			)
			.set_redirect_uri(
				oauth2::RedirectUrl::new(github.redirect_url.clone())
					.map_err(|error| tg::error!(!error, "invalid GitHub redirect URL"))?,
			)
			.set_auth_type(oauth2::AuthType::RequestBody),
	)
}

async fn send_oauth_request(
	client: reqwest::Client,
	request: oauth2::HttpRequest,
) -> Result<oauth2::HttpResponse, oauth2::HttpClientError<reqwest::Error>> {
	let request = reqwest::Request::try_from(request).map_err(Box::new)?;
	let response = client.execute(request).await.map_err(Box::new)?;
	let mut builder = http::Response::builder()
		.status(response.status())
		.version(response.version());
	for (name, value) in response.headers() {
		builder = builder.header(name, value);
	}
	let body = response.bytes().await.map_err(Box::new)?.to_vec();
	builder.body(body).map_err(oauth2::HttpClientError::Http)
}

fn parse_query(input: &str) -> tg::Result<BTreeMap<String, String>> {
	input
		.split('&')
		.filter(|component| !component.is_empty())
		.map(|component| {
			let (key, value) = component.split_once('=').unwrap_or((component, ""));
			let key = decode_form_component(key)?;
			let value = decode_form_component(value)?;
			Ok((key, value))
		})
		.collect()
}

fn decode_form_component(input: &str) -> tg::Result<String> {
	let input = input.replace('+', " ");
	let decoded: Cow<'_, str> = tangram_uri::decode_query_value(&input)
		.map_err(|error| tg::error!(!error, "failed to decode the form value"))?;
	Ok(decoded.into_owned())
}

fn required_form_value<'a>(form: &'a BTreeMap<String, String>, key: &str) -> tg::Result<&'a str> {
	form.get(key)
		.map(String::as_str)
		.ok_or_else(|| tg::error!(%key, "missing form value"))
}

#[cfg(test)]
mod tests {
	use {
		super::*,
		tokio::io::{AsyncReadExt as _, AsyncWriteExt as _},
	};

	#[tokio::test]
	async fn send_oauth_request_preserves_request_and_does_not_follow_redirects() {
		// Start a local HTTP server that echoes the request and returns a redirect.
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let address = listener.local_addr().unwrap();
		let server = tokio::spawn(async move {
			let (mut stream, _) = listener.accept().await.unwrap();
			let mut received = Vec::new();
			let mut chunk = [0; 1024];
			loop {
				let n = stream.read(&mut chunk).await.unwrap();
				assert!(n > 0, "unexpected EOF while reading request");
				received.extend_from_slice(&chunk[..n]);
				if received.ends_with(b"\r\n\r\ncode=abc&client_id=xyz") {
					break;
				}
			}
			let received = String::from_utf8(received).unwrap();
			let response = concat!(
				"HTTP/1.1 302 Found\r\n",
				"location: https://example.com/redirected\r\n",
				"x-test-response: ok\r\n",
				"content-length: 11\r\n",
				"\r\n",
				"hello world",
			);
			stream.write_all(response.as_bytes()).await.unwrap();
			received
		});

		// Send an OAuth HTTP request with redirects disabled.
		let client = reqwest::Client::builder()
			.redirect(reqwest::redirect::Policy::none())
			.user_agent("tangram-test/0.0.0")
			.build()
			.unwrap();
		let request = http::Request::builder()
			.method(http::Method::POST)
			.uri(format!("http://{address}/login/oauth/access_token"))
			.header(http::header::ACCEPT, "application/json")
			.header(
				http::header::CONTENT_TYPE,
				"application/x-www-form-urlencoded",
			)
			.body(b"code=abc&client_id=xyz".to_vec())
			.unwrap();
		let response = send_oauth_request(client, request).await.unwrap();
		let received = server.await.unwrap();

		// Assert the request and response were preserved without following redirects.
		assert!(received.starts_with("POST /login/oauth/access_token HTTP/1.1\r\n"));
		assert!(received.contains("accept: application/json\r\n"));
		assert!(received.contains("content-type: application/x-www-form-urlencoded\r\n"));
		assert!(received.contains("user-agent: tangram-test/0.0.0\r\n"));
		assert!(received.ends_with("\r\n\r\ncode=abc&client_id=xyz"));
		assert_eq!(response.status(), http::StatusCode::FOUND);
		assert_eq!(
			response.headers().get(http::header::LOCATION).unwrap(),
			"https://example.com/redirected",
		);
		assert_eq!(response.headers().get("x-test-response").unwrap(), "ok");
		assert_eq!(response.body(), b"hello world");
	}

	#[tokio::test]
	async fn github_oauth_pkce_s256_challenge_and_verifier() {
		// Start a local HTTP server that captures the token exchange request body.
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let address = listener.local_addr().unwrap();
		let server = tokio::spawn(async move {
			let (mut stream, _) = listener.accept().await.unwrap();
			let mut received = Vec::new();
			let mut chunk = [0; 1024];
			loop {
				let n = stream.read(&mut chunk).await.unwrap();
				assert!(n > 0, "unexpected EOF while reading request");
				received.extend_from_slice(&chunk[..n]);
				if let Some(header_end) =
					received.windows(4).position(|window| window == b"\r\n\r\n")
				{
					let headers = String::from_utf8_lossy(&received[..header_end]);
					let content_length = headers
						.lines()
						.find_map(|line| {
							let (name, value) = line.split_once(':')?;
							name.eq_ignore_ascii_case("content-length")
								.then(|| value.trim().parse::<usize>().ok())
								.flatten()
						})
						.unwrap_or(0);
					let body_start = header_end + 4;
					if received.len() >= body_start + content_length {
						break;
					}
				}
			}
			let body_start = received
				.windows(4)
				.position(|window| window == b"\r\n\r\n")
				.unwrap()
				+ 4;
			let body = String::from_utf8(received[body_start..].to_vec()).unwrap();
			let payload = r#"{"access_token":"gho_test","token_type":"bearer"}"#;
			let response = format!(
				"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{payload}",
				payload.len(),
			);
			stream.write_all(response.as_bytes()).await.unwrap();
			body
		});

		// Build the authorize URL with state and PKCE S256 challenge.
		let github = Github {
			auth_url: "https://github.com/login/oauth/authorize".to_owned(),
			client_id: "test-client-id".to_owned(),
			client_secret: "test-client-secret".to_owned(),
			redirect_url: "https://api.tangram.dev/oauth/github/callback".to_owned(),
			token_url: format!("http://{address}/login/oauth/access_token"),
		};
		let client = github_client(&github).unwrap();
		let state = crate::login::create_state();
		let (pkce_challenge, pkce_verifier) = oauth2::PkceCodeChallenge::new_random_sha256();
		let expected_challenge = pkce_challenge.as_str().to_owned();
		let expected_verifier = pkce_verifier.secret().clone();
		let (authorize_url, _) = client
			.authorize_url(|| oauth2::CsrfToken::new(state.clone()))
			.set_pkce_challenge(pkce_challenge)
			.url();
		let query = parse_query(authorize_url.query().unwrap()).unwrap();
		assert_eq!(query.get("state").map(String::as_str), Some(state.as_str()));
		assert_eq!(
			query.get("code_challenge_method").map(String::as_str),
			Some("S256")
		);
		assert_eq!(
			query.get("code_challenge").map(String::as_str),
			Some(expected_challenge.as_str())
		);

		// Exchange the authorization code with the PKCE verifier.
		let http_client = reqwest::Client::builder()
			.redirect(reqwest::redirect::Policy::none())
			.build()
			.unwrap();
		let token = client
			.exchange_code(oauth2::AuthorizationCode::new("test-auth-code".to_owned()))
			.set_pkce_verifier(oauth2::PkceCodeVerifier::new(expected_verifier.clone()))
			.request_async(&move |request: oauth2::HttpRequest| {
				let http_client = http_client.clone();
				async move { send_oauth_request(http_client, request).await }
			})
			.await
			.unwrap();
		assert_eq!(token.access_token().secret(), "gho_test");

		// Assert the token request included the matching PKCE verifier.
		let body = server.await.unwrap();
		let form = parse_query(&body).unwrap();
		assert_eq!(
			form.get("code_verifier").map(String::as_str),
			Some(expected_verifier.as_str())
		);
		assert_eq!(
			oauth2::PkceCodeChallenge::from_code_verifier_sha256(&oauth2::PkceCodeVerifier::new(
				expected_verifier
			))
			.as_str(),
			expected_challenge.as_str()
		);
	}
}
