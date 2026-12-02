use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_server_authentication_common::token,
	tangram_server_core::{
		Server, Session,
		authentication::{Entry, Process, RemoteToken},
		context::Origin,
	},
};

#[derive(Clone)]
pub struct Sandbox {
	pub location: tg::Location,
	pub token: Option<String>,
}

impl Component {
	pub async fn try_get_authenticated_process(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<Option<Process>> {
		if let Some(sandbox) = session
			.server
			.components
			.runner
			.state()
			.processes()
			.get(id)
			.map(|sandbox| sandbox.value().clone())
			&& let Some(sandbox) = session
				.server
				.components
				.runner
				.state()
				.sandboxes()
				.get_by_id(&sandbox)
			&& let Some(process) = sandbox.processes.get(id)
		{
			return Ok(Some(Process {
				debug: process.data.debug.clone(),
				host: process.data.host.clone(),
				inner_token: process.inner_token.borrow().clone(),
				location: Some(sandbox.location.clone()),
				owner: process.data.owner.clone(),
				retry: process.data.retry,
				sandbox: process
					.data
					.sandbox
					.clone()
					.ok_or_else(|| tg::error!(%id, "the authenticated process has no sandbox"))?,
			}));
		}

		let indexed = session
			.server
			.components
			.process
			.try_get_process_with_data_from_index(session, id)
			.await?;
		let data = if let Some(data) = indexed.and_then(|(_, data)| data) {
			data
		} else {
			// A request can arrive before Start has submitted the process to the index.
			let Some(process) = session
				.server
				.components
				.process
				.try_get_process_local_inner(session, id, false)
				.boxed()
				.await?
			else {
				return Ok(None);
			};
			process.data
		};
		let location = session
			.server
			.config
			.roles
			.contains(&tangram_server_core::config::Role::Runner)
			.then(|| session.server.config.runner_default_remote())
			.flatten()
			.map(|name| {
				let name = name.to_owned();
				tg::Location::Remote(tg::location::Remote { name, region: None })
			});
		Ok(Some(Process {
			debug: data.debug,
			host: data.host,
			inner_token: None,
			location,
			owner: data.owner,
			retry: data.retry,
			sandbox: data
				.sandbox
				.ok_or_else(|| tg::error!(%id, "the authenticated process has no sandbox"))?,
		}))
	}

	pub(crate) async fn try_get_authenticated_sandbox(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
	) -> tg::Result<Option<Sandbox>> {
		if let Some(sandbox) = session
			.server
			.components
			.runner
			.state()
			.sandboxes()
			.get_by_id(id)
		{
			let location = sandbox.location.clone();
			return Ok(Some(Sandbox {
				location,
				token: sandbox.token.borrow().clone(),
			}));
		}

		let Some(sandbox) = session
			.server
			.components
			.sandbox
			.try_get_sandbox_from_index(session, id)
			.await?
		else {
			return Ok(None);
		};
		let Some(data) = sandbox.data else {
			return Ok(None);
		};
		let location = data.location.unwrap_or_else(|| {
			session
				.server
				.config
				.roles
				.contains(&tangram_server_core::config::Role::Runner)
				.then(|| session.server.config.runner_default_remote())
				.flatten()
				.map_or_else(
					|| tg::Location::Local(tg::location::Local::default()),
					|name| {
						let name = name.to_owned();
						tg::Location::Remote(tg::location::Remote { name, region: None })
					},
				)
		});
		Ok(Some(Sandbox {
			location,
			token: None,
		}))
	}

	/// Get the token with which this session's principal authenticates to a remote, and the process or sandbox that the token claims when it is a runner's token that acts for one of its processes or sandboxes.
	pub(crate) async fn try_get_authenticated_principal_remote_token(
		&self,
		session: &Session,
		remote: &str,
	) -> tg::Result<RemoteToken> {
		match &session.context.principal {
			tg::Principal::Process(id) => {
				let Some(process) = self.try_get_authenticated_process(session, id).await? else {
					return Ok(RemoteToken::default());
				};
				let Some(location) = process.location.as_ref() else {
					return Ok(RemoteToken::default());
				};
				let tg::Location::Remote(location) = location else {
					return Ok(RemoteToken::default());
				};
				if location.name != remote {
					return Ok(RemoteToken::default());
				}

				// Use the token of a process that this runner runs, or, until a process on the shortcut path receives its token in its control connection's header, claim the process with the runner's token.
				let receiver = session
					.server
					.components
					.runner
					.state()
					.processes()
					.get(id)
					.map(|sandbox| sandbox.value().clone())
					.and_then(|sandbox| {
						session
							.server
							.components
							.runner
							.state()
							.sandboxes()
							.get_by_id(&sandbox)
					})
					.and_then(|sandbox| {
						sandbox
							.processes
							.get(id)
							.map(|process| process.inner_token.clone())
					});
				let Some(receiver) = receiver else {
					let output = RemoteToken {
						process: None,
						sandbox: None,
						token: process.inner_token,
					};
					return Ok(output);
				};
				let token = receiver.borrow().clone();
				if let Some(token) = token {
					return Ok(RemoteToken::with_token(token));
				}

				// Send the runner's token only to the runner's remote.
				if session.server.config.runner_default_remote() != Some(remote) {
					return Ok(RemoteToken::default());
				}
				let runner = &session.server.config.runner;
				let output = RemoteToken {
					process: Some(id.clone()),
					sandbox: None,
					token: runner.token.clone(),
				};
				Ok(output)
			},
			tg::Principal::Runner(id) => {
				if !session
					.server
					.config
					.roles
					.contains(&tangram_server_core::config::Role::Runner)
				{
					return Ok(RemoteToken::default());
				}
				if session.server.config.runner_default_remote() != Some(remote) {
					return Ok(RemoteToken::default());
				}
				let runner = &session.server.config.runner;
				if runner.id.as_ref().is_some_and(|runner| runner != id) {
					return Ok(RemoteToken::default());
				}
				let output = RemoteToken {
					process: None,
					sandbox: None,
					token: runner.token.clone(),
				};
				Ok(output)
			},
			tg::Principal::Sandbox(id) => {
				let Some(sandbox) = self.try_get_authenticated_sandbox(session, id).await? else {
					return Ok(RemoteToken::default());
				};
				let tg::Location::Remote(location) = &sandbox.location else {
					return Ok(RemoteToken::default());
				};
				if location.name != remote {
					return Ok(RemoteToken::default());
				}
				if let Some(token) = sandbox.token {
					return Ok(RemoteToken::with_token(token));
				}

				// Until a sandbox that this runner hosts receives its token in its control connection's header, claim the sandbox with the runner's token, sending it only to the runner's remote.
				if session
					.server
					.components
					.runner
					.state()
					.sandboxes()
					.get_by_id(id)
					.is_none()
				{
					return Ok(RemoteToken::default());
				}
				if session.server.config.runner_default_remote() != Some(remote) {
					return Ok(RemoteToken::default());
				}
				let runner = &session.server.config.runner;
				let output = RemoteToken {
					process: None,
					sandbox: Some(id.clone()),
					token: runner.token.clone(),
				};
				Ok(output)
			},
			tg::Principal::Anonymous
			| tg::Principal::Group(_)
			| tg::Principal::Organization(_)
			| tg::Principal::Root
			| tg::Principal::User(_) => Ok(RemoteToken::default()),
		}
	}
}

impl Component {
	pub fn create_process_authentication_token(
		&self,
		server: &Server,
		id: tg::process::Id,
	) -> tg::Result<String> {
		Self::create_authentication_token(server, token::Principal::Process(id))
	}

	pub fn create_sandbox_authentication_token(
		&self,
		server: &Server,
		id: tg::sandbox::Id,
	) -> tg::Result<String> {
		Self::create_authentication_token(server, token::Principal::Sandbox(id))
	}

	fn create_authentication_token(
		server: &Server,
		principal: token::Principal,
	) -> tg::Result<String> {
		let now = server.clock.unix_timestamp();
		let time_to_live =
			i64::try_from(server.config.authentication.tokens.time_to_live.as_secs())
				.map_err(|_| tg::error!("invalid authentication token ttl"))?;
		let expires_at = now
			.checked_add(time_to_live)
			.ok_or_else(|| tg::error!("invalid authentication token expiration"))?;
		let secret = server
			.authentication_tokens
			.secret
			.as_ref()
			.ok_or_else(|| tg::error!("missing the authentication token signing secret"))?;
		let body = token::Body {
			expires_at,
			principal,
		};
		let token = token::Token::Signed(token::Signed::sign(body, secret)?);

		Ok(token.to_string())
	}

	/// Authenticate a request, and authenticate a runner's request that claims to act for one of its processes or sandboxes as the process or sandbox, once its control service verifies that the runner started the process or hosts the sandbox.
	pub(crate) async fn authenticate_with_claim(
		&self,
		server: &Server,
		context: &tangram_server_core::context::Context,
		token: Option<&str>,
		process: Option<tg::process::Id>,
		sandbox: Option<tg::sandbox::Id>,
	) -> tg::Result<Entry> {
		let authentication = self.authenticate(server, context.origin, token).await?;
		if process.is_none() && sandbox.is_none() {
			return Ok(authentication);
		}
		let tg::Principal::Runner(_) = &authentication.principal else {
			return Err(tg::error!(
				unauthorized,
				"only a runner may claim to act for a process or a sandbox"
			));
		};
		let context = tangram_server_core::context::Context {
			principal: authentication.principal.clone(),
			..context.clone()
		};
		let session = server.session(&context);
		let principal = match (process, sandbox) {
			(Some(process), None) => {
				session
					.server
					.components
					.process
					.authorize_with_process_control_service(
						&session,
						&process,
						&authentication.principal,
					)
					.await?;
				tg::Principal::Process(process)
			},
			(None, Some(sandbox)) => {
				session
					.server
					.components
					.sandbox
					.authorize_with_sandbox_control_service(
						&session,
						&sandbox,
						&authentication.principal,
					)
					.await?;
				tg::Principal::Sandbox(sandbox)
			},
			(Some(_), Some(_)) => {
				return Err(tg::error!(
					argument,
					"a request may not claim both a process and a sandbox"
				));
			},
			(None, None) => unreachable!(),
		};
		let authentication = Entry {
			billing_ready: authentication.billing_ready,
			principal,
		};

		Ok(authentication)
	}

	pub async fn authenticate(
		&self,
		server: &Server,
		origin: Origin,
		token: Option<&str>,
	) -> tg::Result<Entry> {
		let authentication = self.authenticate_inner(server, token).await?;
		if Self::origin_can_authenticate_as(server, origin, &authentication.principal)? {
			return Ok(authentication);
		}

		Ok(Entry {
			billing_ready: None,
			principal: tg::Principal::Anonymous,
		})
	}

	async fn authenticate_inner(&self, server: &Server, value: Option<&str>) -> tg::Result<Entry> {
		// Authenticate the root token.
		if let Some((value, root_token)) =
			value.zip(server.config.authentication.root.token.as_deref())
			&& token::matches(value, root_token)
		{
			return Ok(Entry {
				billing_ready: None,
				principal: tg::Principal::Root,
			});
		}

		// Authenticate the token according to its kind.
		let token = value.and_then(|value| value.parse::<token::Token>().ok());
		match value.zip(token) {
			Some((value, token::Token::Signed(signed))) => {
				let principal = Self::authenticate_signed_token(server, value, &signed)
					.unwrap_or(tg::Principal::Anonymous);
				return Ok(Entry {
					billing_ready: None,
					principal,
				});
			},
			Some((value, token::Token::Unsigned(unsigned))) => match unsigned.kind {
				tg::principal::Kind::Process => {
					if let Some(entry) =
						Self::authenticate_runner_process_token(server, value).await?
					{
						return Ok(entry);
					}
				},
				tg::principal::Kind::Runner | tg::principal::Kind::User => {
					if let Some(entry) = self
						.authenticate_token_cached(server, value, unsigned.kind)
						.await?
					{
						return Ok(entry);
					}
				},
				tg::principal::Kind::Anonymous
				| tg::principal::Kind::Group
				| tg::principal::Kind::Organization
				| tg::principal::Kind::Root
				| tg::principal::Kind::Sandbox => (),
			},
			None => (),
		}

		if server.config.authentication.users.is_none() {
			return Ok(Entry {
				billing_ready: None,
				principal: tg::Principal::Root,
			});
		}

		Ok(Entry {
			billing_ready: None,
			principal: tg::Principal::Anonymous,
		})
	}

	async fn authenticate_runner_process_token(
		server: &Server,
		value: &str,
	) -> tg::Result<Option<Entry>> {
		let Some((sandbox_index, id)) = server
			.components
			.runner
			.state()
			.process_for_token()
			.get(value)
			.map(|process| process.value().clone())
		else {
			return Ok(None);
		};
		let state = server.components.runner.state();
		let Some(sandbox) = state.sandboxes().get(sandbox_index) else {
			return Ok(Some(Entry {
				billing_ready: None,
				principal: tg::Principal::Anonymous,
			}));
		};
		let Some(process) = sandbox.processes.get(&id) else {
			return Ok(Some(Entry {
				billing_ready: None,
				principal: tg::Principal::Anonymous,
			}));
		};
		let index_task = process.index_task.clone();
		drop(process);
		drop(sandbox);
		index_task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the process index task panicked"))?
			.map_err(|error| tg::error!(!error, %id, "failed to index the process"))?;
		let entry = Entry {
			billing_ready: None,
			principal: tg::Principal::Process(id),
		};

		Ok(Some(entry))
	}

	fn origin_can_authenticate_as(
		server: &Server,
		origin: Origin,
		principal: &tg::Principal,
	) -> tg::Result<bool> {
		let Some(sandbox) = server.try_get_request_origin_sandbox(origin)? else {
			return Ok(true);
		};
		if sandbox.create.network.is_some() {
			return Ok(true);
		}
		let can_authenticate = match principal {
			tg::Principal::Anonymous => true,
			tg::Principal::Group(_)
			| tg::Principal::Organization(_)
			| tg::Principal::Root
			| tg::Principal::Runner(_)
			| tg::Principal::User(_) => false,
			tg::Principal::Process(id) => sandbox.processes.get(id).is_some(),
			tg::Principal::Sandbox(id) => sandbox.id == *id,
		};

		Ok(can_authenticate)
	}

	fn authenticate_signed_token(
		server: &Server,
		value: &str,
		token: &token::Signed,
	) -> Option<tg::Principal> {
		let now = server.clock.unix_timestamp();
		if now > token.body.expires_at {
			return None;
		}
		let principal = token.body.principal.clone().into();
		let matches = match &principal {
			tg::Principal::Process(id) => server
				.components
				.runner
				.state()
				.processes()
				.get(id)
				.and_then(|sandbox| {
					server
						.components
						.runner
						.state()
						.sandboxes()
						.get_by_id(sandbox.value())
				})
				.and_then(|sandbox| {
					sandbox
						.processes
						.get(id)
						.map(|process| process.inner_token.borrow().as_deref() == Some(value))
				})
				.unwrap_or(false),
			tg::Principal::Sandbox(id) => server
				.components
				.runner
				.state()
				.sandboxes()
				.get_by_id(id)
				.is_some_and(|sandbox| sandbox.token.borrow().as_deref() == Some(value)),
			_ => false,
		};
		if matches {
			return Some(principal);
		}
		let secret = server
			.authentication_tokens
			.verification_secret(token.secret_id)?;
		token.verify_at(secret, now).ok()?;

		Some(principal)
	}

	async fn authenticate_token_cached(
		&self,
		server: &Server,
		token: &str,
		kind: tg::principal::Kind,
	) -> tg::Result<Option<Entry>> {
		let hash = token::hash_bytes(token);
		if let Some(entry) = self.cache.get(&hash).await {
			return Ok(Some(entry));
		}
		let entry = self
			.authenticate_token_from_database(server, &hash, kind)
			.await?;
		if let Some(entry) = &entry {
			self.cache.insert(hash, entry.clone()).await;
		}

		Ok(entry)
	}

	async fn authenticate_token_from_database(
		&self,
		server: &Server,
		hash: &tangram_server_core::authentication::cache::Hash,
		kind: tg::principal::Kind,
	) -> tg::Result<Option<Entry>> {
		let hash = blake3::Hash::from_bytes(*hash).to_hex().to_string();

		// Read the token from the read connection.
		let options = db::ConnectionOptions::default();
		let entry =
			Self::authenticate_token_from_database_with_options(server, &hash, kind, options)
				.await?;
		if entry.is_some() {
			return Ok(entry);
		}

		// Read the token from the write connection, because a new token may not have reached the read connection.
		let options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		let entry =
			Self::authenticate_token_from_database_with_options(server, &hash, kind, options)
				.await?;

		Ok(entry)
	}

	async fn authenticate_token_from_database_with_options(
		server: &Server,
		hash: &str,
		kind: tg::principal::Kind,
		options: db::ConnectionOptions,
	) -> tg::Result<Option<Entry>> {
		let entry = server
			.database
			.run_with_options(options, |transaction| {
				let hash = hash.to_owned();
				async move {
					Self::authenticate_token_from_database_with_transaction(
						transaction,
						&hash,
						kind,
					)
					.await
				}
				.boxed()
			})
			.await?;

		Ok(entry)
	}

	async fn authenticate_token_from_database_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		hash: &str,
		kind: tg::principal::Kind,
	) -> tg::Result<ControlFlow<Option<Entry>, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			billing_ready: bool,
			id: String,
		}

		// Look up the token in the table for its kind.
		let p = transaction.p();
		let statement = match kind {
			tg::principal::Kind::Runner => formatdoc!(
				r"
					select false as billing_ready, runner_tokens.runner as id
					from runner_tokens join runners on runners.id = runner_tokens.runner
					where runner_tokens.token = {p}1;
				"
			),
			tg::principal::Kind::User => formatdoc!(
				r#"
					select users.billing_ready, users.id
					from user_tokens join users on users.id = user_tokens."user"
					where user_tokens.token = {p}1;
				"#
			),
			tg::principal::Kind::Anonymous
			| tg::principal::Kind::Group
			| tg::principal::Kind::Organization
			| tg::principal::Kind::Process
			| tg::principal::Kind::Root
			| tg::principal::Kind::Sandbox => {
				return Ok(ControlFlow::Break(None));
			},
		};
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![hash])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to authenticate the token");
		let Some(row) = row else {
			return Ok(ControlFlow::Break(None));
		};

		// Create the entry.
		let principal = match kind {
			tg::principal::Kind::Runner => tg::Principal::Runner(row.id.parse()?),
			tg::principal::Kind::User => tg::Principal::User(row.id.parse()?),
			tg::principal::Kind::Anonymous
			| tg::principal::Kind::Group
			| tg::principal::Kind::Organization
			| tg::principal::Kind::Process
			| tg::principal::Kind::Root
			| tg::principal::Kind::Sandbox => {
				return Err(tg::error!("invalid token principal kind"));
			},
		};
		let entry = Entry {
			billing_ready: row.billing_ready.then_some(true),
			principal,
		};

		Ok(ControlFlow::Break(Some(entry)))
	}
}
