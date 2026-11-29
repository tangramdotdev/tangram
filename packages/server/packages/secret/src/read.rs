use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_read_secret(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		mut arg: tg::secret::read::Arg,
	) -> tg::Result<Option<tg::secret::read::Output>> {
		// Require network access for a read without a checksum, as for a tag, because the value is not pinned.
		if arg.checksum.is_none() {
			session.verify_request_with_network_access().map_err(|error| {
				tg::error!(!error, secret = %secret, "a secret must be read with a checksum without network access")
			})?;
		}

		// Read the secret at the remote that is the home of a process, as the process, so that the remote resolves the process's owner.
		if let Some(remote) = Self::try_get_process_remote(session).await? {
			return self
				.try_read_secret_process_remote(session, secret, arg, remote)
				.await;
		}

		// Resolve the principal that reads the secret, which is the owner for a process or a sandbox, and read as the principal.
		let principal = session
			.server
			.components
			.remote
			.try_resolve_remote_context_principal(session, &session.context.principal)
			.await?
			.ok_or_else(|| tg::error!("failed to resolve the owner of the process"))?;
		let context = tangram_server_core::context::Context {
			origin: tangram_server_core::context::Origin::Host,
			principal,
			process: None,
			sandbox: None,
			token: None,
			..session.context.clone()
		};
		let session = session.server.session(&context);

		// Resolve the secret and read it where it is.
		if arg.location.is_none() {
			let location = session.server.account_location(None)?;
			arg.location = Some(location.into());
		}
		let Some((id, location, tokens)) =
			Self::try_resolve_secret(&session, secret, arg.location.as_ref(), &arg.tokens).await?
		else {
			return Ok(None);
		};
		match location {
			tg::Location::Local(_) => {
				self.try_read_secret_local(&session, &id, tokens, arg.checksum)
					.await
			},
			tg::Location::Remote(remote) => {
				self.try_read_secret_remote(&session, &id, arg, remote)
					.await
			},
		}
	}

	async fn try_get_process_remote(session: &Session) -> tg::Result<Option<String>> {
		let tg::Principal::Process(id) = &session.context.principal else {
			return Ok(None);
		};
		let process = session
			.server
			.components
			.authentication
			.try_get_authenticated_process(session, id)
			.await?;
		let Some(tg::Location::Remote(remote)) = process.and_then(|process| process.location)
		else {
			return Ok(None);
		};
		Ok(Some(remote.name))
	}

	async fn try_read_secret_local(
		&self,
		session: &Session,
		id: &tg::secret::Id,
		tokens: tg::authorization::Tokens,
		checksum: Option<tg::Checksum>,
	) -> tg::Result<Option<tg::secret::read::Output>> {
		// Authorize the read.
		let permission = tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Read,
		);
		let resource =
			tg::Referent::with_node_and_tokens(tg::secret::Selector::Id(id.clone()), tokens);
		let principal = session.context.principal.clone();
		session
			.authorize(resource, permission)
			.await?
			.into_result()
			.map_err(|error| {
				tg::error!(!error, secret = %id, %principal, "the principal is not authorized to read the secret")
			})?;

		// Get the secret's record.
		let Some(record) = Self::try_get_secret_record(session, id).await? else {
			return Ok(None);
		};

		// Open the value and compare its checksum.
		let value = self.0.cipher.open(id, record.sealed)?;
		if let Some(expected) = checksum {
			if expected.is_any() {
				return Err(tg::error!(secret = %id, "a secret's checksum must not be any"));
			}
			let mut writer = tg::checksum::Writer::new(expected.algorithm());
			writer.update(value.as_bytes());
			let actual = writer.finalize();
			if actual != expected {
				return Err(tg::error!(
					secret = %id,
					%expected,
					%actual,
					"the secret's checksum does not match"
				));
			}
		}
		let output = tg::secret::read::Output { value };

		Ok(Some(output))
	}

	async fn try_read_secret_remote(
		&self,
		session: &Session,
		id: &tg::secret::Id,
		mut arg: tg::secret::read::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<Option<tg::secret::read::Output>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;
		let location = tg::Location::Remote(remote.clone());
		arg.tokens = arg.tokens.for_location(&location);
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: remote.region.clone(),
			})
			.into(),
		);
		let secret = tg::secret::Selector::Id(id.clone());
		let output = client.try_read_secret(&secret, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to read the secret"),
		)?;

		Ok(output)
	}

	async fn try_read_secret_process_remote(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		arg: tg::secret::read::Arg,
		remote: String,
	) -> tg::Result<Option<tg::secret::read::Output>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &remote)
			.await
			.map_err(|error| tg::error!(!error, %remote, "failed to get the remote client"))?;
		let output = client
			.try_read_secret(secret, arg)
			.await
			.map_err(|error| tg::error!(!error, %remote, "failed to read the secret"))?;

		Ok(output)
	}

	pub(crate) async fn try_read_secret_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		secret: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let arg = request
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;
		let secret = secret
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the secret"))?;
		let Some(output) = self.try_read_secret(session, &secret, arg).await? else {
			let response = http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body();
			return Ok(response);
		};
		let (content_type, body) = match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::JSON)) => {
				let content_type = mime::APPLICATION_JSON;
				let body = serde_json::to_vec(&output).unwrap();
				(Some(content_type), BoxBody::with_bytes(body))
			},
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		};
		let mut response = http::Response::builder();
		if let Some(content_type) = content_type {
			response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		}
		let response = response.body(body).unwrap().boxed_body();
		Ok(response)
	}
}
