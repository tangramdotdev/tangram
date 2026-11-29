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
		arg: tg::secret::read::Arg,
	) -> tg::Result<Option<tg::secret::read::Output>> {
		// Resolve the secret.
		let Some((id, _)) = Self::try_resolve_secret(session, secret).await? else {
			return Ok(None);
		};

		// Require network access for a read without a checksum, as for a tag, because the value is not pinned.
		if arg.checksum.is_none() {
			session.verify_request_with_network_access().map_err(|error| {
				tg::error!(!error, secret = %secret, "a secret must be read with a checksum without network access")
			})?;
		}

		// Resolve the principal that reads the secret, which is the owner for a process or a sandbox.
		let principal = session
			.server
			.components
			.remote
			.try_resolve_remote_context_principal(session, &session.context.principal)
			.await?
			.ok_or_else(|| tg::error!("failed to resolve the owner of the process"))?;
		let context = tangram_server_core::context::Context {
			principal: principal.clone(),
			token: None,
			..session.context.clone()
		};

		// Authorize the read as the principal.
		let permission = tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Read,
		);
		session
			.server
			.session(&context)
			.authorize(tg::Selector::<tg::Id>::Id(id.clone().into()), permission)
			.await?
			.into_result()
			.map_err(|error| {
				tg::error!(!error, secret = %secret, principal = %principal, "the principal is not authorized to read the secret")
			})?;

		// Get the secret's row.
		let Some(row) = Self::try_get_secret_row(session, &id).await? else {
			return Ok(None);
		};

		// Open the value and compare its checksum.
		let value = self.0.cipher.open(&id, row.sealed)?;
		if let Some(expected) = arg.checksum {
			if expected.is_any() {
				return Err(tg::error!(secret = %secret, "a secret's checksum must not be any"));
			}
			let mut writer = tg::checksum::Writer::new(expected.algorithm());
			writer.update(value.as_bytes());
			let actual = writer.finalize();
			if actual != expected {
				return Err(tg::error!(
					secret = %secret,
					%expected,
					%actual,
					"the secret's checksum does not match"
				));
			}
		}
		let output = tg::secret::read::Output { value };

		Ok(Some(output))
	}

	pub(crate) async fn try_read_secret_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		secret: &str,
	) -> tg::Result<http::Response<BoxBody>> {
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
		let body = serde_json::to_vec(&output).unwrap();
		let response = http::Response::builder()
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.body(BoxBody::with_bytes(body))
			.unwrap()
			.boxed_body();
		Ok(response)
	}
}
