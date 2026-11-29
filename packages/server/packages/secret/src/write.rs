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

impl Component {
	pub(crate) async fn try_write_secret(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		let location = session
			.server
			.account_location(arg.location.as_ref())
			.map_err(|error| tg::error!(!error, "failed to resolve the location"))?;
		if location.is_local() && !session.server.config.accounts {
			return Err(tg::error!("local account management is disabled"));
		}
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.try_write_secret_region(session, secret, arg, region)
					.await
			},
			tg::Location::Local(tg::location::Local { region: None })
				if !session.server.is_primary_region() =>
			{
				self.try_write_secret_primary_region(session, secret, arg)
					.await
			},
			tg::Location::Local(_) => self.try_write_secret_local(session, secret, arg).await,
			tg::Location::Remote(remote) => {
				self.try_write_secret_remote(session, secret, arg, remote)
					.await
			},
		}
	}

	async fn try_write_secret_local(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		// Resolve the secret.
		let Some((id, _)) = Self::try_resolve_secret_local(session, secret).await? else {
			return Ok(None);
		};

		// Authorize the write.
		let permission = tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Write,
		);
		let resource =
			tg::Referent::with_node_and_tokens(tg::secret::Selector::Id(id.clone()), arg.tokens);
		session
			.authorize(resource, permission)
			.await?
			.into_result()
			.map_err(|error| tg::error!(!error, secret = %id, "failed to authorize the secret"))?;

		// Seal the value and update the row.
		let checksum = crate::checksum(&arg.value);
		let sealed = self.0.cipher.seal(&id, &arg.value)?;
		let key = sealed.key;
		let value = sealed.value;
		let updated = session
			.server
			.database
			.run(|transaction| {
				let checksum = checksum.clone();
				let id = id.clone();
				let key = key.clone();
				let value = value.clone();
				async move {
					Self::write_secret_with_transaction(transaction, &id, &checksum, key, value)
						.await
				}
				.boxed()
			})
			.await?;
		if !updated {
			return Ok(None);
		}

		// Get the secret's data.
		let Some(record) = Self::try_get_secret_record(session, &id).await? else {
			return Ok(None);
		};
		let output = tg::secret::write::Output { data: record.data };

		Ok(Some(output))
	}

	async fn write_secret_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::secret::Id,
		checksum: &tg::Checksum,
		key: Option<String>,
		value: String,
	) -> tg::Result<ControlFlow<bool, tangram_server_core::database::Error>> {
		let p = transaction.p();
		let statement = formatdoc!(
			"
				update secrets
				set checksum = {p}2, key = {p}3, value = {p}4
				where id = {p}1;
			"
		);
		let params = db::params![id.to_string(), checksum.to_string(), key, value];
		let result = transaction.execute(statement.into(), params).await;
		let count = tangram_server_core::database::retry!(result, "failed to update the secret");

		Ok(ControlFlow::Break(count > 0))
	}

	async fn try_write_secret_primary_region(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		mut arg: tg::secret::write::Arg,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		arg.location = Some(tg::Location::Local(tg::location::Local::default()).into());
		let output = client
			.try_write_secret(secret, arg)
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to write the secret in the primary region")
			})?;

		Ok(output)
	}

	async fn try_write_secret_region(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		mut arg: tg::secret::write::Arg,
		region: String,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: Some(region.clone()),
			})
			.into(),
		);
		let output = client
			.try_write_secret(secret, arg)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to write the secret"))?;

		Ok(output)
	}

	async fn try_write_secret_remote(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		mut arg: tg::secret::write::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;
		let location = tg::Location::Remote(tg::location::Remote {
			name: remote.name.clone(),
			region: None,
		});
		arg.tokens = arg.tokens.for_location(&location);
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: remote.region.clone(),
			})
			.into(),
		);
		let output = client.try_write_secret(secret, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to write the secret"),
		)?;
		session
			.server
			.components
			.remote
			.invalidate_remote_cache(session, &remote.name)
			.await;

		Ok(output)
	}

	pub(crate) async fn try_write_secret_request(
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
		let Some(output) = self.try_write_secret(session, &secret, arg).await? else {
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
