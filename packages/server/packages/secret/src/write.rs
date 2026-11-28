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
		if !session.server.is_primary_region() {
			return self
				.try_write_secret_primary_region(session, secret, arg)
				.await;
		}

		// Resolve the secret.
		let Some((id, _)) = Self::try_resolve_secret(session, secret).await? else {
			return Ok(None);
		};

		// Authorize the write.
		let permission = tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Write,
		);
		session
			.authorize(tg::Selector::<tg::Id>::Id(id.clone().into()), permission)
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
		let Some(row) = Self::try_get_secret_row(session, &id).await? else {
			return Ok(None);
		};
		let output = tg::secret::write::Output { data: row.data };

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
		arg: tg::secret::write::Arg,
	) -> tg::Result<Option<tg::secret::write::Output>> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		let output = client
			.try_write_secret(secret, arg)
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to write the secret in the primary region")
			})?;

		Ok(output)
	}

	pub(crate) async fn try_write_secret_request(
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
		let Some(output) = self.try_write_secret(session, &secret, arg).await? else {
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
