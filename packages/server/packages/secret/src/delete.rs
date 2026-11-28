use {
	crate::Component,
	futures::FutureExt as _,
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_delete_secret(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> tg::Result<Option<()>> {
		if !session.server.is_primary_region() {
			return self
				.try_delete_secret_primary_region(session, secret, arg)
				.await;
		}
		let options = session
			.server
			.config
			.verification
			.write_retry
			.clone()
			.into();
		let component = self.clone();
		let session_ = session.clone();
		let output = tangram_futures::retry(&options, || {
			let component = component.clone();
			let secret = secret.clone();
			let session = session_.clone();
			async move {
				match component
					.try_delete_secret_local_attempt(&session, &secret)
					.await?
				{
					ControlFlow::Break(output) => Ok(ControlFlow::Break(output)),
					ControlFlow::Continue(()) => Ok(ControlFlow::Continue(tg::error!(
						"the named node ids kept changing while authorizing the write"
					))),
				}
			}
		})
		.await?;
		session
			.server
			.components
			.indexer
			.spawn_publish_database_index_queue_notification_task(&session.server);

		Ok(output)
	}

	async fn try_delete_secret_local_attempt(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
	) -> tg::Result<ControlFlow<Option<()>>> {
		// Resolve the secret.
		let Some((id, specifier)) = Self::try_resolve_secret(session, secret).await? else {
			return Ok(ControlFlow::Break(None));
		};

		// Authorize the delete.
		let permission = tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Write,
		);
		session
			.authorize(tg::Selector::<tg::Id>::Id(id.clone().into()), permission)
			.await?
			.into_result()
			.map_err(|error| tg::error!(!error, secret = %id, "failed to authorize the secret"))?;

		// Delete the secret.
		let id: tg::Id = id.into();
		let ids_by_specifier = BTreeMap::from([(specifier.clone(), Some(id.clone()))]);
		let session = session.clone();
		let output = session
			.server
			.database
			.run(|transaction| {
				let id = id.clone();
				let ids_by_specifier = ids_by_specifier.clone();
				let session = session.clone();
				let specifier = specifier.clone();
				async move {
					Self::try_delete_secret_with_transaction(
						&session,
						transaction,
						&id,
						&specifier,
						&ids_by_specifier,
					)
					.await
				}
				.boxed()
			})
			.await?;

		Ok(output)
	}

	async fn try_delete_secret_with_transaction(
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::Id,
		specifier: &tg::Specifier,
		ids_by_specifier: &BTreeMap<tg::Specifier, Option<tg::Id>>,
	) -> tg::Result<ControlFlow<ControlFlow<Option<()>>, tangram_server_core::database::Error>>
	{
		// Verify that the ID that was authorized has not changed.
		let batch_size = session.server.config.sync.get.database.batch_size;
		match tangram_server_node_common::specifier::verify_ids_for_specifiers_with_transaction(
			transaction,
			ids_by_specifier,
			batch_size,
		)
		.await?
		{
			ControlFlow::Break(true) => (),
			ControlFlow::Break(false) => {
				return Ok(ControlFlow::Break(ControlFlow::Continue(())));
			},
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		// Delete the node, its grants, and its row.
		let mut batch = tangram_index::write::Arg::default();
		let ids_and_specifiers = [(id.clone(), specifier.clone())];
		match session
			.server
			.components
			.node
			.delete_named_nodes_with_transaction(
				session,
				transaction,
				&ids_and_specifiers,
				&mut batch,
				batch_size,
			)
			.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		// Enqueue the index items.
		match session
			.server
			.components
			.indexer
			.enqueue_database_index_queue_with_transaction(&session.server, transaction, &batch)
			.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		Ok(ControlFlow::Break(ControlFlow::Break(Some(()))))
	}

	async fn try_delete_secret_primary_region(
		&self,
		session: &Session,
		secret: &tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> tg::Result<Option<()>> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		let output = client
			.try_delete_secret(secret, arg)
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to delete the secret in the primary region")
			})?;

		Ok(output)
	}

	pub(crate) async fn try_delete_secret_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		secret: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let secret = secret
			.replace(':', "/")
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the secret"))?;
		let Some(()) = self.try_delete_secret(session, &secret, arg).await? else {
			let response = http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body();
			return Ok(response);
		};
		let response = http::Response::builder().empty().unwrap().boxed_body();
		Ok(response)
	}
}
