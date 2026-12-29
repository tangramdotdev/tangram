use {
	crate::Component, futures::FutureExt as _, std::ops::ControlFlow, tangram_client::prelude::*,
	tangram_database::prelude::*, tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn set_remote_token(
		&self,
		session: &Session,
		remote: &str,
		token: Option<String>,
	) -> tg::Result<()> {
		Self::verify_request_can_mutate_remotes(session)?;
		let Some(principal) = self.try_resolve_remote_arg_principal(session, None).await? else {
			return Err(tg::error!("failed to find the remote"));
		};
		let remote = remote.to_owned();
		session
			.server
			.database
			.run(|transaction| {
				let principal = principal.clone();
				let remote = remote.clone();
				let token = token.clone();
				async move {
					Self::set_remote_token_with_transaction(
						transaction,
						&remote,
						&principal,
						token.as_deref(),
					)
					.await
				}
				.boxed()
			})
			.await
			.map_err(|error| tg::error!(!error, "failed to set the remote token"))?;
		Ok(())
	}

	async fn set_remote_token_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		remote: &str,
		principal: &tg::Principal,
		token: Option<&str>,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		// Check whether the token changed.
		let selector = tg::remote::Selector::Name(remote.to_owned());
		let row = match Self::try_get_remote_row_with_transaction(transaction, &selector, principal)
			.await?
		{
			ControlFlow::Break(row) => {
				row.ok_or_else(|| tg::error!("failed to find the remote"))?
			},
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		if row.token.as_deref() == token {
			return Ok(ControlFlow::Break(()));
		}

		// Update the token and invalidate the responses.
		let p = transaction.p();
		let statement = format!("update remotes set token = {p}2 where id = {p}1;");
		let params = tangram_database::params![row.id.to_string(), token];
		let result = transaction.execute(statement.into(), params).await;
		tangram_server_core::database::retry!(result, "failed to update the remote token");
		let location = tg::Location::with_remote(remote);
		match tangram_server_response_core::delete_responses_with_transaction(
			transaction,
			Some(location),
		)
		.await?
		{
			ControlFlow::Break(_) => {},
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		Ok(ControlFlow::Break(()))
	}
}
