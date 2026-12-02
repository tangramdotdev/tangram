use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_server_core::{
		Server,
		database::{Error, Transaction},
	},
};

impl Component {
	pub(crate) async fn set_config_remotes(server: &Server) -> tg::Result<()> {
		if !server.is_primary_region() {
			return Ok(());
		}

		// Set the root principal's remotes.
		if let Some(remotes) = &server.config.remotes {
			Self::set_principal_config_remotes(server, &tg::Principal::Root, remotes).await?;
		}

		// Set the remotes of this server's runner.
		if let Some(id) = server.components.runner.local_runner_id(server)
			&& let Some(remotes) = server.config.runner_remotes()?
		{
			let principal = tg::Principal::Runner(id);
			Self::set_principal_config_remotes(server, &principal, &remotes).await?;
		}

		Ok(())
	}

	/// Replace the principal's remotes with the configured remotes, preserving the ID of each remote that keeps its name and its token when the configuration sets none.
	async fn set_principal_config_remotes(
		server: &Server,
		principal: &tg::Principal,
		remotes: &BTreeMap<String, tangram_server_core::config::Remote>,
	) -> tg::Result<()> {
		for name in remotes.keys() {
			crate::validate_name(name)?;
		}
		server
			.database
			.run(|transaction| {
				let principal = principal.clone();
				let remotes = remotes.clone();
				async move {
					Self::set_config_remotes_with_transaction(transaction, &principal, &remotes)
						.await
				}
				.boxed()
			})
			.await?;
		Ok(())
	}

	async fn set_config_remotes_with_transaction(
		transaction: &Transaction<'_>,
		principal: &tg::Principal,
		remotes: &BTreeMap<String, tangram_server_core::config::Remote>,
	) -> tg::Result<ControlFlow<(), Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::remote::Id,

			name: String,

			token: Option<String>,
		}

		// Read the principal's previous remotes.
		let p = transaction.p();
		let principal = Self::remote_principal_parameter(principal);
		let statement = formatdoc!(
			r"
				select id, name, token
				from remotes
				where coalesce(principal, '') = {p}1;
			",
		);
		let params = db::params![principal.as_deref().unwrap_or_default()];
		let result = transaction
			.query_all_into::<Row>(statement.into(), params)
			.await;
		let previous =
			tangram_server_core::database::retry!(result, "failed to execute the statement")
				.into_iter()
				.map(|row| (row.name, (row.id, row.token)))
				.collect::<BTreeMap<_, _>>();

		// Delete the principal's previous remotes.
		let statement = formatdoc!(
			r"
				delete from remotes
				where coalesce(principal, '') = {p}1;
			",
		);
		let params = db::params![principal.as_deref().unwrap_or_default()];
		let result = transaction.execute(statement.into(), params).await;
		tangram_server_core::database::retry!(result, "failed to delete the remotes");

		// Insert the configured remotes.
		for (name, remote) in remotes {
			let statement = formatdoc!(
				r"
					insert into remotes (id, name, principal, token, trusted, url)
					values ({p}1, {p}2, {p}3, {p}4, {p}5, {p}6);
				",
			);
			let existing = previous.get(name);
			let id = existing.map_or_else(tg::remote::Id::new, |(id, _)| id.clone());
			let token = remote
				.token
				.clone()
				.or_else(|| existing.and_then(|(_, token)| token.clone()));
			let params = db::params![
				id.to_string(),
				name.clone(),
				principal.clone(),
				token,
				remote.trusted,
				remote.url.to_string()
			];
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to insert the remote");
		}

		Ok(ControlFlow::Break(()))
	}
}
