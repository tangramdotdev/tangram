use {
	crate::Component,
	futures::FutureExt as _,
	indoc::{formatdoc, indoc},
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
		let Some(remotes) = &server.config.remotes.entries else {
			return Ok(());
		};
		for name in remotes.keys() {
			crate::validate_name(name)?;
		}
		let remotes = remotes.clone();
		server
			.database
			.run(|transaction| {
				let remotes = remotes.clone();
				async move { Self::set_config_remotes_with_transaction(transaction, &remotes).await }
					.boxed()
			})
			.await?;
		Ok(())
	}

	async fn set_config_remotes_with_transaction(
		transaction: &Transaction<'_>,
		remotes: &BTreeMap<String, tangram_server_core::config::Remote>,
	) -> tg::Result<ControlFlow<(), Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::remote::Id,

			name: String,

			token: Option<String>,

			url: String,
		}

		// Read the previous remotes.
		let statement = indoc!(
			r"
				select id, name, token, url
				from remotes
				where principal is null;
			",
		);
		let result = transaction
			.query_all_into::<Row>(statement.into(), db::params![])
			.await;
		let mut previous =
			tangram_server_core::database::retry!(result, "failed to execute the statement")
				.into_iter()
				.map(|row| (row.name.clone(), row))
				.collect::<BTreeMap<_, _>>();

		// Replace the configured remotes, preserving their IDs and any omitted tokens.
		let statement = indoc!(
			r"
				delete from remotes
				where principal is null;
			",
		);
		let result = transaction.execute(statement.into(), db::params![]).await;
		tangram_server_core::database::retry!(result, "failed to delete the remotes");
		for (name, remote) in remotes {
			let p = transaction.p();
			let statement = formatdoc!(
				r"
					insert into remotes (id, name, principal, token, trusted, url)
					values ({p}1, {p}2, null, {p}3, {p}4, {p}5);
				",
			);
			let existing = previous.get(name);
			let id = existing.map_or_else(tg::remote::Id::new, |row| row.id.clone());
			let token = remote
				.token
				.as_ref()
				.or_else(|| existing.and_then(|row| row.token.as_ref()));
			let url = remote.url.to_string();
			let unchanged =
				existing.is_some_and(|row| row.url == url && row.token.as_ref() == token);
			let params = db::params![id.to_string(), name.clone(), token, remote.trusted, url];
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to insert the remote");
			if unchanged {
				previous.remove(name);
			}
		}

		// Invalidate the responses for changed and removed remotes.
		for name in previous.into_keys() {
			let location = tg::Location::with_remote(name);
			match tangram_server_response_core::delete_responses_with_transaction(
				transaction,
				Some(location),
			)
			.await?
			{
				ControlFlow::Break(_) => {},
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}

		Ok(ControlFlow::Break(()))
	}
}
