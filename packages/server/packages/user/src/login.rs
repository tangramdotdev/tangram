use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_server_core::Session,
};

pub mod create;
pub mod wait;

#[derive(Clone)]
pub(super) struct FinishLoginArg {
	pub code: String,
	pub default_specifier: tg::Specifier,
	pub emails: Vec<String>,
	pub identity: Option<LoginIdentity>,
}

#[derive(Clone)]
pub(super) struct LoginIdentity {
	pub provider: String,
	pub subject: String,
}

pub(super) fn create_state() -> String {
	let bytes = rand::random::<[u8; 32]>();
	tg::id::ENCODING.encode(&bytes)
}

pub(super) fn create_code() -> String {
	let bytes = rand::random::<[u8; 16]>();
	tg::id::ENCODING.encode(&bytes)
}

impl Component {
	pub(super) async fn finish_login(
		&self,
		session: &Session,
		arg: FinishLoginArg,
	) -> tg::Result<tg::user::Data> {
		let component = self.clone();
		let session = session.clone();
		let now = session.server.clock.unix_timestamp();
		let options = session
			.server
			.config
			.verification
			.write_retry
			.clone()
			.into();
		let user = tangram_futures::retry(&options, || {
			let arg = arg.clone();
			let component = component.clone();
			let session = session.clone();
			async move {
				match component.finish_login_attempt(&session, &arg, now).await? {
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

		Ok(user)
	}

	async fn finish_login_attempt(
		&self,
		session: &Session,
		arg: &FinishLoginArg,
		now: i64,
	) -> tg::Result<ControlFlow<tg::user::Data>> {
		let specifier = self.login_user_specifier(session, arg).await?;
		let ids_by_specifier = session
			.server
			.components
			.node
			.try_get_ids_and_ancestors_for_specifiers(session, std::slice::from_ref(&specifier))
			.await?;
		let component = self.clone();
		let session = session.clone();
		let user = session
			.server
			.database
			.run(|transaction| {
				let arg = arg.clone();
				let component = component.clone();
				let ids_by_specifier = ids_by_specifier.clone();
				let session = session.clone();
				async move {
					component
						.finish_login_with_transaction(
							&session,
							transaction,
							&arg,
							&ids_by_specifier,
							now,
						)
						.await
				}
				.boxed()
			})
			.await?;

		Ok(user)
	}

	async fn login_user_specifier(
		&self,
		session: &Session,
		arg: &FinishLoginArg,
	) -> tg::Result<tg::Specifier> {
		// Read the specifier from the read connection.
		let options = db::ConnectionOptions::default();
		let specifier =
			Self::try_get_login_user_specifier_with_options(session, arg, options).await?;
		if let Some(specifier) = specifier {
			return Ok(specifier);
		}

		// Read the specifier from the write connection, because the login can be created earlier in this request.
		let options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		Self::try_get_login_user_specifier_with_options(session, arg, options)
			.await?
			.ok_or_else(|| tg::error!("failed to find the login"))
	}

	async fn try_get_login_user_specifier_with_options(
		session: &Session,
		arg: &FinishLoginArg,
		options: db::ConnectionOptions,
	) -> tg::Result<Option<tg::Specifier>> {
		session
			.server
			.database
			.run_with_options(options, |transaction| {
				let arg = arg.clone();
				async move { Self::login_user_specifier_with_transaction(transaction, &arg).await }
					.boxed()
			})
			.await
	}

	async fn login_user_specifier_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		arg: &FinishLoginArg,
	) -> tg::Result<ControlFlow<Option<tg::Specifier>, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			name: Option<String>,
		}

		let p = transaction.p();
		let statement = formatdoc!(
			"
				select name
				from logins
				where code = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![arg.code.clone()])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let Some(row) = row else {
			return Ok(ControlFlow::Break(None));
		};
		let specifier = row
			.name
			.as_deref()
			.map(str::parse)
			.transpose()?
			.unwrap_or_else(|| arg.default_specifier.clone());
		if specifier.components().count() != 1 {
			return Err(tg::error!("invalid user specifier"));
		}

		Ok(ControlFlow::Break(Some(specifier)))
	}

	async fn finish_login_with_transaction(
		&self,
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		arg: &FinishLoginArg,
		ids_by_specifier: &BTreeMap<tg::Specifier, Option<tg::Id>>,
		now: i64,
	) -> tg::Result<ControlFlow<ControlFlow<tg::user::Data>, tangram_server_core::database::Error>>
	{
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
		let mut batch = tangram_index::write::Arg::default();
		let user = match self
			.upsert_login_user_with_transaction(transaction, arg, &mut batch)
			.await?
		{
			ControlFlow::Break(user) => user,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		for email in &arg.emails {
			let p = transaction.p();
			let statement = formatdoc!(
				r#"
					insert into user_emails ("user", email)
					values ({p}1, {p}2)
					on conflict ("user", email) do nothing;
				"#
			);
			let result = transaction
				.execute(
					statement.into(),
					db::params![user.id.to_string(), email.clone()],
				)
				.await;
			tangram_server_core::database::retry!(result, "failed to execute the statement");
		}
		let (token_id, token) =
			tangram_server_authentication_common::token::create(tg::principal::Kind::User);
		let token_hash = tangram_server_authentication_common::token::hash(&token);
		let p = transaction.p();
		let statement = formatdoc!(
			r#"
				insert into user_tokens (created_at, id, token, "user")
				values ({p}1, {p}2, {p}3, {p}4);
			"#
		);
		let result = transaction
			.execute(
				statement.into(),
				db::params![now, token_id.to_string(), token_hash, user.id.to_string()],
			)
			.await;
		tangram_server_core::database::retry!(result, "failed to execute the statement");
		let statement = formatdoc!(
			r#"
				update logins
				set status = 'finished', "user" = {p}1, token = {p}2, updated_at = {p}3
				where code = {p}4 and status = 'started';
			"#
		);
		let result = transaction
			.execute(
				statement.into(),
				db::params![user.id.to_string(), token, now, arg.code.clone()],
			)
			.await;
		tangram_server_core::database::retry!(result, "failed to execute the statement");
		let user = match Self::try_get_user_with_transaction(transaction, &user.id).await? {
			ControlFlow::Break(user) => user,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
		.ok_or_else(|| tg::error!("failed to find the user"))?;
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

		Ok(ControlFlow::Break(ControlFlow::Break(user)))
	}

	async fn upsert_login_user_with_transaction(
		&self,
		transaction: &tangram_server_core::database::Transaction<'_>,
		arg: &FinishLoginArg,
		batch: &mut tangram_index::write::Arg,
	) -> tg::Result<ControlFlow<tg::user::Data, tangram_server_core::database::Error>> {
		// Get the user from the identity.
		if let Some(identity) = &arg.identity {
			#[derive(db::row::Deserialize)]
			struct Row {
				user: String,
			}
			let p = transaction.p();
			let statement = formatdoc!(
				r#"
					select "user"
					from user_identities
					where provider = {p}1 and subject = {p}2;
				"#
			);
			let result = transaction
				.query_optional_into::<Row>(
					statement.into(),
					db::params![identity.provider.clone(), identity.subject.clone()],
				)
				.await;
			let row =
				tangram_server_core::database::retry!(result, "failed to execute the statement");
			if let Some(row) = row {
				let id = row.user.parse::<tg::user::Id>()?;
				let user = match Self::try_get_user_with_transaction(transaction, &id).await? {
					ControlFlow::Break(user) => user,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				}
				.ok_or_else(|| tg::error!("invalid user identity"))?;

				return Ok(ControlFlow::Break(user));
			}
		}

		// Get the specifier.
		let specifier = match Self::login_user_specifier_with_transaction(transaction, arg).await? {
			ControlFlow::Break(specifier) => specifier,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let specifier = specifier.ok_or_else(|| tg::error!("failed to find the login"))?;

		// Get or create the user.
		let id =
			match tangram_server_node_common::specifier::try_get_id_for_specifier_with_transaction(
				transaction,
				&specifier,
			)
			.await?
			{
				ControlFlow::Break(id) => id,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
		let user = if let Some(id) = id {
			let Ok(id) = id.try_into() else {
				return Err(tg::error!("specifier is already in use"));
			};
			match Self::try_get_user_with_transaction(transaction, &id).await? {
				ControlFlow::Break(user) => user,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
			.ok_or_else(|| tg::error!("failed to find the user"))?
		} else {
			let id = tg::user::Id::new();
			match tangram_server_node_common::specifier::insert_specifier_with_transaction(
				transaction,
				&id.clone().into(),
				None,
				&specifier,
			)
			.await?
			{
				ControlFlow::Break(()) => (),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
			let name = specifier.name().to_owned();
			let p = transaction.p();
			let statement = formatdoc!(
				"
					insert into users (id, name)
					values ({p}1, {p}2);
				"
			);
			let result = transaction
				.execute(statement.into(), db::params![id.to_string(), name])
				.await;
			tangram_server_core::database::retry!(result, "failed to execute the statement");
			batch.writes.push(tangram_index::Write::PutUser(Box::new(
				tangram_index::user::put::Arg {
					billing_ready: Some(false),
					id: id.clone(),
					specifier: specifier.clone(),
				},
			)));
			match Self::try_get_user_with_transaction(transaction, &id).await? {
				ControlFlow::Break(user) => user,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
			.ok_or_else(|| tg::error!("failed to find the user"))?
		};

		// Insert the identity.
		if let Some(identity) = &arg.identity {
			let p = transaction.p();
			let statement = formatdoc!(
				r#"
					insert into user_identities (provider, subject, "user")
					values ({p}1, {p}2, {p}3);
				"#
			);
			let result = transaction
				.execute(
					statement.into(),
					db::params![
						identity.provider.clone(),
						identity.subject.clone(),
						user.id.to_string()
					],
				)
				.await;
			tangram_server_core::database::retry!(result, "failed to execute the statement");
		}

		Ok(ControlFlow::Break(user))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn create_code_has_128_bits_of_entropy() {
		let first = create_code();
		let second = create_code();
		assert_eq!(first.len(), 26);
		assert_eq!(second.len(), 26);
		assert_ne!(first, second);
		let decoded = tg::id::ENCODING.decode(first.as_bytes()).unwrap();
		assert_eq!(decoded.len(), 16);
	}

	#[test]
	fn create_state_has_256_bits_of_entropy() {
		let first = create_state();
		let second = create_state();
		assert_eq!(first.len(), 52);
		assert_eq!(second.len(), 52);
		assert_ne!(first, second);
		let decoded = tg::id::ENCODING.decode(first.as_bytes()).unwrap();
		assert_eq!(decoded.len(), 32);
	}
}
