use {
	crate::Component,
	futures::FutureExt as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_index::prelude::*,
	tangram_server_core::{Session, authorization::cache, tag::Target},
};

impl Component {
	pub async fn cache_tag_target_permissions(
		&self,
		session: &Session,
		id: &tg::tag::Id,
		target: &tg::Id,
	) -> tg::Result<()> {
		let Some(snapshot) = self.try_get_tag_target_state(session, id).await? else {
			return Ok(());
		};
		if target_id(&snapshot.value) != *target {
			return Err(tg::error!(%id, "the tag target does not match"));
		}
		if self
			.try_cache_tag_target_permissions(session, id, &snapshot)
			.await?
			.is_continue()
		{
			return Err(tg::error!(%id, "the tag changed during checkout"));
		}
		Ok(())
	}

	pub async fn read_tag_target(
		&self,
		session: &Session,
		id: &tg::tag::Id,
		mut target: Target,
	) -> tg::Result<tg::Either<tg::object::Id, tg::process::Id>> {
		let attempts = session
			.server
			.config
			.verification
			.permissions
			.max_tag_read_attempts;
		for _ in 0..attempts {
			match self
				.try_cache_tag_target_permissions(session, id, &target)
				.await?
			{
				ControlFlow::Break(()) => return Ok(target.value),
				ControlFlow::Continue(current) => target = current,
			}
		}
		Err(tg::error!(%id, %attempts, "exceeded the maximum number of tag read attempts"))
	}

	async fn try_cache_tag_target_permissions(
		&self,
		session: &Session,
		id: &tg::tag::Id,
		snapshot: &Target,
	) -> tg::Result<ControlFlow<(), Target>> {
		// Require permission to read the tag before exposing its target permissions.
		let permission =
			tg::authorization::permission::Set::Tag(tg::authorization::permission::tag::Set::READ);
		let resource = tg::Selector::<tg::Id>::Id(id.clone().into());
		let authorization = session
			.verify(tangram_server_core::verify::Arg::new(resource).required(permission))
			.await?;
		if !authorization.permissions.contains(permission) {
			return Ok(ControlFlow::Break(()));
		}

		// Wait for the index to reach the version read from the database.
		let matches = |tag: &tangram_index::tag::Tag| {
			tag.version == snapshot.version && tag.target == snapshot.value
		};
		let mut indexed = session.server.index.try_get_tag(id).await?;
		if !indexed.as_ref().is_some_and(matches) {
			session.wait_for_database_index_writes().await?;
			indexed = session.server.index.try_get_tag(id).await?;
		}
		if !indexed.as_ref().is_some_and(matches) {
			let Some(current) = self.try_get_tag_target_state(session, id).await? else {
				return Ok(ControlFlow::Break(()));
			};
			return Ok(ControlFlow::Continue(current));
		}

		// Search as the tag subject without using the caller's target permissions.
		let target = target_id(&snapshot.value);
		let (requested, time_to_live) = if target.kind().is_object() {
			let mut permissions = tg::authorization::permission::object::Set::NODE;
			permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
			(
				tg::authorization::permission::Set::Object(permissions),
				session.server.config.object.permission_time_to_live,
			)
		} else if target.kind() == tg::id::Kind::Process {
			let mut permissions = tg::authorization::permission::process::Set::all();
			permissions.remove(tg::authorization::permission::process::Set::PARENT);
			(
				tg::authorization::permission::Set::Process(permissions),
				session.server.config.process.permission_time_to_live,
			)
		} else {
			return Err(tg::error!("invalid tag target"));
		};
		let subject = tg::authorization::Subject::Tag(id.clone());
		let arg = tangram_server_core::verify::Arg::new(target.clone()).required(requested);
		let verified = session
			.server
			.verify(session.context.origin, subject, arg)
			.await?;

		tangram_server_core::checkpoint!(session.server, "tag.target.verified", id = %id).await;

		// Discard the verification if the tag changed, keeping the original snapshot on deletion.
		let Some(current) = self.try_get_tag_target_state(session, id).await? else {
			return Ok(ControlFlow::Break(()));
		};
		if current.version != snapshot.version || current.value != snapshot.value {
			return Ok(ControlFlow::Continue(current));
		}
		if verified.permissions.is_empty() {
			return Ok(ControlFlow::Break(()));
		}

		// Cache the permissions until the earliest expiration.
		let expires_at = session
			.server
			.clock
			.unix_timestamp()
			.checked_add(
				i64::try_from(time_to_live.as_secs())
					.map_err(|error| tg::error!(!error, "invalid permission ttl"))?,
			)
			.ok_or_else(|| tg::error!("the permission expiration overflowed"))?;
		let expires_at = authorization
			.expires_at
			.into_iter()
			.chain(verified.expires_at)
			.fold(expires_at, i64::min);
		let permissions = verified.permissions.iter().collect::<Vec<_>>();
		session
			.cache_permissions(cache::Arg::new(target, permissions).expires_at(expires_at))
			.await;
		Ok(ControlFlow::Break(()))
	}

	async fn try_get_tag_target_state(
		&self,
		session: &Session,
		id: &tg::tag::Id,
	) -> tg::Result<Option<Target>> {
		// Read the state from the read connection.
		let options = db::ConnectionOptions::default();
		let state = Self::try_get_tag_target_state_with_options(session, id, options).await?;
		if state.is_some() {
			return Ok(state);
		}

		// Read the state from the write connection, because a new tag may not have reached the read connection.
		let options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		let state = Self::try_get_tag_target_state_with_options(session, id, options).await?;

		Ok(state)
	}

	async fn try_get_tag_target_state_with_options(
		session: &Session,
		id: &tg::tag::Id,
		options: db::ConnectionOptions,
	) -> tg::Result<Option<Target>> {
		session
			.server
			.database
			.run_with_options(options, |transaction| {
				let id = id.clone();
				async move {
					Self::try_get_tag_target_state_with_transaction(transaction, &id).await
				}
				.boxed()
			})
			.await
	}

	async fn try_get_tag_target_state_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::tag::Id,
	) -> tg::Result<ControlFlow<Option<Target>, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			target: tg::Either<tg::object::Id, tg::process::Id>,

			version: String,
		}
		let p = transaction.p();
		let statement = format!("select target, version from tags where id = {p}1;");
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![id.to_string()])
			.await;
		let row =
			tangram_server_core::database::retry!(result, "failed to get the tag target state");
		let state = row.map(|row| Target {
			value: row.target,
			version: row.version,
		});

		Ok(ControlFlow::Break(state))
	}
}

fn target_id(target: &tg::Either<tg::object::Id, tg::process::Id>) -> tg::Id {
	match target {
		tg::Either::Left(id) => id.clone().into(),
		tg::Either::Right(id) => id.clone().into(),
	}
}
