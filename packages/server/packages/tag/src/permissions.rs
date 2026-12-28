use {
	crate::Component,
	futures::FutureExt as _,
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_server_core::{Session, tag::Target, verify},
};

pub(crate) enum SnapshotSource {
	Database,
	Index,
}

impl Component {
	pub async fn cache_tag_target_permissions(
		&self,
		session: &Session,
		id: &tg::tag::Id,
		target: &tg::Id,
	) -> tg::Result<()> {
		let mut snapshots = Self::get_tag_targets(session, std::slice::from_ref(id)).await?;
		let Some(mut snapshot) = snapshots.remove(id) else {
			return Ok(());
		};
		if target_id(&snapshot) != *target {
			return Err(tg::error!(%id, "the tag target does not match"));
		}
		let pending = Self::read_tag_targets_attempt(
			session,
			std::slice::from_mut(&mut snapshot),
			vec![0],
			SnapshotSource::Database,
		)
		.await?;
		if !pending.is_empty() {
			return Err(tg::error!(%id, "the tag changed during checkout"));
		}
		Ok(())
	}

	pub(crate) async fn read_tag_targets(
		&self,
		session: &Session,
		targets: &mut [Target],
		mut source: SnapshotSource,
	) -> tg::Result<()> {
		if targets.is_empty() {
			return Ok(());
		}
		let attempts = session
			.server
			.config
			.verification
			.permissions
			.max_tag_read_attempts;
		let mut pending = (0..targets.len()).collect();
		for _ in 0..attempts {
			pending = Self::read_tag_targets_attempt(session, targets, pending, source).await?;
			source = SnapshotSource::Database;
			if pending.is_empty() {
				return Ok(());
			}
		}
		let id = &targets[pending[0]].id;
		Err(tg::error!(%id, %attempts, "exceeded the maximum number of tag read attempts"))
	}

	async fn read_tag_targets_attempt(
		session: &Session,
		targets: &mut [Target],
		pending: Vec<usize>,
		source: SnapshotSource,
	) -> tg::Result<Vec<usize>> {
		// Verify the caller's read permissions together before exposing any target permissions.
		let permission =
			tg::authorization::permission::Set::Tag(tg::authorization::permission::tag::Set::READ);
		let args = pending
			.iter()
			.map(|&i| verify::Arg::new(tg::Id::from(targets[i].id.clone())).required(permission));
		let authorizations = session.verify_batch(args).await?;
		let readable = pending
			.into_iter()
			.zip(authorizations)
			.filter_map(|(i, output)| {
				output
					.permissions
					.contains(permission)
					.then_some((i, output.expires_at))
			})
			.collect::<Vec<_>>();
		if readable.is_empty() {
			return Ok(Vec::new());
		}

		// Reuse the initial index snapshot. Retried targets come from SQL and must match the index again.
		let ids = readable
			.iter()
			.map(|&(i, _)| targets[i].id.clone())
			.collect::<Vec<_>>();
		let index = &session.server.index;
		let mut matches = match source {
			SnapshotSource::Database => {
				let tags = index.try_get_tags(&ids).await?;
				readable
					.iter()
					.zip(tags)
					.map(|(&(i, _), tag)| matches_target(&targets[i], tag))
					.collect::<Vec<_>>()
			},
			SnapshotSource::Index => vec![true; readable.len()],
		};

		// Wait once for lagging tags and reread only the mismatches.
		let missing = ids
			.iter()
			.zip(&matches)
			.filter(|(_, found)| !**found)
			.map(|(id, _)| id.clone())
			.collect::<Vec<_>>();
		if !missing.is_empty() {
			session.wait_for_database_index_writes().await?;
			let indexed = index.try_get_tags(&missing).await?;
			let mismatches = readable
				.iter()
				.zip(&mut matches)
				.filter(|(_, found)| !**found);
			for ((&(i, _), found), tag) in mismatches.zip(indexed) {
				*found = matches_target(&targets[i], tag);
			}
		}

		// Verify each matching target as its tag, independently of the caller's grants.
		let args = readable
			.iter()
			.zip(&matches)
			.filter(|(_, found)| **found)
			.map(|(&(i, _), _)| target_verification(&targets[i]));
		let mut verified = session
			.server
			.verify_batch(session.context.origin, args)
			.await?
			.into_iter();
		tangram_server_core::checkpoint!(session.server, "tag.target.verified").await;

		// Recheck the page in one transaction and retry just the changed or unindexed tags.
		let mut current = Self::get_tag_targets(session, &ids).await?;
		let mut retry = Vec::new();
		for ((i, expires_at), found) in readable.into_iter().zip(matches) {
			let output = found.then(|| verified.next().unwrap());
			let snapshot = &mut targets[i];
			let Some(target) = current.remove(&snapshot.id) else {
				// Preserve the snapshot on deletion without caching permissions.
				continue;
			};
			if !found || target.version != snapshot.version || target.value != snapshot.value {
				*snapshot = target;
				retry.push(i);
				continue;
			}
			let output = output.unwrap();
			if !output.permissions.is_empty() {
				Self::cache_verified_target(session, snapshot, expires_at, output).await?;
			}
		}

		Ok(retry)
	}

	async fn cache_verified_target(
		session: &Session,
		target: &Target,
		expires_at: Option<i64>,
		mut verified: verify::Output,
	) -> tg::Result<()> {
		let config = &session.server.config;
		let time_to_live = match target.value {
			tg::Either::Left(_) => config.object.permission_time_to_live,
			tg::Either::Right(_) => config.process.permission_time_to_live,
		};
		let limit = session
			.server
			.clock
			.unix_timestamp()
			.checked_add(
				i64::try_from(time_to_live.as_secs())
					.map_err(|error| tg::error!(!error, "invalid permission ttl"))?,
			)
			.ok_or_else(|| tg::error!("the permission expiration overflowed"))?;
		let expires_at = expires_at
			.into_iter()
			.chain(verified.expires_at)
			.fold(limit, i64::min);
		verified.expires_at = Some(expires_at);
		verified.conditions.clear();
		session
			.server
			.cache_verified_permissions(&session.context.principal, target_id(target), &verified)
			.await;
		Ok(())
	}

	async fn get_tag_targets(
		session: &Session,
		ids: &[tg::tag::Id],
	) -> tg::Result<BTreeMap<tg::tag::Id, Target>> {
		// Fall back to the write connection only for tags missing from the read connection.
		let mut targets =
			Self::get_tag_targets_with_options(session, ids, db::ConnectionOptions::default())
				.await?;
		if targets.len() != ids.len() {
			// Wait once for lagging tags and reread only the mismatches.
			let missing = ids
				.iter()
				.filter(|id| !targets.contains_key(*id))
				.cloned()
				.collect::<Vec<_>>();
			let options = db::ConnectionOptions {
				kind: db::ConnectionKind::Write,
				..Default::default()
			};
			targets.extend(Self::get_tag_targets_with_options(session, &missing, options).await?);
		}

		Ok(targets)
	}

	async fn get_tag_targets_with_options(
		session: &Session,
		ids: &[tg::tag::Id],
		options: db::ConnectionOptions,
	) -> tg::Result<BTreeMap<tg::tag::Id, Target>> {
		let ids = std::sync::Arc::<[tg::tag::Id]>::from(ids);
		session
			.server
			.database
			.run_with_options(options, |transaction| {
				let ids = std::sync::Arc::clone(&ids);
				async move { Self::get_tag_targets_with_transaction(transaction, &ids).await }
					.boxed()
			})
			.await
	}

	async fn get_tag_targets_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		ids: &[tg::tag::Id],
	) -> tg::Result<ControlFlow<BTreeMap<tg::tag::Id, Target>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::tag::Id,

			#[tangram_database(as = "db::value::FromStr")]
			target: tg::Either<tg::object::Id, tg::process::Id>,

			version: String,
		}

		// Bound the number of parameters even when the configured page limit is large.
		let p = transaction.p();
		let mut targets = BTreeMap::new();
		for ids in ids.chunks(1024) {
			let placeholders = (1..=ids.len())
				.map(|index| format!("{p}{index}"))
				.collect::<Vec<_>>()
				.join(", ");
			let statement =
				format!("select id, target, version from tags where id in ({placeholders});");
			let params = ids
				.iter()
				.map(ToString::to_string)
				.map(db::Value::from)
				.collect();
			let result = transaction
				.query_all_into::<Row>(statement.into(), params)
				.await;
			let rows =
				tangram_server_core::database::retry!(result, "failed to read the tag targets");
			for row in rows {
				let target = Target {
					id: row.id,
					value: row.target,
					version: row.version,
				};
				targets.insert(target.id.clone(), target);
			}
		}

		Ok(ControlFlow::Break(targets))
	}
}

fn matches_target(target: &Target, tag: Option<tangram_index::tag::Tag>) -> bool {
	tag.is_some_and(|tag| tag.version == target.version && tag.target == target.value)
}

fn target_verification(target: &Target) -> (tg::authorization::Subject, verify::Arg) {
	let requested = match target.value {
		tg::Either::Left(_) => {
			let mut permissions = tg::authorization::permission::object::Set::NODE;
			permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
			tg::authorization::permission::Set::Object(permissions)
		},
		tg::Either::Right(_) => {
			let mut permissions = tg::authorization::permission::process::Set::all();
			permissions.remove(tg::authorization::permission::process::Set::PARENT);
			tg::authorization::permission::Set::Process(permissions)
		},
	};
	let subject = tg::authorization::Subject::Tag(target.id.clone());
	let arg = verify::Arg::new(target_id(target)).required(requested);

	(subject, arg)
}

fn target_id(target: &Target) -> tg::Id {
	match &target.value {
		tg::Either::Left(id) => id.clone().into(),
		tg::Either::Right(id) => id.clone().into(),
	}
}
