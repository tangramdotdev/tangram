use {
	crate::Component,
	std::collections::BTreeSet,
	tangram_client::{authorization::permission::process::Permission, prelude::*},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn cache_process_children(
		session: &Session,
		output: &tg::process::get::Output,
	) {
		let permissions = output
			.permissions
			.iter()
			.filter(|permission| {
				*permission != Permission::Parent && *permission == permission.to_subtree()
			})
			.map(tg::authorization::Permission::Process)
			.collect::<Vec<_>>();
		if permissions.is_empty() {
			return;
		}
		for child in output.data.children.iter().flatten() {
			session
				.cache_permissions(
					child.process.node.clone().into(),
					permissions.clone(),
					None,
					None,
				)
				.await;
		}
	}

	pub(super) async fn cache_process_get_permissions(
		session: &Session,
		id: &tg::process::Id,
		authorization: tangram_server_core::authorization::Output,
		output: &tg::process::get::Output,
	) -> tg::Result<()> {
		Self::cache_process_children(session, output).await;

		let permissions = authorization.permissions;
		let data = &output.data;
		let command = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeCommandObjects,
		));
		let error = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeErrorObjects,
		));
		let log = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeLogObjects,
		));
		let output = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeOutputObjects,
		));

		// Collect the objects of the permitted fields.
		let mut objects = BTreeSet::new();
		if command {
			objects.extend(data.command.objects().into_iter().map(|object| object.node));
		}
		if error && let Some(error) = &data.error {
			match &error.node {
				tg::Either::Left(data) => data.children(&mut objects),
				tg::Either::Right(id) => {
					objects.insert(id.clone().into());
				},
			}
		}
		if log && let Some(log) = &data.log {
			objects.insert(log.node.clone().into());
		}
		if output && let Some(output) = &data.output {
			output.node.children(&mut objects);
		}

		Self::cache_process_objects(session, id, objects).await
	}

	pub(crate) async fn cache_process_outcome_permissions(
		session: &Session,
		id: &tg::process::Id,
		permissions: tg::authorization::permission::process::Set,

		outcome: &tg::process::outcome::Data,
	) -> tg::Result<()> {
		let error =
			permissions.contains(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS);
		let output =
			permissions.contains(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS);

		// Collect the objects of the permitted outcome fields.
		let mut objects = BTreeSet::new();
		if error && let Some(error) = &outcome.error {
			match error {
				tg::Either::Left(data) => data.children(&mut objects),
				tg::Either::Right(error) => {
					objects.insert(error.node.clone().into());
				},
			}
		}
		if output && let Some(output) = &outcome.output {
			output.children(&mut objects);
		}

		Self::cache_process_objects(session, id, objects).await
	}

	pub(crate) async fn cache_process_objects(
		session: &Session,
		id: &tg::process::Id,
		objects: BTreeSet<tg::object::Id>,
	) -> tg::Result<()> {
		if objects.is_empty() {
			return Ok(());
		}
		let mut permissions = tg::authorization::permission::object::Set::NODE;
		permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
		let permissions = tg::authorization::permission::Set::Object(permissions);
		// Check storage in the same batch to determine which uploads are still in progress.
		let storage = tg::storage::Set::Object(tg::object::storage::Set::SUBTREE);
		let objects = objects.into_iter().collect::<Vec<_>>();
		let args = objects
			.iter()
			.map(|object| (object.clone(), permissions, storage))
			.collect::<Vec<_>>();
		let subject = tg::authorization::Subject::Process(id.clone());
		let outputs = session
			.verify_batch_with_subject_without_search(args, permissions.empty_like(), subject)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to verify the process objects"))?;

		for (object, output) in std::iter::zip(objects, outputs) {
			// Keep the sync available to the reader until the process's objects are stored.
			let principal = tg::Principal::Process(id.clone());
			if session.context.principal != principal && !output.storage.contains(storage) {
				let key = tangram_server_core::authorization::cache::Key {
					principal,
					resource: object.clone().into(),
				};
				let server = &session.server;
				for entry in server
					.authorization_cache
					.get(&key, server.clock.unix_timestamp())
					.await
				{
					if let Some(sync) = entry.sync {
						session
							.cache_permissions(
								key.resource.clone(),
								entry.permissions,
								Some(sync),
								Some(entry.expires_at),
							)
							.await;
					}
				}
			}
			if output.permissions.is_empty() {
				continue;
			}
			session
				.cache_permissions(
					object.clone().into(),
					output.permissions.iter().collect(),
					None,
					output.expires_at,
				)
				.await;
		}

		Ok(())
	}
}
