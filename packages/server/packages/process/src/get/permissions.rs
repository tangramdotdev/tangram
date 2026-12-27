use {
	crate::Component,
	std::collections::BTreeSet,
	tangram_client::{authorization::permission::process::Permission, prelude::*},
	tangram_server_core::{Session, authorization::cache},
	tg::process::data::CommandExt as _,
};

impl Component {
	pub(super) async fn cache_process_get_permissions(
		session: &Session,
		id: &tg::process::Id,
		permissions: tg::authorization::permission::Set,
		output: &tg::process::get::Output,
	) -> tg::Result<()> {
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
			objects.extend(data.command.objects());
		}
		if error && let Some(error) = &data.error {
			match error {
				tg::Either::Left(data) => data.children(&mut objects),
				tg::Either::Right(id) => {
					objects.insert(id.clone().into());
				},
			}
		}
		if log && let Some(log) = &data.log {
			objects.insert(log.clone().into());
		}
		if output && let Some(output) = &data.output {
			output.children(&mut objects);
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
					objects.insert(error.clone().into());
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
		// Pass along the sync until the process's permissions and the storage of its objects are proven.
		let storage = tg::storage::Set::Object(tg::object::storage::Set::SUBTREE);
		let principal = tg::Principal::Process(id.clone());
		let args = objects.iter().map(|object| {
			let arg = tangram_server_core::verify::Arg::new(object.clone())
				.optional(permissions)
				.storage(storage)
				.search(false)
				.syncs(false);
			(principal.to_subject(), arg)
		});
		let outputs = session
			.server
			.verify_batch(session.context.origin, args)
			.await
			.map_err(|error| tg::error!(!error,%id,"failed to verify the process objects"))?;
		for (object, mut output) in std::iter::zip(objects, outputs) {
			let proven =
				output.permissions.contains(permissions) && output.storage.contains(storage);
			let arg = if session.context.principal != principal && !proven {
				output.insert_subject_condition(&principal);
				cache::Arg::from_verification(object.clone(), &output)
			} else {
				cache::Arg::new(object.clone(), output.permissions.iter())
					.expires_at(output.expires_at)
			};
			session.cache_permissions(arg).await;
		}

		Ok(())
	}
}
