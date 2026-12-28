use {
	crate::Component,
	std::collections::BTreeSet,
	tangram_client::{authorization::permission::process::Permission, prelude::*},
	tangram_server_core::{Session, verify},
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
		let mut received = BTreeSet::new();
		if command {
			objects.extend(data.command.objects());

			// The process received its command's objects from its creator.
			let principal = &session.context.principal;
			if matches!(principal, tg::Principal::Process(_)) && data.creator == *principal {
				received.clone_from(&objects);
			}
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

		Self::cache_process_objects(session, id, objects, Some(&received)).await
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

		Self::cache_process_objects(session, id, objects, None).await
	}

	pub(crate) async fn cache_process_objects(
		session: &Session,
		id: &tg::process::Id,
		objects: BTreeSet<tg::object::Id>,
		received: Option<&BTreeSet<tg::object::Id>>,
	) -> tg::Result<()> {
		if objects.is_empty() {
			return Ok(());
		}
		let principal = tg::Principal::Process(id.clone());
		let mut permissions = tg::authorization::permission::object::Set::NODE;
		permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
		let permissions = tg::authorization::permission::Set::Object(permissions);
		let storage = tg::storage::Set::Object(tg::object::storage::Set::SUBTREE);
		let args = objects.into_iter().map(|object| {
			verify::Arg::new(object)
				.optional(permissions)
				.storage(storage)
		});
		session
			.handoff_permissions(
				&principal,
				&session.context.principal,
				None,
				args,
				None,
				received,
			)
			.await
			.map_err(|error| tg::error!(!error,%id,"failed to verify the process objects"))
	}
}
