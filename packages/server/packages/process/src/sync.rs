use {
	crate::Component,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
	tangram_server_core::{Session, authorization::cache},
	tg::process::data::CommandExt as _,
};

impl Component {
	pub(crate) async fn cache_process_command_sync_permissions(
		session: &Session,
		source: &tg::Principal,
		id: &tg::process::Id,
		data: &tg::process::Data,
	) -> tg::Result<()> {
		let objects = data.command.objects();
		let args = objects.iter().map(|object| {
			let arg = tangram_server_core::verify::Arg::object_read(object.clone())
				.search(false)
				.syncs(false);
			(source.to_subject(), arg)
		});
		let outputs = session
			.server
			.verify_batch(session.context.origin, args)
			.await?;
		let process = tg::Principal::Process(id.clone());
		let sandbox = data.sandbox.clone().map(tg::Principal::Sandbox);
		for (object, mut output) in std::iter::zip(objects, outputs) {
			output.insert_subject_condition(source);
			// The index checks the parent's child list before granting direct permissions.
			let sandbox = sandbox.as_ref().filter(|_| object.is_artifact());
			for recipient in std::iter::once(&process).chain(sandbox) {
				let arg = cache::Arg::from_conditions(object.clone(), &output.conditions);
				session.server.cache_permissions(recipient, arg).await;
			}
		}
		Ok(())
	}

	pub(crate) async fn cache_process_outcome_sync_permissions(
		session: &Session,
		principal: &tg::Principal,
		data: &tg::process::Data,
		sync: &tg::sync::Key,
	) {
		let mut objects = Self::outcome_objects(data);
		if let Some(log) = &data.log {
			objects.insert(log.clone().into());
		}
		Self::cache_sync_permissions(session, principal, principal, objects, sync).await;
	}

	// A shortcut parent receives error and output objects, but not the child's log.
	pub(super) fn outcome_objects(data: &tg::process::Data) -> BTreeSet<tg::object::Id> {
		let mut objects = BTreeSet::new();
		if let Some(error) = &data.error {
			match error {
				tg::Either::Left(data) => data.children(&mut objects),
				tg::Either::Right(id) => {
					objects.insert(id.clone().into());
				},
			}
		}
		if let Some(output) = &data.output {
			output.children(&mut objects);
		}
		objects
	}

	pub(super) async fn cache_sync_permissions(
		session: &Session,
		recipient: &tg::Principal,
		principal: &tg::Principal,
		objects: BTreeSet<tg::object::Id>,
		sync: &tg::sync::Key,
	) {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		for object in objects {
			let condition = cache::Condition {
				root: None,
				subject: principal.to_subject(),
				sync: Some(sync.clone()),
			};
			let arg = cache::Arg::new(object, [subtree]).condition(condition);
			session.server.cache_permissions(recipient, arg).await;
		}
	}
}
