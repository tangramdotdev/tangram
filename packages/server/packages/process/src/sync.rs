use {
	crate::Component, std::collections::BTreeSet, tangram_client::prelude::*,
	tangram_server_core::Session,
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
		for (object, output) in std::iter::zip(objects, outputs) {
			// The index checks the parent's child list before granting direct permissions.
			let sandbox = sandbox.as_ref().filter(|_| object.node.is_artifact());
			for recipient in std::iter::once(&process).chain(sandbox) {
				session
					.cache_sync_permissions_for(
						recipient,
						object.node.clone().into(),
						&output.syncs,
					)
					.await;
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
		let mut objects = BTreeSet::new();
		if let Some(error) = &data.error {
			match &error.node {
				tg::Either::Left(data) => data.children(&mut objects),
				tg::Either::Right(id) => {
					objects.insert(id.clone().into());
				},
			}
		}
		if let Some(log) = &data.log {
			objects.insert(log.node.clone().into());
		}
		if let Some(output) = &data.output {
			output.node.children(&mut objects);
		}
		Self::cache_sync_permissions(session, principal, objects, sync).await;
	}

	pub(super) async fn cache_sync_permissions(
		session: &Session,
		principal: &tg::Principal,
		objects: BTreeSet<tg::object::Id>,
		sync: &tg::sync::Key,
	) {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		for object in objects {
			let sync = tangram_server_core::authorization::cache::Sync {
				nonce: sync.nonce,
				principal: sync.principal.clone(),
				root: None,
				subject: principal.to_subject(),
			};
			session
				.cache_permissions_for(principal, object.into(), vec![subtree], Some(sync), None)
				.await;
		}
	}
}
