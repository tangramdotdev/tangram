use {
	crate::Component, std::collections::BTreeSet, tangram_client::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn cache_process_command_sync_permissions(
		session: &Session,
		recipient: &tg::Principal,
		principal: &tg::Principal,
		data: &tg::process::Data,
		sync: &tg::sync::Id,
	) {
		let objects = data
			.command
			.objects()
			.into_iter()
			.map(|object| object.node)
			.collect();
		Self::cache_sync_permissions(session, recipient, principal, objects, sync).await;
	}

	pub(crate) async fn cache_process_outcome_sync_permissions(
		session: &Session,
		principal: &tg::Principal,
		data: &tg::process::Data,
		sync: &tg::sync::Id,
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
		Self::cache_sync_permissions(session, principal, principal, objects, sync).await;
	}

	pub(super) async fn cache_sync_permissions(
		session: &Session,
		recipient: &tg::Principal,
		principal: &tg::Principal,
		objects: BTreeSet<tg::object::Id>,
		sync: &tg::sync::Id,
	) {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		for object in objects {
			let sync = tangram_server_core::authorization::cache::Sync {
				id: sync.clone(),
				root: None,
				subject: principal.to_subject(),
			};
			session
				.cache_permissions_for(recipient, object.into(), vec![subtree], Some(sync), None)
				.await;
		}
	}
}
