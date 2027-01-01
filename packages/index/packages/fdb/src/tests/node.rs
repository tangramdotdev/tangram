use {tangram_client::prelude::*, tangram_index::Index as _};

fn options() -> Option<crate::Options> {
	let cluster = tangram_tests_util::database::cluster()?;
	let options = options_with_cluster(cluster);
	Some(options)
}

fn options_with_cluster(cluster: std::path::PathBuf) -> crate::Options {
	crate::Options {
		cleaning_partition_total: 1,
		cluster,
		fragment_size: 16,
		instance: Some(format!("index_node_test_{:032x}/", rand::random::<u128>())),
		max_process_depth: None,
		object_permission_time_to_touch: std::time::Duration::ZERO,
		permissions_partition_total: 1,
		process_permission_time_to_touch: std::time::Duration::ZERO,
		read_batch_size: 4,
		read_concurrency: 4,
		read_queue_size: 256,
		storage_and_metadata_partition_total: 1,
		storage_relation_batch_size: 8,
		transaction_size_limit: None,
		usage_aggregation_partition_total: 1,
		usage_propagation_partition_total: 1,
		verification: crate::VerificationConfig { concurrency: 1 },
		write_concurrency: 1,
		write_queue_size: 64 * 1024 * 1024,
		write_batches: tangram_index::write::Batches::default(),
	}
}

#[tokio::test]
async fn deleting_replaced_nodes_preserves_the_replacement() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let group = tg::group::Id::new();
		let organization = tg::organization::Id::new();
		let tag = tg::tag::Id::new();
		let user = tg::user::Id::new();
		let specifier: tg::Specifier = "test".parse().unwrap();
		let nodes = vec![
			(
				tangram_index::Write::PutGroup(Box::new(tangram_index::group::put::Arg {
					groups: Vec::new(),
					id: group.clone(),
					parent: None,
					permissions: Vec::new(),
					specifier: specifier.clone(),
				})),
				tangram_index::Write::DeleteGroup(Box::new(tangram_index::group::delete::Arg {
					id: group,
				})),
			),
			(
				tangram_index::Write::PutOrganization(Box::new(
					tangram_index::organization::put::Arg {
						billing_ready: None,
						id: organization.clone(),
						specifier: specifier.clone(),
					},
				)),
				tangram_index::Write::DeleteOrganization(Box::new(
					tangram_index::organization::delete::Arg { id: organization },
				)),
			),
			(
				tangram_index::Write::PutTag(Box::new(tangram_index::tag::put::Arg {
					account: None,
					captures: tangram_index::capture::Captures::default(),
					id: tag.clone(),
					name: "test".to_owned(),
					parent: None,
					groups: Vec::new(),
					permissions: Vec::new(),
					specifier: specifier.clone(),
					target: tg::Either::Left(tg::file::Id::new(b"target").into()),
					touched_at: 0,
					version: "test".to_owned(),
				})),
				tangram_index::Write::DeleteTag(Box::new(tangram_index::tag::delete::Arg {
					id: tag,
				})),
			),
			(
				tangram_index::Write::PutUser(Box::new(tangram_index::user::put::Arg {
					billing_ready: None,
					id: user.clone(),
					specifier: specifier.clone(),
				})),
				tangram_index::Write::DeleteUser(Box::new(tangram_index::user::delete::Arg {
					id: user,
				})),
			),
		];
		for (put, delete) in nodes {
			let replacement = tg::group::Id::new();
			let arg = tangram_index::write::Arg {
				writes: vec![
					put,
					tangram_index::Write::PutGroup(Box::new(tangram_index::group::put::Arg {
						groups: Vec::new(),
						id: replacement.clone(),
						parent: None,
						permissions: Vec::new(),
						specifier: specifier.clone(),
					})),
					delete,
				],
			};
			index.write(arg).await.unwrap().unwrap();
			let ids = index
				.try_get_ids_for_specifiers(std::slice::from_ref(&specifier))
				.await
				.unwrap();
			assert_eq!(ids, vec![Some(replacement.clone().into())]);
			let arg = tangram_index::list::Arg {
				end: vec![0xff],
				limit: 10,
				parent: None,
				reverse: false,
				start: Vec::new(),
				restricted: false,
			};
			let children = index
				.list_children(vec![arg], &tg::Principal::Anonymous)
				.await
				.unwrap()
				.pop()
				.unwrap();
			assert_eq!(children.len(), 1);
			assert_eq!(children[0].id, tg::Id::from(replacement));
		}
	})
	.await;
}

#[tokio::test]
async fn renaming_a_tag_preserves_grant_visibility() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::tag::Id::new();
		let group = tg::group::Id::new();
		let permission = tg::authorization::Permission::Tag(
			tg::authorization::permission::tag::Permission::Read,
		);
		let grant = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: tg::authorization::permission::Set::from_permission(permission),
			resource: id.clone().into(),
			source: tangram_index::permission::Source::Grant,
			subject: tg::authorization::Subject::Public,
			time_to_touch: None,
			version: None,
		};
		let mut tag = tangram_index::tag::put::Arg {
			account: None,
			captures: tangram_index::capture::Captures::default(),
			groups: Vec::new(),
			id,
			name: "old".to_owned(),
			parent: None,
			permissions: vec![grant],
			specifier: "old".parse().unwrap(),
			target: tg::Either::Left(tg::file::Id::new(b"target").into()),
			touched_at: 0,
			version: "test".to_owned(),
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutTag(Box::new(tag.clone()))],
		};
		index.write(arg).await.unwrap().unwrap();

		// Move the tag without changing its grants.
		let parent = tangram_index::group::put::Arg {
			groups: Vec::new(),
			id: group.clone(),
			parent: None,
			permissions: Vec::new(),
			specifier: "pkg".parse().unwrap(),
		};
		tag.groups.push(parent);
		tag.name = "new".to_owned();
		tag.parent = Some(group.clone().into());
		tag.permissions.clear();
		tag.specifier = "pkg/new".parse().unwrap();
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutTag(Box::new(tag))],
		};
		index.write(arg).await.unwrap().unwrap();

		// The grant reveals the new path and no longer reveals the old name.
		for (parent, expected) in [(None, "pkg"), (Some(group.into()), "pkg/new")] {
			let arg = tangram_index::list::Arg {
				end: vec![0xff],
				limit: 10,
				parent,
				reverse: false,
				start: Vec::new(),
				restricted: true,
			};
			let children = index
				.list_children(vec![arg], &tg::Principal::Anonymous)
				.await
				.unwrap()
				.pop()
				.unwrap();
			assert_eq!(children.len(), 1);
			assert_eq!(children[0].specifier.to_string(), expected);
		}
	})
	.await;
}
