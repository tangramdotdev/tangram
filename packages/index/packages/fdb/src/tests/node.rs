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
		instance: Some(format!("index_node_test_{:032x}/", rand::random::<u128>())),
		max_process_depth: None,
		object_permission_time_to_touch: std::time::Duration::ZERO,
		permissions_partition_total: 1,
		process_data_fragment_size: 16,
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
		write_transaction_size: 1024 * 1024,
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
				subject: None,
			};
			let children = index.list_children(arg).await.unwrap();
			assert_eq!(children.len(), 1);
			assert_eq!(children[0].id, tg::Id::from(replacement));
		}
	})
	.await;
}
