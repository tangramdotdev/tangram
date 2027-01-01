use {super::super::Index, futures::future, tangram_client::prelude::*};

// Use four workers, so that the read tasks run in parallel.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_verifications_return_the_same_output() {
	let Some(cluster) = tangram_tests_util::database::cluster() else {
		return;
	};
	let options = crate::Options {
		cleaning_partition_total: 1,
		cluster,
		fragment_size: 16,
		instance: Some(format!(
			"index_reader_test_{:032x}/",
			rand::random::<u128>()
		)),
		max_process_depth: None,
		object_permission_time_to_touch: std::time::Duration::ZERO,
		permissions_partition_total: 1,
		process_permission_time_to_touch: std::time::Duration::ZERO,
		read_batch_size: 4,
		read_concurrency: 64,
		read_queue_size: 256,
		storage_and_metadata_partition_total: 1,
		storage_relation_batch_size: 8,
		transaction_size_limit: None,
		usage_aggregation_partition_total: 1,
		usage_propagation_partition_total: 1,
		verification: crate::VerificationConfig { concurrency: 64 },
		write_concurrency: 1,
		write_queue_size: 64 * 1024 * 1024,
		write_batches: tangram_index::write::Batches::default(),
	};
	super::run(&options, async |index| {
		// Create a tree that has a subtree grant and a resource tree whose subtree is not granted.
		let leaf = super::directory(&[]);
		let (granted, granted_objects) = tree("granted", 8, 8, &leaf.id);
		let (resource, resource_objects) = tree("resource", 8, 8, &leaf.id);
		let objects = [vec![leaf], granted_objects, resource_objects].concat();
		super::put(index, objects).await;
		drain(index).await;

		// Request the subtree permission on the resource while holding only its node permission, so that verification evaluates the resource's subtree.
		let mut set = tg::authorization::permission::object::Set::empty();
		set.insert(tg::authorization::permission::object::Set::NODE);
		set.insert(tg::authorization::permission::object::Set::SUBTREE);
		let permissions = tg::authorization::permission::Set::Object(set);
		let entries = vec![
			entry(
				&granted,
				tg::authorization::permission::object::Permission::Subtree,
			),
			entry(
				&resource,
				tg::authorization::permission::object::Permission::Node,
			),
		];
		let arg = tangram_server_verification::Arg {
			entries,
			requested: permissions,
			required: permissions,
			resource: tg::Selector::Id(resource.into()),
			subject: None,
		};
		let args = [arg];
		let config = tangram_index::verify::Config::default();
		let principal = tg::Principal::User(tg::user::Id::new());

		// Verify concurrent copies of the request, which share the read tasks.
		let count = 64;
		let outputs =
			future::join_all((0..count).map(|_| {
				tangram_server_verification::verify_batch(index, &args, config, &principal)
			}))
			.await;

		// Check that each verification denies the subtree permission and preserves the node permission.
		let permissions = tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		);
		for output in outputs {
			let output = output.expect("the verification returned an error");
			assert_eq!(output.len(), 1);
			assert_eq!(
				output[0].outcome,
				tangram_index::verify::Outcome::Unsatisfied
			);
			assert_eq!(output[0].permissions, permissions);
		}
	})
	.await;
}

fn tree(
	name: &str,
	directories: usize,
	leaves: usize,
	leaf: &tg::object::Id,
) -> (tg::object::Id, Vec<tangram_index::object::put::Arg>) {
	let mut objects = Vec::new();
	let mut children = Vec::new();
	for directory_index in 0..directories {
		let mut entries = Vec::new();
		for leaf_index in 0..leaves {
			let entry = format!("{name}_{directory_index}_{leaf_index}");
			let object = super::directory(&[(&entry, leaf.clone())]);
			entries.push((leaf_index.to_string(), object.id.clone()));
			objects.push(object);
		}
		let entries = entries
			.iter()
			.map(|(name, id)| (name.as_str(), id.clone()))
			.collect::<Vec<_>>();
		let directory = super::directory(&entries);
		children.push((directory_index.to_string(), directory.id.clone()));
		objects.push(directory);
	}
	let children = children
		.iter()
		.map(|(name, id)| (name.as_str(), id.clone()))
		.collect::<Vec<_>>();
	let root = super::directory(&children);
	let id = root.id.clone();
	objects.push(root);

	(id, objects)
}

fn entry(
	resource: &tg::object::Id,
	permission: tg::authorization::permission::object::Permission,
) -> (tg::Id, tangram_server_verification::Entry) {
	let permissions = vec![tg::authorization::Permission::Object(permission)];
	let resource = resource.clone().into();
	(
		resource,
		tangram_server_verification::Entry {
			condition: None,
			expires_at: i64::MAX,
			permissions,
		},
	)
}

async fn drain(index: &Index) {
	for _ in 0..100 {
		let output = index
			.update(crate::tests::update_arg(
				tangram_index::update::Kind::StorageAndMetadata,
				1024,
				0,
				1,
			))
			.await
			.unwrap();
		if output.count == 0 {
			return;
		}
	}
	panic!("the storage and metadata updates did not drain");
}
