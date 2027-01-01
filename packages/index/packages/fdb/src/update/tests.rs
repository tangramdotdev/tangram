use {
	super::{Index, Key, Kind},
	crate::tests::{directory, put},
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

mod clean;
mod permission;
mod storage;

#[tokio::test]
async fn propagation_preserves_the_wait_version() {
	run(async |index| {
		// Establish a directory chain whose metadata is incomplete until the leaf arrives.
		let mut leaf = directory(&[]);
		let middle = directory(&[("leaf", leaf.id.clone())]);
		let top = directory(&[("middle", middle.id.clone())]);
		put(index, vec![top.clone(), middle]).await;
		drain(index).await;
		assert_eq!(count(index, &top.id).await, None);

		// Put the complete leaf.
		leaf.metadata.subtree = tg::object::metadata::Subtree {
			count: Some(1),
			depth: Some(1),
			size: Some(leaf.metadata.node.size),
			solvable: Some(false),
			solved: Some(true),
		};
		leaf.cached = true;
		leaf.storage.insert(tg::object::storage::Set::SUBTREE);
		put(index, vec![leaf]).await;
		let cutoff = index.get_transaction_id().await.unwrap();

		// Waiting must include every ancestor until the top directory is complete.
		for _ in 0..100 {
			if count(index, &top.id).await.is_some() {
				break;
			}
			let oldest = index
				.try_get_oldest_update_transaction_id(
					tangram_index::update::Kind::StorageAndMetadata,
					jiff::Timestamp::UNIX_EPOCH,
				)
				.await
				.unwrap();
			assert!(
				oldest.is_some_and(|version| version <= cutoff),
				"the wait cutoff lost its pending propagation: {oldest:?} > {cutoff}"
			);
			index
				.update(crate::tests::update_arg(
					tangram_index::update::Kind::StorageAndMetadata,
					1,
					0,
					2,
				))
				.await
				.unwrap();
		}
		assert_eq!(count(index, &top.id).await, Some(3));
		drain(index).await;
		let oldest = index
			.try_get_oldest_update_transaction_id(
				tangram_index::update::Kind::StorageAndMetadata,
				jiff::Timestamp::UNIX_EPOCH,
			)
			.await
			.unwrap();
		assert!(oldest.is_none());
	})
	.await;
}

#[tokio::test]
async fn older_propagation_through_a_completed_node_preserves_the_wait_version() {
	run(async |index| {
		// Establish a directory chain whose metadata is incomplete until the leaf arrives.
		let mut leaf = directory(&[]);
		let middle = directory(&[("leaf", leaf.id.clone())]);
		let top = directory(&[("middle", middle.id.clone())]);
		put(index, vec![top.clone(), middle.clone()]).await;
		drain(index).await;
		assert_eq!(count(index, &top.id).await, None);

		// Put the complete leaf.
		leaf.metadata.subtree = tg::object::metadata::Subtree {
			count: Some(1),
			depth: Some(1),
			size: Some(leaf.metadata.node.size),
			solvable: Some(false),
			solved: Some(true),
		};
		leaf.cached = true;
		leaf.storage.insert(tg::object::storage::Set::SUBTREE);
		put(index, vec![leaf]).await;
		let cutoff = index.get_transaction_id().await.unwrap();

		// Enqueue a newer put of the middle directory in the partition without the leaf's update.
		let entries = queue(index).await;
		let [(leaf_partition, _)] = entries.as_slice() else {
			panic!("expected one queued update");
		};
		let partition = 1 - leaf_partition;
		crate::run(&index.database, async |txn| {
			let key = crate::Key::Update(Key::StorageAndMetadataUpdate {
				id: tg::Either::Left(middle.id.clone()),
				partition,
				source: super::StorageAndMetadataSource::Put,
				version: foundationdb_tuple::Versionstamp::incomplete(0),
			});
			let key = Index::pack_with_versionstamp(&index.subspace, &key);
			txn.atomic_op(
				&key,
				&[],
				foundationdb::options::MutationType::SetVersionstampedKey,
			);
			Ok(ControlFlow::Break(()))
		})
		.await
		.unwrap();

		// Update the middle directory before the older leaf update, which completes it with the newer version.
		index
			.update(crate::tests::update_arg(
				tangram_index::update::Kind::StorageAndMetadata,
				1,
				partition,
				partition + 1,
			))
			.await
			.unwrap();

		// Waiting must include every ancestor until the top directory is complete.
		for _ in 0..100 {
			if count(index, &top.id).await.is_some() {
				break;
			}
			let entries = queue(index).await;
			let Some((partition, version)) = entries
				.into_iter()
				.min_by(|(_, left), (_, right)| left.cmp(right))
			else {
				panic!("the top directory is incomplete without a pending update");
			};
			let transaction_id = u64::from_be_bytes(version.as_bytes()[..8].try_into().unwrap());
			assert!(
				transaction_id <= cutoff,
				"the wait cutoff lost its pending propagation: {transaction_id} > {cutoff}"
			);
			index
				.update(crate::tests::update_arg(
					tangram_index::update::Kind::StorageAndMetadata,
					1,
					partition,
					partition + 1,
				))
				.await
				.unwrap();
		}
		assert_eq!(count(index, &top.id).await, Some(3));
	})
	.await;
}

#[tokio::test]
async fn a_deep_chain_queued_in_one_batch_completes() {
	run(async |index| {
		// Put a chain of directories from the leaf up, one write each, so that every node is queued in one batch.
		let leaf = directory(&[]);
		let mut ids = vec![leaf.id.clone()];
		put(index, vec![leaf]).await;
		for _ in 1..32 {
			let child = ids.last().unwrap().clone();
			let parent = directory(&[("child", child)]);
			ids.push(parent.id.clone());
			put(index, vec![parent]).await;
		}

		// Drain the updates and verify that every directory is complete with its depth.
		drain(index).await;
		let objects = index.try_get_objects(&ids).await.unwrap();
		for (depth, object) in objects.into_iter().enumerate() {
			let object = object.unwrap();
			assert!(
				object.complete(),
				"the directory at depth {depth} is incomplete"
			);
			let count = u64::try_from(depth).unwrap() + 1;
			assert_eq!(object.metadata.subtree.count, Some(count));
			assert_eq!(object.metadata.subtree.depth, Some(count));
		}
	})
	.await;
}

#[tokio::test]
async fn a_wide_directory_queued_in_one_batch_with_its_children_completes() {
	run(async |index| {
		// Put a directory with distinct children in one write, so that the directory and its children are queued in one batch.
		let leaf = directory(&[]);
		let children = (0..1000)
			.map(|index| directory(&[(&format!("leaf{index}"), leaf.id.clone())]))
			.collect::<Vec<_>>();
		let names = (0..children.len())
			.map(|index| format!("child{index}"))
			.collect::<Vec<_>>();
		let entries = names
			.iter()
			.zip(&children)
			.map(|(name, child)| (name.as_str(), child.id.clone()))
			.collect::<Vec<_>>();
		let parent = directory(&entries);
		let mut objects = vec![parent.clone(), leaf.clone()];
		objects.extend(children.iter().cloned());
		put(index, objects).await;

		// Drain the updates and verify that every node is complete.
		drain(index).await;
		let ids = children
			.iter()
			.map(|child| child.id.clone())
			.chain([leaf.id, parent.id.clone()])
			.collect::<Vec<_>>();
		let objects = index.try_get_objects(&ids).await.unwrap();
		for (id, object) in ids.iter().zip(objects) {
			assert!(object.unwrap().complete(), "the object {id} is incomplete");
		}
		let expected = 2 * u64::try_from(children.len()).unwrap() + 1;
		assert_eq!(count(index, &parent.id).await, Some(expected));
	})
	.await;
}

#[tokio::test]
async fn duplicate_updates_are_idempotent() {
	run(async |index| {
		// Put a directory whose child is complete.
		let mut leaf = directory(&[]);
		leaf.metadata.subtree = tg::object::metadata::Subtree {
			count: Some(1),
			depth: Some(1),
			size: Some(leaf.metadata.node.size),
			solvable: Some(false),
			solved: Some(true),
		};
		leaf.cached = true;
		leaf.storage.insert(tg::object::storage::Set::SUBTREE);
		let parent = directory(&[("leaf", leaf.id.clone())]);
		put(index, vec![leaf, parent.clone()]).await;

		// Enqueue duplicate updates for the directory.
		let id = tg::Either::Left(parent.id.clone());
		for _ in 0..4 {
			crate::run(&index.database, async |txn| {
				Index::enqueue_update(
					txn,
					&index.subspace,
					&id,
					super::StorageAndMetadataSource::Put,
					2,
				);
				Ok(ControlFlow::Break(()))
			})
			.await
			.unwrap();
		}
		drain(index).await;
		assert_eq!(count(index, &parent.id).await, Some(2));
	})
	.await;
}

#[tokio::test]
async fn updates_of_a_node_share_its_partition() {
	run(async |index| {
		// Enqueue two updates for the same directory in separate transactions.
		let partition_total = 4;
		let id = tg::Either::Left(directory(&[]).id);
		for _ in 0..2 {
			crate::run(&index.database, async |txn| {
				Index::enqueue_update(
					txn,
					&index.subspace,
					&id,
					super::StorageAndMetadataSource::Put,
					partition_total,
				);
				Ok(ControlFlow::Break(()))
			})
			.await
			.unwrap();
		}

		// Both updates must be in the partition of the directory's ID.
		let entries = queue(index).await;
		let tg::Either::Left(object) = &id else {
			unreachable!()
		};
		let partition = Index::partition_for_id(object.to_bytes().as_ref(), partition_total);
		let partitions = entries
			.iter()
			.map(|(partition, _)| *partition)
			.collect::<Vec<_>>();
		assert_eq!(partitions, vec![partition, partition]);
	})
	.await;
}

#[tokio::test]
async fn permission_updates_propagate_through_a_batch() {
	run(async |index| {
		let mut child = directory(&[]);
		let mut parent = directory(&[("child", child.id.clone())]);
		let subject = tg::authorization::Subject::User(tg::user::Id::new());
		let node = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		for object in [&mut parent, &mut child] {
			let arg = tangram_index::permission::put::Arg {
				created_at: 0,
				permissions: node.into(),
				resource: object.id.clone().into(),
				source: tangram_index::permission::Source::Direct {
					expires_at: Some(4_000_000_000),
				},
				subject: subject.clone(),
				time_to_touch: None,
				version: None,
			};
			object.permissions.push(arg);
		}
		let arg = tangram_index::permission::get::Arg {
			resource: parent.id.clone().into(),
			subject,
		};
		put(index, vec![parent, child]).await;
		drain(index).await;

		// Drain the batch and any updates that the child enqueued for the parent.
		for _ in 0..10 {
			let update =
				crate::tests::update_arg(tangram_index::update::Kind::Permission, 1024, 0, 2);
			if index.update(update).await.unwrap().count == 0 {
				let permissions = index.get_permissions(&[arg]).await.unwrap();
				let subtree = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				);
				assert!(permissions[0].permissions.contains(&subtree));
				return;
			}
		}
		panic!("the permission updates did not drain");
	})
	.await;
}

#[tokio::test]
async fn aggregation_carries_storage_forward_for_each_account() {
	run(async |index| {
		let accounts = [1, 2].map(|count| {
			(
				tangram_index::usage::Account::User(tg::user::Id::new()),
				count,
			)
		});
		crate::run(&index.database, async |txn| {
			for (account, count) in &accounts {
				for hour in [0, 7200] {
					Index::add_usage_delta(
						txn,
						&index.subspace,
						account,
						hour,
						tangram_index::usage::DeltaKind::ObjectCount,
						*count,
						0,
					);
				}
			}
			Ok(ControlFlow::Break(()))
		})
		.await
		.unwrap();

		// The first hour queues the missing middle hour before the last hour can use its total.
		let mut arg =
			crate::tests::update_arg(tangram_index::update::Kind::UsageAggregation, 6, 0, 1);
		arg.now = jiff::Timestamp::from_second(10800).unwrap();
		arg.delta_time_to_live = std::time::Duration::from_hours(24);
		index.update(arg).await.unwrap();
		let period = tangram_index::usage::Period::from_kind_and_start(
			tangram_index::usage::PeriodKind::Hour,
			7200,
		)
		.unwrap();
		for (account, count) in &accounts {
			let aggregate = crate::run(&index.database, async |txn| {
				Index::try_get_usage_aggregate_with_transaction(
					txn,
					&index.subspace,
					account,
					0,
					period,
				)
				.await
			})
			.await
			.unwrap()
			.unwrap();
			assert_eq!(aggregate.object_count, i128::from(*count) * 2);
		}
	})
	.await;
}

fn process(id: tg::process::Id, command: tg::object::Id) -> tangram_index::process::put::Arg {
	tangram_index::process::put::Arg {
		account: None,
		boot: None,
		cached: false,
		captures: tangram_index::capture::Captures::default(),
		children: None,
		command: Some(vec![command.clone()]),
		command_id: command,
		data: None,
		error: None,
		id: id.clone(),
		location: None,
		log: None,
		metadata: tg::process::Metadata::default(),
		name: tg::Name::default(),
		output: None,
		parent: None,
		parent_process: None,
		permissions: Vec::new(),
		principal: tg::Principal::Process(id),
		queue: None,
		sandbox: None,
		sequence: 0,
		storage: tg::process::storage::Set::NODE,
		strict: false,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	}
}

async fn run(test: impl AsyncFnOnce(&Index)) {
	let partition_totals = crate::PartitionTotals {
		cleaning: 2,
		permissions: 2,
		storage_and_metadata: 2,
		usage_aggregation: 1,
		usage_propagation: 2,
	};
	run_with_partition_totals(partition_totals, test).await;
}

async fn run_with_partition_totals(
	partition_totals: crate::PartitionTotals,
	test: impl AsyncFnOnce(&Index),
) {
	let Some(cluster) = tangram_tests_util::database::cluster() else {
		return;
	};
	let options = crate::Options {
		verification: crate::VerificationConfig { concurrency: 1 },
		cleaning_partition_total: partition_totals.cleaning,
		cluster,
		fragment_size: 16,
		permissions_partition_total: partition_totals.permissions,
		process_permission_time_to_touch: std::time::Duration::ZERO,
		instance: Some(format!(
			"index_update_test_{:032x}/",
			rand::random::<u128>()
		)),
		max_process_depth: None,
		object_permission_time_to_touch: std::time::Duration::ZERO,
		storage_and_metadata_partition_total: partition_totals.storage_and_metadata,
		read_batch_size: 1,
		read_concurrency: 4,
		read_queue_size: 256,
		storage_relation_batch_size: 1024,
		transaction_size_limit: None,
		usage_aggregation_partition_total: partition_totals.usage_aggregation,
		usage_propagation_partition_total: partition_totals.usage_propagation,
		write_concurrency: 1,
		write_queue_size: 64 * 1024 * 1024,
		write_batches: tangram_index::write::Batches::default(),
	};
	crate::tests::run(&options, test).await;
}

async fn count(index: &Index, id: &tg::object::Id) -> Option<u64> {
	index
		.try_get_objects(std::slice::from_ref(id))
		.await
		.unwrap()[0]
		.as_ref()
		.unwrap()
		.metadata
		.subtree
		.count
}

async fn drain(index: &Index) {
	for _ in 0..100 {
		if index
			.update(crate::tests::update_arg(
				tangram_index::update::Kind::StorageAndMetadata,
				1024,
				0,
				2,
			))
			.await
			.unwrap()
			.count
			== 0
		{
			return;
		}
	}
	panic!("the storage and metadata updates did not drain");
}

async fn queue(index: &Index) -> Vec<(u64, foundationdb_tuple::Versionstamp)> {
	crate::run(&index.database, async |txn| {
		let key_kind = crate::Kind::StorageAndMetadataUpdateVersion
			.to_i32()
			.unwrap();
		let prefix = Index::pack(&index.subspace, &(key_kind,));
		let range =
			foundationdb::RangeOption::from(&foundationdb_tuple::Subspace::from_bytes(prefix));
		let result = txn.get_range(&range, 1, false).await;
		let entries = crate::retry!(result);
		let mut output = Vec::new();
		for entry in entries {
			let crate::Key::Update(Key::StorageAndMetadataUpdate {
				partition, version, ..
			}) = Index::unpack(&index.subspace, entry.key())?
			else {
				return Err(tg::error!("unexpected key type"));
			};
			output.push((partition, version));
		}
		Ok(ControlFlow::Break(output))
	})
	.await
	.unwrap()
}
