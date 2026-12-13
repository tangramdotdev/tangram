use {
	super::{Index, Key, Kind},
	crate::update::UsageKind,
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

#[tokio::test]
async fn storage_propagation_stops_at_known_leaves() {
	super::run(async |index| {
		index
			.start_usage(jiff::Timestamp::UNIX_EPOCH)
			.await
			.unwrap();

		// Leave the parents' subtree counts unknown until after accounting.
		let mut leaf = super::directory(&[]);
		leaf.metadata.subtree.count = Some(1);
		let left = super::directory(&[("left", leaf.id.clone())]);
		let right = super::directory(&[("right", leaf.id.clone())]);
		let size = leaf.metadata.node.size + left.metadata.node.size + right.metadata.node.size;
		super::put(index, vec![leaf.clone(), left.clone(), right.clone()]).await;

		// Reach the leaf through one parent at a time.
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		for parent in [left, right] {
			associate(index, &account, &parent.id, 0).await;
			let propagation = queue(index).await.pop().unwrap();
			step(index, &propagation).await;
			let put = queue(index).await.pop().unwrap();
			assert_eq!(node(&put), &leaf.id);
			step(index, &put).await;
			assert!(queue(index).await.is_empty());
		}

		// Charge the shared leaf only once.
		let usage = hour(index, &account, 0).await;
		assert_eq!((usage.object_count, usage.object_size), (3, size));
	})
	.await;
}

#[tokio::test]
async fn shared_storage_uses_the_earliest_attachment_across_pages() {
	for batch_size in [1, 1024] {
		super::run(async |index| {
			index
				.start_usage(jiff::Timestamp::UNIX_EPOCH)
				.await
				.unwrap();

			// Put the shared child beyond the first page of the wide directory.
			let leaf = super::directory(&[]);
			let mut children = Vec::from_fn(12, |i| {
				super::directory(&[(&format!("leaf_{i}"), leaf.id.clone())])
			});
			children.sort_by_key(|child| child.id.to_bytes());
			let names = (0..children.len())
				.map(|i| format!("c{i}"))
				.collect::<Vec<_>>();
			let entries = names
				.iter()
				.zip(&children)
				.map(|(name, child)| (name.as_str(), child.id.clone()))
				.collect::<Vec<_>>();
			let wide = super::directory(&entries);
			let shared = children.last().unwrap().id.clone();
			let narrow = super::directory(&[("shared", shared.clone())]);
			let size = wide.metadata.node.size
				+ leaf.metadata.node.size
				+ children
					.iter()
					.map(|child| child.metadata.node.size)
					.sum::<u64>();
			children.extend([leaf, wide.clone(), narrow.clone()]);
			super::put(index, children).await;
			super::drain(index).await;

			// Charge the same child through two roots in different hours.
			for reverse in [false, true] {
				let account = tangram_index::usage::Account::User(tg::user::Id::new());
				let mut roots = [(&wide.id, 0), (&narrow.id, 3600)];
				if reverse {
					roots.reverse();
				}
				for (id, at) in roots {
					associate(index, &account, id, at).await;
					if reverse {
						drain(index).await;
						let _ = hour(index, &account, 3600).await;
					}
				}
				for _ in 0..200 {
					let arg = crate::tests::update_arg(
						tangram_index::update::Kind::UsagePropagation,
						batch_size,
						0,
						2,
					);
					if index.update(arg).await.unwrap().count == 0 {
						break;
					}
				}
				assert!(queue(index).await.is_empty());
				let stored = entry(index, &account, &shared).await.unwrap();
				assert_eq!(stored.touched_at, 0);
				let first = hour(index, &account, 0).await;
				assert_eq!((first.object_count, first.object_size), (14, size));
				let second = hour(index, &account, 3600).await;
				assert_eq!(
					(second.object_count, second.object_size),
					(15, size + narrow.metadata.node.size)
				);
			}
		})
		.await;
	}
}

#[tokio::test]
async fn expired_storage_adjustments_preserve_the_later_charge() {
	super::run(async |index| {
		index
			.start_usage(jiff::Timestamp::UNIX_EPOCH)
			.await
			.unwrap();
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		let leaf = super::directory(&[]);
		let root = super::directory(&[("child", leaf.id.clone())]);
		super::put(index, vec![leaf.clone(), root.clone()]).await;
		super::drain(index).await;
		associate(index, &account, &leaf.id, 0).await;
		associate(index, &account, &root.id, 7200).await;
		drain(index).await;
		let first = hour(index, &account, 0).await;
		let second = hour(index, &account, 3600).await;
		let third = hour(index, &account, 7200).await;
		assert_eq!(
			(first.object_count, second.object_count, third.object_count),
			(1, 1, 2)
		);

		// Deliver an earlier attachment after the first hour has expired.
		associate(index, &account, &root.id, 0).await;
		drain(index).await;
		let mut arg =
			crate::tests::update_arg(tangram_index::update::Kind::UsageAggregation, 1, 0, 1);
		arg.now = jiff::Timestamp::from_second(10800).unwrap();
		arg.delta_time_to_live = std::time::Duration::from_hours(2);
		assert!(index.update(arg).await.unwrap().count > 0);
		assert_eq!(hour(index, &account, 0).await, first);
		let corrected = hour(index, &account, 3600).await;
		assert_eq!(
			(corrected.object_count, corrected.object_size),
			(third.object_count, third.object_size)
		);
		assert_eq!(hour(index, &account, 7200).await, third);
	})
	.await;
}

async fn hour(
	index: &Index,
	account: &tangram_index::usage::Account,
	at: i64,
) -> tangram_index::usage::Aggregate {
	let now = jiff::Timestamp::from_second(10800).unwrap();
	let mut arg = crate::tests::update_arg(tangram_index::update::Kind::UsageAggregation, 1, 0, 1);
	arg.now = now;
	arg.delta_time_to_live = std::time::Duration::from_hours(24);
	for _ in 0..100 {
		if index.update(arg.clone()).await.unwrap().count == 0 {
			let period = tangram_index::usage::Period::from_kind_and_start(
				tangram_index::usage::PeriodKind::Hour,
				at,
			)
			.unwrap();
			return index.get_usage(account, period, now).await.unwrap();
		}
	}
	panic!("the hourly updates did not drain");
}

#[tokio::test]
async fn coalesced_storage_puts_preserve_the_oldest_version() {
	super::run(async |index| puts(index, false).await).await;
}

#[tokio::test]
async fn late_storage_puts_preserve_the_oldest_version() {
	super::run(async |index| puts(index, true).await).await;
}

#[tokio::test]
async fn paginated_usage_updates_preserve_the_oldest_version() {
	super::run(pages).await;
}

#[tokio::test]
async fn completed_usage_updates_preserve_the_oldest_version() {
	super::run(async |index| {
		let leaf = super::directory(&[]);
		let middle = super::directory(&[("leaf", leaf.id.clone())]);
		super::put(index, vec![leaf.clone(), middle.clone()]).await;
		super::drain(index).await;
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		associate(index, &account, &middle.id, 0).await;
		let old = queue(index).await.pop().unwrap();
		let kind = Kind::Usage(UsageKind::Propagate {
			account: account.clone(),
			touched_at: 0,
		});
		enqueue(index, &middle.id, &kind, None).await;
		let entries = queue(index).await;
		let newer = entries.iter().max_by_key(|key| version(key)).unwrap();
		step(index, newer).await;
		step(index, &old).await;
		let entries = queue(index).await;
		assert!(
			entries
				.iter()
				.any(|key| node(key) == &leaf.id && version(key) == version(&old))
		);
		assert!(!associated(index, &account, &leaf.id).await);
		drain(index).await;
		assert!(associated(index, &account, &leaf.id).await);
	})
	.await;
}

#[tokio::test]
async fn touching_puts_a_missing_storage_entry_with_the_subtree_permission() {
	super::run(async |index| {
		let leaf = super::directory(&[]);
		let middle = super::directory(&[("leaf", leaf.id.clone())]);
		super::put(index, vec![leaf.clone(), middle.clone()]).await;
		super::drain(index).await;
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		let permissions = object_permissions(tg::authorization::permission::object::Set::SUBTREE);
		index
			.touch_objects_with_account(
				std::slice::from_ref(&middle.id),
				Some(&account),
				Some(std::slice::from_ref(&permissions)),
				1,
				std::time::Duration::ZERO,
			)
			.await
			.unwrap();
		drain(index).await;
		assert_eq!(
			entry(index, &account, &middle.id)
				.await
				.unwrap()
				.permissions,
			permissions
		);
		assert!(associated(index, &account, &leaf.id).await);
	})
	.await;
}

#[tokio::test]
async fn touching_puts_a_missing_storage_entry_with_the_node_permission() {
	super::run(async |index| {
		let leaf = super::directory(&[]);
		let middle = super::directory(&[("leaf", leaf.id.clone())]);
		super::put(index, vec![leaf.clone(), middle.clone()]).await;
		super::drain(index).await;
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		let permissions = object_permissions(tg::authorization::permission::object::Set::NODE);
		index
			.touch_objects_with_account(
				std::slice::from_ref(&middle.id),
				Some(&account),
				Some(std::slice::from_ref(&permissions)),
				1,
				std::time::Duration::ZERO,
			)
			.await
			.unwrap();
		drain(index).await;
		assert_eq!(
			entry(index, &account, &middle.id)
				.await
				.unwrap()
				.permissions,
			permissions
		);
		assert!(!associated(index, &account, &leaf.id).await);
	})
	.await;
}

#[tokio::test]
async fn touching_does_not_change_the_permissions_of_an_existing_storage_entry() {
	super::run(async |index| {
		let leaf = super::directory(&[]);
		let middle = super::directory(&[("leaf", leaf.id.clone())]);
		super::put(index, vec![leaf.clone(), middle.clone()]).await;
		super::drain(index).await;
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		associate(index, &account, &middle.id, 0).await;
		drain(index).await;
		let mut permissions = tg::authorization::permission::object::Set::NODE;
		permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
		let permissions = object_permissions(permissions);
		index
			.touch_objects_with_account(
				std::slice::from_ref(&middle.id),
				Some(&account),
				Some(std::slice::from_ref(&permissions)),
				10,
				std::time::Duration::ZERO,
			)
			.await
			.unwrap();
		drain(index).await;
		let entry = entry(index, &account, &middle.id).await.unwrap();
		assert_eq!(
			entry.permissions,
			object_permissions(tg::authorization::permission::object::Set::SUBTREE)
		);
		assert_eq!(entry.touched_at, 10);
	})
	.await;
}

#[tokio::test]
async fn touching_puts_a_missing_storage_entry_within_the_time_to_touch() {
	super::run(async |index| {
		let leaf = super::directory(&[]);
		super::put(index, vec![leaf.clone()]).await;
		super::drain(index).await;
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		let permissions = object_permissions(tg::authorization::permission::object::Set::SUBTREE);
		let objects = index
			.touch_objects_with_account(
				std::slice::from_ref(&leaf.id),
				Some(&account),
				Some(std::slice::from_ref(&permissions)),
				10,
				std::time::Duration::from_secs(100),
			)
			.await
			.unwrap();
		assert_eq!(objects[0].as_ref().unwrap().touched_at, 0);
		drain(index).await;
		assert!(associated(index, &account, &leaf.id).await);
	})
	.await;
}

#[tokio::test]
async fn touching_a_missing_object_with_permissions_reports_it_missing() {
	super::run(async |index| {
		let leaf = super::directory(&[]);
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		let permissions = object_permissions(tg::authorization::permission::object::Set::SUBTREE);
		let objects = index
			.touch_objects_with_account(
				std::slice::from_ref(&leaf.id),
				Some(&account),
				Some(std::slice::from_ref(&permissions)),
				10,
				std::time::Duration::ZERO,
			)
			.await
			.unwrap();
		assert!(objects[0].is_none());
		drain(index).await;
		assert!(!associated(index, &account, &leaf.id).await);
	})
	.await;
}

#[tokio::test]
async fn concurrent_parents_propagate_to_a_shared_child() {
	super::run(async |index| {
		let leaf = super::directory(&[]);
		let child = super::directory(&[("leaf", leaf.id.clone())]);
		let left = super::directory(&[("left", child.id.clone())]);
		let right = super::directory(&[("right", child.id.clone())]);
		super::put(
			index,
			vec![left.clone(), right.clone(), child.clone(), leaf.clone()],
		)
		.await;
		super::drain(index).await;

		// Queue a node permission for the child while its parents propagate subtree permissions.
		let account = tangram_index::usage::Account::User(tg::user::Id::new());
		associate(index, &account, &left.id, 0).await;
		associate(index, &account, &right.id, 0).await;
		let kind = Kind::Usage(UsageKind::Put {
			account: account.clone(),
			permissions: object_permissions(tg::authorization::permission::object::Set::NODE),
			touched_at: 0,
		});
		enqueue(index, &child.id, &kind, None).await;
		drain(index).await;
		assert!(associated(index, &account, &leaf.id).await);
	})
	.await;
}

async fn puts(index: &Index, late: bool) {
	// Two directory roots reach the same account through a shared middle directory.
	let leaf = super::directory(&[]);
	let middle = super::directory(&[("leaf", leaf.id.clone())]);
	let first = super::directory(&[("first", middle.id.clone())]);
	let second = super::directory(&[("second", middle.id.clone())]);
	super::put(
		index,
		vec![leaf.clone(), middle.clone(), first.clone(), second.clone()],
	)
	.await;
	super::drain(index).await;
	let account = tangram_index::usage::Account::User(tg::user::Id::new());
	associate(index, &account, &first.id, 0).await;
	let old = queue(index).await.pop().unwrap();
	let old_version = version(&old).clone();
	if !late {
		step(index, &old).await;
	}
	let cutoff = index.get_transaction_id().await.unwrap();
	associate(index, &account, &second.id, i64::from(late)).await;
	let entries = queue(index).await;
	let newer = entries.iter().find(|key| node(key) == &second.id).unwrap();
	assert!(u64::from_be_bytes(version(newer).as_bytes()[..8].try_into().unwrap()) > cutoff);
	step(index, newer).await;
	let entries = queue(index).await;
	let newer = entries
		.iter()
		.filter(|key| node(key) == &middle.id)
		.max_by_key(|key| version(key))
		.unwrap();
	step(index, newer).await;
	if late {
		step(index, &old).await;
	}
	let entries = queue(index).await;
	let old = entries.iter().find(|key| matches!(key, Key::UpdateVersion { kind: Kind::Usage(UsageKind::Put { .. }), version: value, .. } if *value == old_version)).unwrap();
	step(index, old).await;
	assert!(!associated(index, &account, &leaf.id).await);
	let oldest = index
		.try_get_oldest_update_transaction_id(
			tangram_index::update::Kind::UsagePropagation,
			jiff::Timestamp::UNIX_EPOCH,
		)
		.await
		.unwrap();
	assert!(
		oldest.is_some_and(|version| version <= cutoff),
		"the storage wait lost its pending descendants: {oldest:?} > {cutoff}"
	);
	drain(index).await;
	assert!(associated(index, &account, &leaf.id).await);

	// A repeated old put must stop without walking the descendants again.
	enqueue(
		index,
		&middle.id,
		&Kind::Usage(UsageKind::Put {
			account: account.clone(),
			permissions: tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::SUBTREE,
			),
			touched_at: 0,
		}),
		Some(&old_version),
	)
	.await;
	let entry = queue(index).await.pop().unwrap();
	step(index, &entry).await;
	assert!(queue(index).await.is_empty());

	// Collect the account associations while retaining the cached objects.
	let ids = [leaf.id.clone(), middle.id, first.id.clone(), second.id];
	index
		.touch_objects_with_account(&ids, None, None, 100, std::time::Duration::ZERO)
		.await
		.unwrap();
	let arg = tangram_index::clean::Arg {
		batch_size: 100,
		max_object_touched_at: 1,
		max_process_touched_at: 1,
		max_sandbox_touched_at: 1,
		now: 1,
		partition_end: 2,
		partition_start: 0,
		time_to_touch: std::time::Duration::ZERO,
		usage: None,
	};
	for _ in 0..20 {
		let done = index.clean(arg.clone()).await.unwrap().done;
		drain(index).await;
		if done && !associated(index, &account, &leaf.id).await {
			break;
		}
	}
	assert!(
		index
			.try_get_objects(&ids)
			.await
			.unwrap()
			.iter()
			.all(Option::is_some)
	);
	for id in &ids {
		assert!(!associated(index, &account, id).await);
		let account = &account;
		crate::run(&index.database, async |txn| {
			for key in [
				Key::UsageUpdatePutVersion {
					account: account.clone(),
					id: tg::Either::Left(id.clone()),
				},
				Key::UsageUpdatePropagatedVersion {
					account: account.clone(),
					id: tg::Either::Left(id.clone()),
				},
			] {
				let value = crate::propagate!(
					Index::try_get_propagation_version(txn, &index.subspace, &key).await
				);
				assert!(value.is_none());
			}
			Ok(ControlFlow::Break(()))
		})
		.await
		.unwrap();
	}
	associate(index, &account, &first.id, 2).await;
	drain(index).await;
	assert!(associated(index, &account, &leaf.id).await);
}

async fn pages(index: &Index) {
	let leaf = super::directory(&[]);
	let children = Vec::from_fn(12, |i| {
		super::directory(&[(&format!("leaf_{i}"), leaf.id.clone())])
	});
	let entries = children
		.iter()
		.enumerate()
		.map(|(i, child)| (format!("child_{i}"), child.id.clone()))
		.collect::<Vec<_>>();
	let entries = entries
		.iter()
		.map(|(name, id)| (name.as_str(), id.clone()))
		.collect::<Vec<_>>();
	let middle = super::directory(&entries);
	let objects = children
		.iter()
		.cloned()
		.chain([leaf, middle.clone()])
		.collect();
	super::put(index, objects).await;
	super::drain(index).await;
	let account = tangram_index::usage::Account::User(tg::user::Id::new());
	associate(index, &account, &middle.id, 0).await;
	let old = queue(index).await.pop().unwrap();
	let cutoff = index.get_transaction_id().await.unwrap();
	let kind = Kind::Usage(UsageKind::Propagate {
		account: account.clone(),
		touched_at: 0,
	});
	enqueue(index, &middle.id, &kind, None).await;
	let entries = queue(index).await;
	let newer = entries.iter().max_by_key(|key| version(key)).unwrap();
	assert!(version(newer) > version(&old));
	step(index, newer).await;
	let entries = queue(index).await;
	let first_child = entries.iter().find(|key| node(key) != &middle.id).unwrap();
	let first_child = node(first_child).clone();
	step(index, &old).await;
	let entries = queue(index).await;
	assert!(
		entries
			.iter()
			.any(|key| node(key) == &first_child && version(key) == version(&old)),
		"the older traversal skipped the page already visited by the newer traversal"
	);
	let oldest = index
		.try_get_oldest_update_transaction_id(
			tangram_index::update::Kind::UsagePropagation,
			jiff::Timestamp::UNIX_EPOCH,
		)
		.await
		.unwrap();
	assert!(oldest.is_some_and(|version| version <= cutoff));
	// A newer queue marker must finish the remaining page at the older cursor version.
	step(index, newer).await;
	let entries = queue(index).await;
	for child in &children {
		assert!(
			entries
				.iter()
				.any(|key| node(key) == &child.id && version(key) == version(&old))
		);
	}
	drain(index).await;
	for child in children {
		assert!(associated(index, &account, &child.id).await);
	}
}

async fn associate(
	index: &Index,
	account: &tangram_index::usage::Account,
	object: &tg::object::Id,
	touched_at: i64,
) {
	let arg = tangram_index::usage::storage::put::ObjectArg {
		account: account.clone(),
		object: object.clone(),
		touched_at,
	};
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutAccountObject(Box::new(arg))],
	};
	index.write(arg).await.unwrap().unwrap();
}

async fn associated(
	index: &Index,
	account: &tangram_index::usage::Account,
	object: &tg::object::Id,
) -> bool {
	crate::run(&index.database, async |txn| {
		let key = crate::Key::Usage(crate::usage::Key::AccountObject {
			account: account.clone(),
			object: object.clone(),
		});
		let result = txn.get(&Index::pack(&index.subspace, &key), false).await;
		let value = crate::retry!(result);
		Ok(ControlFlow::Break(value.is_some()))
	})
	.await
	.unwrap()
}

async fn entry(
	index: &Index,
	account: &tangram_index::usage::Account,
	object: &tg::object::Id,
) -> Option<tangram_index::usage::storage::Entry> {
	crate::run(&index.database, async |txn| {
		let key = crate::Key::Usage(crate::usage::Key::AccountObject {
			account: account.clone(),
			object: object.clone(),
		});
		let result = txn.get(&Index::pack(&index.subspace, &key), false).await;
		let value = crate::retry!(result);
		let entry = value
			.map(|value| tangram_index::usage::storage::Entry::deserialize(&value))
			.transpose()?;
		Ok(ControlFlow::Break(entry))
	})
	.await
	.unwrap()
}

fn object_permissions(
	permissions: tg::authorization::permission::object::Set,
) -> tg::authorization::permission::Set {
	tg::authorization::permission::Set::Object(permissions)
}

async fn enqueue(
	index: &Index,
	object: &tg::object::Id,
	kind: &Kind,
	version: Option<&fdbt::Versionstamp>,
) {
	crate::run(&index.database, async |txn| {
		Index::enqueue_update_with_kind_at_version(
			txn,
			&index.subspace,
			&tg::Either::Left(object.clone()),
			kind,
			crate::update::Source::Put,
			2,
			version,
		);
		Ok(ControlFlow::Break(()))
	})
	.await
	.unwrap();
}

async fn step(index: &Index, selected: &Key) {
	// Fix the partition assignment while keeping every real commit versionstamp intact.
	let entries = queue(index).await;
	crate::run(&index.database, async |txn| {
		for entry in &entries {
			let Key::UpdateVersion {
				id, kind, version, ..
			} = entry
			else {
				unreachable!()
			};
			let selected = node(entry) == node(selected)
				&& version == self::version(selected)
				&& matches!(selected, Key::UpdateVersion { kind: selected_kind, .. } if kind == selected_kind);
			txn.clear(&Index::pack(
				&index.subspace,
				&crate::Key::Update(entry.clone()),
			));
			let key = Key::UpdateVersion {
				id: id.clone(),
				kind: kind.clone(),
				partition: u64::from(!selected),
				version: version.clone(),
			};
			txn.set(&Index::pack(&index.subspace, &crate::Key::Update(key)), &[]);
		}
		Ok(ControlFlow::Break(()))
	})
	.await
	.unwrap();
	assert_eq!(
		index
			.update(crate::tests::update_arg(
				tangram_index::update::Kind::UsagePropagation,
				1,
				0,
				1
			))
			.await
			.unwrap()
			.count,
		1
	);
}

async fn drain(index: &Index) {
	for _ in 0..100 {
		if index
			.update(crate::tests::update_arg(
				tangram_index::update::Kind::UsagePropagation,
				100,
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
	panic!("the usage updates did not drain");
}

async fn queue(index: &Index) -> Vec<Key> {
	crate::run(&index.database, async |txn| {
		let begin = Index::pack(&index.subspace, &(63i32,));
		let end = Index::pack(&index.subspace, &(64i32,));
		let range = fdb::RangeOption::from((begin.as_slice(), end.as_slice()));
		let result = txn.get_range(&range, 1, false).await;
		let entries = crate::retry!(result);
		let entries = entries
			.iter()
			.map(|entry| {
				let crate::Key::Update(key) = Index::unpack(&index.subspace, entry.key())? else {
					unreachable!()
				};
				Ok(key)
			})
			.collect::<tg::Result<Vec<_>>>()?;
		Ok(ControlFlow::Break(entries))
	})
	.await
	.unwrap()
}

fn node(key: &Key) -> &tg::object::Id {
	let Key::UpdateVersion {
		id: tg::Either::Left(id),
		..
	} = key
	else {
		unreachable!()
	};
	id
}

fn version(key: &Key) -> &fdbt::Versionstamp {
	let Key::UpdateVersion { version, .. } = key else {
		unreachable!()
	};
	version
}
