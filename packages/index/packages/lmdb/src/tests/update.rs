use {
	super::super::{Index, Key},
	std::collections::BTreeSet,
	tangram_client::prelude::*,
};

async fn drain_permission_updates(index: &Index) -> usize {
	let mut count = 0;
	loop {
		let output = index
			.update(crate::tests::update_arg(
				tangram_index::update::Kind::Permission,
				100,
			))
			.await
			.unwrap();
		if output.count == 0 {
			break;
		}
		count += output.count;
	}
	count
}

#[tokio::test]
async fn permanent_subtree_permissions_replace_materialized_permissions() {
	use tangram_index::permission::{Expiration, Source};

	let (_dir, index) = super::new_index();
	let log = object_id(0);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let node = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Node,
	);
	let subtree = object_subtree();
	put_log_object(&index, &log).await;

	// A leaf inherits its temporary node permission as a subtree permission.
	let mut arg = subtree_permission_arg(&log, &subject);
	arg.permissions = node.into();
	arg.source = Source::Direct {
		expires_at: Some(10),
	};
	index
		.put_permissions(std::slice::from_ref(&arg))
		.await
		.unwrap();
	drain_permission_updates(&index).await;
	assert_eq!(
		process_direct_value(&index, &log, &process, subtree).materialized,
		Some(Expiration::At(10))
	);

	// Capturing the subtree must still remove the obsolete materialized permission.
	arg.permissions.insert(subtree.into());
	arg.source = Source::Direct { expires_at: None };
	index.put_permissions(&[arg]).await.unwrap();
	drain_permission_updates(&index).await;
	for permission in [node, subtree] {
		let value = process_direct_value(&index, &log, &process, permission);
		assert_eq!(value.direct, Some(Expiration::Never));
		assert_eq!(value.materialized, None);
	}
}

#[tokio::test]
async fn direct_permissions_become_non_expiring_when_a_process_relationship_is_added() {
	let (_dir, index) = super::new_index();
	let command = object_id(0);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let subtree = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	index
		.put_permissions(&[tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: subtree.into(),
			resource: command.clone().into(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(10),
			},
			subject: subject.clone(),
			time_to_touch: None,
			version: None,
		}])
		.await
		.unwrap();
	drain_permission_updates(&index).await;

	index
		.write(tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(
				tangram_index::process::put::Arg {
					account: None,
					boot: None,
					cached: false,
					captures: tangram_index::capture::Captures::default(),
					children: None,
					command: Some(vec![command.clone()]),
					command_id: command.clone(),
					data: None,
					error: None,
					id: process.clone(),
					location: None,
					log: None,
					metadata: tg::process::Metadata::default(),
					name: tg::Name::default(),
					output: None,
					parent: None,
					parent_process: None,
					permissions: Vec::new(),
					principal: tg::Principal::Process(process.clone()),
					queue: None,
					sandbox: None,
					sequence: 0,
					storage: tg::process::storage::Set::NODE,
					strict: false,
					time_to_touch: std::time::Duration::ZERO,
					touched_at: 0,
				},
			))],
		})
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;

	let value = process_direct_value(&index, &command, &process, subtree);
	assert_eq!(
		value.direct,
		Some(tangram_index::permission::Expiration::Never)
	);
}

fn object_id(n: usize) -> tg::object::Id {
	tg::object::Id::new(tg::object::Kind::Blob, &n.to_le_bytes().to_vec().into())
}

fn process_direct_value(
	index: &Index,
	object: &tg::object::Id,
	process: &tg::process::Id,
	permission: tg::authorization::Permission,
) -> super::super::permission::PermissionSources {
	let transaction = index.env.read_txn().unwrap();
	let key = Key::Permission(super::super::permission::Key::ResourcePermission {
		resource: object.clone().into(),
		subject: tg::authorization::Subject::Process(process.clone()),
	});
	let key = Index::pack(&index.subspace, &key);
	let value = index.db.get(&transaction, &key).unwrap().unwrap();

	super::super::permission::PermissionValue::deserialize(value)
		.unwrap()
		.permissions
		.remove(&permission)
		.unwrap()
}

fn direct_permission_expiration_exists(
	index: &Index,
	object: &tg::object::Id,
	process: &tg::process::Id,
	permission: tg::authorization::Permission,
	expires_at: i64,
) -> bool {
	let transaction = index.env.read_txn().unwrap();
	let key = Key::Permission(super::super::permission::Key::PermissionExpiresAt {
		expires_at,
		permission,
		resource: object.clone().into(),
		source: super::super::permission::PermissionSource::Direct,
		subject: tg::authorization::Subject::Process(process.clone()),
	});
	let key = Index::pack(&index.subspace, &key);

	index.db.get(&transaction, &key).unwrap().is_some()
}

#[tokio::test]
async fn process_permissions_promote_to_non_expiring_direct_permissions() {
	let (_dir, index) = super::new_index();
	let child = object_id(1);
	let process = tg::process::Id::new();
	let unrelated = object_id(2);
	let wrapper = object_id(0);
	let put_object = |id: tg::object::Id, children| {
		tangram_index::Write::PutObject(Box::new(tangram_index::object::put::Arg {
			account: None,
			cached: false,
			checkout: None,
			children,
			id,
			metadata: tg::object::Metadata::default(),
			permissions: Vec::new(),
			put: [1; 16],
			storage: tg::object::storage::Set::NODE,
			time_to_touch: std::time::Duration::ZERO,
			touched_at: 0,
		}))
	};
	let node = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Node,
	);
	let subtree = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let subject = tg::authorization::Subject::Process(process.clone());
	index
		.write(tangram_index::write::Arg {
			writes: vec![
				put_object(child.clone(), BTreeSet::new()),
				put_object(unrelated.clone(), BTreeSet::new()),
				put_object(wrapper.clone(), BTreeSet::from([child.clone()])),
				tangram_index::Write::PutProcess(Box::new(tangram_index::process::put::Arg {
					account: None,
					boot: None,
					cached: false,
					captures: tangram_index::capture::Captures::default(),
					children: None,
					command: Some(vec![wrapper.clone()]),
					command_id: wrapper.clone(),
					data: None,
					error: None,
					id: process.clone(),
					location: None,
					log: None,
					metadata: tg::process::Metadata::default(),
					name: tg::Name::default(),
					output: None,
					parent: None,
					parent_process: None,
					permissions: Vec::new(),
					principal: tg::Principal::Process(process.clone()),
					queue: None,
					sandbox: None,
					sequence: 0,
					storage: tg::process::storage::Set::NODE,
					strict: false,
					time_to_touch: std::time::Duration::ZERO,
					touched_at: 0,
				})),
				tangram_index::Write::PutPermission(Box::new(
					tangram_index::permission::put::Arg {
						created_at: 0,
						permissions: node.into(),
						resource: wrapper.clone().into(),
						source: tangram_index::permission::Source::Direct { expires_at: None },
						subject: subject.clone(),
						time_to_touch: None,
						version: None,
					},
				)),
			],
		})
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;

	index
		.put_permissions(&[
			tangram_index::permission::put::Arg {
				created_at: 0,
				permissions: subtree.into(),
				resource: child.clone().into(),
				source: tangram_index::permission::Source::Direct {
					expires_at: Some(10),
				},
				subject: subject.clone(),
				time_to_touch: None,
				version: None,
			},
			tangram_index::permission::put::Arg {
				created_at: 0,
				permissions: subtree.into(),
				resource: unrelated.clone().into(),
				source: tangram_index::permission::Source::Direct {
					expires_at: Some(10),
				},
				subject: subject.clone(),
				time_to_touch: None,
				version: None,
			},
		])
		.await
		.unwrap();
	drain_permission_updates(&index).await;

	let child_value = process_direct_value(&index, &child, &process, subtree);
	assert_eq!(
		child_value.direct,
		Some(tangram_index::permission::Expiration::Never)
	);
	assert!(!direct_permission_expiration_exists(
		&index, &child, &process, subtree, 10,
	));
	let wrapper_value = process_direct_value(&index, &wrapper, &process, subtree);
	assert_eq!(
		wrapper_value.direct,
		Some(tangram_index::permission::Expiration::Never)
	);
	let unrelated_value = process_direct_value(&index, &unrelated, &process, subtree);
	assert_eq!(
		unrelated_value.direct,
		Some(tangram_index::permission::Expiration::At(10))
	);
	assert!(direct_permission_expiration_exists(
		&index, &unrelated, &process, subtree, 10,
	));

	index
		.delete_permissions(&[tangram_index::permission::delete::Arg {
			permissions: subtree.into(),
			resource: child.clone().into(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(10),
			},
			subject,
		}])
		.await
		.unwrap();
	drain_permission_updates(&index).await;

	let child_value = process_direct_value(&index, &child, &process, subtree);
	assert_eq!(
		child_value.direct,
		Some(tangram_index::permission::Expiration::Never)
	);
}

#[tokio::test]
async fn separates_update_queues() {
	let (_dir, index) = super::new_index();
	let id = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
	let id = tg::Either::Left(id);
	let user = tg::user::Id::new();

	let mut transaction = index.env.write_txn().unwrap();
	Index::enqueue_update_with_kind(
		&index.db,
		&index.subspace,
		&mut transaction,
		id.clone(),
		super::super::update::Kind::Permission(tg::authorization::Subject::User(user.clone())),
		super::super::update::Source::Put,
		None,
	)
	.unwrap();
	Index::enqueue_update(
		&index.db,
		&index.subspace,
		&mut transaction,
		id.clone(),
		super::super::update::Source::Put,
		None,
	)
	.unwrap();
	Index::enqueue_update_with_kind(
		&index.db,
		&index.subspace,
		&mut transaction,
		id,
		super::super::update::Kind::Usage(super::super::update::UsageKind::Put {
			account: tangram_index::usage::Account::User(user),
			permissions: tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::SUBTREE,
			),
			touched_at: 0,
		}),
		super::super::update::Source::Put,
		None,
	)
	.unwrap();
	transaction.commit().unwrap();

	for kind in [
		tangram_index::update::Kind::Permission,
		tangram_index::update::Kind::StorageAndMetadata,
		tangram_index::update::Kind::UsagePropagation,
	] {
		assert!(
			index
				.try_get_oldest_update_transaction_id(kind, jiff::Timestamp::UNIX_EPOCH)
				.await
				.unwrap()
				.is_some()
		);
	}

	let output = index
		.update(crate::tests::update_arg(
			tangram_index::update::Kind::StorageAndMetadata,
			100,
		))
		.await
		.unwrap();
	assert_eq!(output.count, 1);
	assert_eq!(
		index
			.try_get_oldest_update_transaction_id(
				tangram_index::update::Kind::StorageAndMetadata,
				jiff::Timestamp::UNIX_EPOCH
			)
			.await
			.unwrap(),
		None
	);
	assert!(
		index
			.try_get_oldest_update_transaction_id(
				tangram_index::update::Kind::Permission,
				jiff::Timestamp::UNIX_EPOCH
			)
			.await
			.unwrap()
			.is_some()
	);
	assert!(
		index
			.try_get_oldest_update_transaction_id(
				tangram_index::update::Kind::UsagePropagation,
				jiff::Timestamp::UNIX_EPOCH
			)
			.await
			.unwrap()
			.is_some()
	);

	let output = index
		.update(crate::tests::update_arg(
			tangram_index::update::Kind::Permission,
			100,
		))
		.await
		.unwrap();
	assert_eq!(output.count, 1);
	assert_eq!(
		index
			.try_get_oldest_update_transaction_id(
				tangram_index::update::Kind::Permission,
				jiff::Timestamp::UNIX_EPOCH
			)
			.await
			.unwrap(),
		None
	);
	assert!(
		index
			.try_get_oldest_update_transaction_id(
				tangram_index::update::Kind::UsagePropagation,
				jiff::Timestamp::UNIX_EPOCH
			)
			.await
			.unwrap()
			.is_some()
	);

	let output = index
		.update(crate::tests::update_arg(
			tangram_index::update::Kind::UsagePropagation,
			100,
		))
		.await
		.unwrap();
	assert_eq!(output.count, 1);
	assert_eq!(
		index
			.try_get_oldest_update_transaction_id(
				tangram_index::update::Kind::UsagePropagation,
				jiff::Timestamp::UNIX_EPOCH
			)
			.await
			.unwrap(),
		None
	);
}

#[tokio::test]
async fn shared_log_objects_do_not_materialize_permissions_on_unrelated_processes() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add processes that share the log object, recording the permission updates that each one causes.
	let mut processes = Vec::new();
	let mut counts = Vec::new();
	for _ in 0..4 {
		let process = tg::process::Id::new();
		let writes = put_process_with_log_writes(&process, &log, None);
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
		counts.push(drain_permission_updates(&index).await);
		processes.push(process);
	}

	// Verify that no process materializes a log permission on itself, whose permissions it has inherently, or on an unrelated process.
	for resource in &processes {
		for subject in &processes {
			let entries = process_permission_entries(&index, resource, subject);
			if resource == subject {
				assert!(!has_materialized_node_log_objects(&entries));
			} else {
				assert_eq!(entries, Vec::new());
			}
		}
	}

	// Verify that the permission updates for each added process do not grow with the number of processes that share the log object.
	assert!(
		counts.windows(2).all(|window| window[0] == window[1]),
		"{counts:?}"
	);

	// Verify that an unrelated process is still authorized to read the shared log without a materialized permission.
	let permissions = tg::authorization::permission::Set::from(node_log_objects());
	let arg = tangram_server_verification::Arg {
		entries: Vec::new(),
		requested: permissions,
		required: permissions,
		resource: tg::Selector::Id(processes[0].clone().into()),
		subject: None,
	};
	let principal = tg::Principal::Process(processes[3].clone());
	let output = tangram_server_verification::verify_batch(
		&index,
		&[arg],
		tangram_index::verify::Config::default(),
		&principal,
	)
	.await
	.unwrap();
	assert!(output[0].permissions.contains(permissions));
}

#[tokio::test]
async fn shared_log_objects_do_not_materialize_implied_permissions_for_a_parent() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add a parent and a child that share the log object, and give the parent a permission on the child.
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let writes = put_process_with_log_writes(&parent, &log, None);
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;
	let mut writes = put_process_with_log_writes(&child, &log, Some(&parent));
	let permission = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Parent,
		)
		.into(),
		resource: child.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: tg::authorization::Subject::Process(parent.clone()),
		time_to_touch: None,
		version: None,
	};
	writes.push(tangram_index::Write::PutPermission(Box::new(permission)));
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;

	// Verify that the parent does not materialize the child's log permission, which its parent permission implies.
	let entries = process_permission_entries(&index, &child, &parent);
	assert!(!has_materialized_node_log_objects(&entries));

	// Verify that the parent is still authorized to read the child's log.
	let permissions = tg::authorization::permission::Set::from(node_log_objects());
	let arg = tangram_server_verification::Arg {
		entries: Vec::new(),
		requested: permissions,
		required: permissions,
		resource: tg::Selector::Id(child.clone().into()),
		subject: None,
	};
	let principal = tg::Principal::Process(parent.clone());
	let output = tangram_server_verification::verify_batch(
		&index,
		&[arg],
		tangram_index::verify::Config::default(),
		&principal,
	)
	.await
	.unwrap();
	assert!(output[0].permissions.contains(permissions));
}

#[tokio::test]
async fn object_aspect_permissions_are_not_materialized_for_a_subject_with_a_parent_permission() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add a process on which a user has a parent permission, and give the user a subtree permission on the log object.
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	let mut writes = put_process_with_log_writes(&process, &log, None);
	writes.truncate(1);
	let parent = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Parent,
		)
		.into(),
		resource: process.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	};
	writes.push(tangram_index::Write::PutPermission(Box::new(parent)));
	let permission = subtree_permission_arg(&log, &subject);
	writes.push(tangram_index::Write::PutPermission(Box::new(permission)));
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;

	// Verify that the user does not materialize the log permission, which the parent permission implies.
	let entries = object_permission_entries_for_resource(&index, &process.clone().into(), &subject);
	assert!(!has_materialized_node_log_objects(&entries));
}

#[tokio::test]
async fn shared_child_objects_do_not_enqueue_permission_updates_for_unrelated_parents() {
	let (_dir, index) = super::new_index();
	let child = object_id(0);
	put_log_object(&index, &child).await;

	// Add parents that share the child object, each put by a different subject, recording the permission updates that each subject's child permission causes.
	let mut parents = Vec::new();
	let mut subjects = Vec::new();
	let mut counts = Vec::new();
	for n in 1..=4 {
		let parent = object_id(n);
		let subject = tg::authorization::Subject::User(tg::user::Id::new());
		let writes = put_parent_object_writes(&parent, &child, &subject);
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
		drain_permission_updates(&index).await;
		let permission = subtree_permission_arg(&child, &subject);
		index.put_permissions(&[permission]).await.unwrap();
		counts.push(drain_permission_updates(&index).await);
		parents.push(parent);
		subjects.push(subject);
	}

	// Verify that each subject materializes a subtree permission only on its own parent.
	for (resource, owner) in parents.iter().zip(&subjects) {
		for subject in &subjects {
			let entries = object_permission_entries(&index, resource, subject);
			if subject == owner {
				assert!(entries.iter().any(|entry| {
					entry.permission == object_subtree() && entry.materialized.is_some()
				}));
			} else {
				assert_eq!(entries, Vec::new());
			}
		}
	}

	// Verify that the permission updates for each added parent do not grow with the number of parents that share the child object.
	assert!(
		counts.windows(2).all(|window| window[0] == window[1]),
		"{counts:?}"
	);
}

#[tokio::test]
async fn object_aspect_permissions_materialize_the_longest_cover() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add a process whose log object the subject can read through two permissions with different expirations.
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	let mut writes = put_process_with_log_writes(&process, &log, None);
	writes.truncate(1);
	let node = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		)
		.into(),
		resource: process.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	};
	writes.push(tangram_index::Write::PutPermission(Box::new(node)));
	for expires_at in [100, 200] {
		let permission = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: object_subtree().into(),
			resource: log.clone().into(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(expires_at),
			},
			subject: subject.clone(),
			time_to_touch: None,
			version: None,
		};
		writes.push(tangram_index::Write::PutPermission(Box::new(permission)));
	}
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;

	// Verify that repeated updates keep the longest cover.
	for _ in 0..3 {
		enqueue_permission_update(&index, &process, &subject);
		drain_permission_updates(&index).await;
		let entries =
			object_permission_entries_for_resource(&index, &process.clone().into(), &subject);
		let materialized = entries
			.iter()
			.filter(|entry| entry.permission == node_log_objects())
			.filter_map(|entry| entry.materialized)
			.collect::<Vec<_>>();
		assert_eq!(
			materialized,
			vec![tangram_index::permission::Expiration::At(200)]
		);
	}
}

#[tokio::test]
async fn process_subtree_permissions_materialize_the_longest_cover() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add a process on which the subject has two node permissions with different expirations.
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	let mut writes = put_process_with_log_writes(&process, &log, None);
	writes.truncate(1);
	for expires_at in [100, 200] {
		let permission = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node,
			)
			.into(),
			resource: process.clone().into(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(expires_at),
			},
			subject: subject.clone(),
			time_to_touch: None,
			version: None,
		};
		writes.push(tangram_index::Write::PutPermission(Box::new(permission)));
	}
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;

	// Verify that repeated updates keep the longest cover.
	let subtree = tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::Subtree,
	);
	for _ in 0..3 {
		enqueue_permission_update(&index, &process, &subject);
		drain_permission_updates(&index).await;
		let entries =
			object_permission_entries_for_resource(&index, &process.clone().into(), &subject);
		let materialized = entries
			.iter()
			.filter(|entry| entry.permission == subtree)
			.filter_map(|entry| entry.materialized)
			.collect::<Vec<_>>();
		assert_eq!(
			materialized,
			vec![tangram_index::permission::Expiration::At(200)]
		);
	}
}

#[tokio::test]
async fn object_revocation_skips_only_the_process_itself() {
	// Exercise both ways of intersecting the log's processes and the subject's permissions.
	for extra in [0, 8] {
		let (_dir, index) = super::new_index();
		let log = object_id(0);
		put_log_object(&index, &log).await;
		let mut ids = [(); 3].map(|()| tg::process::Id::new());
		ids.sort();
		let subject = tg::authorization::Subject::Process(ids[1].clone());
		let mut permission = subtree_permission_arg(&log, &subject);
		permission.source = tangram_index::permission::Source::Direct { expires_at: None };
		let mut writes = vec![tangram_index::Write::PutPermission(Box::new(
			permission.clone(),
		))];
		for id in &ids {
			let mut process = process_with_log(id, &log, None);
			process
				.permissions
				.push(process_node_permission(id, subject.clone()));
			writes.push(tangram_index::Write::PutProcess(Box::new(process)));
		}
		for _ in 0..extra {
			let process = process_with_log(&tg::process::Id::new(), &log, None);
			writes.push(tangram_index::Write::PutProcess(Box::new(process)));
		}
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
		drain_permission_updates(&index).await;
		let covered = || {
			ids.each_ref().map(|id| {
				has_materialized_node_log_objects(&process_permission_entries(&index, id, &ids[1]))
			})
		};
		assert_eq!(covered(), [true, false, true]);

		// Only the log and the two other processes need updates.
		let arg = tangram_index::permission::delete::Arg {
			permissions: object_subtree().into(),
			resource: log.clone().into(),
			source: tangram_index::permission::Source::Direct { expires_at: None },
			subject: subject.clone(),
		};
		index.delete_permissions(&[arg]).await.unwrap();
		assert_eq!(drain_permission_updates(&index).await, 3);
		assert_eq!(covered(), [false, false, false]);

		index.put_permissions(&[permission]).await.unwrap();
		drain_permission_updates(&index).await;
		assert_eq!(covered(), [true, false, true]);
	}
}

#[tokio::test]
async fn child_revocation_still_updates_the_parents_own_subtree_permission() {
	use tg::authorization::{Permission, Subject, permission::process as proc};
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let subject = Subject::Process(parent.clone());
	let node = process_node_permission(&child, subject.clone());
	let delete = tangram_index::permission::delete::Arg {
		permissions: node.permissions,
		resource: node.resource.clone(),
		source: node.source,
		subject: node.subject.clone(),
	};
	let mut child_put = process_with_log(&child, &log, Some(&parent));
	child_put.children = Some(Vec::new());
	child_put.permissions.push(node);
	let mut parent_put = process_with_log(&parent, &log, None);
	parent_put
		.permissions
		.push(process_node_permission(&parent, subject));
	parent_put.children = Some(vec![tg::process::data::Child {
		cached: false,
		location: None,
		process: tg::Named::with_node(child),
	}]);
	let writes = vec![
		tangram_index::Write::PutProcess(Box::new(child_put)),
		tangram_index::Write::PutProcess(Box::new(parent_put)),
	];
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;
	let covered = || {
		process_permission_entries(&index, &parent, &parent)
			.iter()
			.any(|entry| {
				entry.permission == Permission::Process(proc::Permission::Subtree)
					&& entry.materialized.is_some()
			})
	};
	assert!(covered());
	index.delete_permissions(&[delete]).await.unwrap();
	drain_permission_updates(&index).await;
	assert!(!covered());
}

#[tokio::test]
async fn permission_updates_reach_a_shared_object_process_through_the_subject_permissions() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add processes that share the log object.
	let mut processes = Vec::new();
	for _ in 0..5 {
		let process = tg::process::Id::new();
		let writes = put_process_with_log_writes(&process, &log, None);
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
		drain_permission_updates(&index).await;
		processes.push(process);
	}

	// Give a user a node permission on one process, and then a subtree permission on the log object.
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	let permission = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		)
		.into(),
		resource: processes[2].clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	};
	index.put_permissions(&[permission]).await.unwrap();
	drain_permission_updates(&index).await;
	let permission = subtree_permission_arg(&log, &subject);
	index.put_permissions(&[permission]).await.unwrap();
	drain_permission_updates(&index).await;

	// Verify that the user materializes the log permission only on the process with the node permission.
	for (n, process) in processes.iter().enumerate() {
		let entries =
			object_permission_entries_for_resource(&index, &process.clone().into(), &subject);
		assert_eq!(has_materialized_node_log_objects(&entries), n == 2);
	}
}

#[tokio::test]
async fn permission_updates_reach_a_parent_object_for_a_subject_with_many_permissions() {
	let (_dir, index) = super::new_index();
	let child = object_id(0);
	put_log_object(&index, &child).await;

	// Give a user subtree permissions on unrelated objects.
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	for n in 10..20 {
		let object = object_id(n);
		put_log_object(&index, &object).await;
		let permission = subtree_permission_arg(&object, &subject);
		index.put_permissions(&[permission]).await.unwrap();
		drain_permission_updates(&index).await;
	}

	// Add a parent of the child with a node permission for the user, and then give the user a subtree permission on the child.
	let parent = object_id(1);
	let writes = put_parent_object_writes(&parent, &child, &subject);
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;
	let permission = subtree_permission_arg(&child, &subject);
	index.put_permissions(&[permission]).await.unwrap();
	drain_permission_updates(&index).await;

	// Verify that the user materializes a subtree permission on the parent.
	let entries = object_permission_entries(&index, &parent, &subject);
	assert!(
		entries
			.iter()
			.any(|entry| entry.permission == object_subtree() && entry.materialized.is_some())
	);
}

#[tokio::test]
async fn materialized_permissions_are_rewritten_only_when_their_expiration_moves_beyond_the_time_to_touch()
 {
	let (_dir, index) =
		super::new_index_with_permission_time_to_touch(std::time::Duration::from_secs(100));
	let child = object_id(0);
	put_log_object(&index, &child).await;
	let parent = object_id(1);
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	let put_object = tangram_index::object::put::Arg {
		account: None,
		cached: false,
		checkout: None,
		children: BTreeSet::from([child.clone()]),
		id: parent.clone(),
		metadata: tg::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage: tg::object::storage::Set::NODE,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	};
	index
		.write(tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutObject(Box::new(put_object))],
		})
		.await
		.unwrap()
		.unwrap();

	// Renew the subject's permissions on the parent and the child, recording the materialized subtree expiration on the parent after each renewal.
	let mut expirations = Vec::new();
	for expires_at in [1000, 1050, 1200] {
		let node = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)
			.into(),
			resource: parent.clone().into(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(expires_at),
			},
			subject: subject.clone(),
			time_to_touch: None,
			version: None,
		};
		let subtree = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: object_subtree().into(),
			resource: child.clone().into(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(expires_at),
			},
			subject: subject.clone(),
			time_to_touch: None,
			version: None,
		};
		index.put_permissions(&[node, subtree]).await.unwrap();
		drain_permission_updates(&index).await;
		let entries = object_permission_entries(&index, &parent, &subject);
		let expiration = entries
			.iter()
			.filter(|entry| entry.permission == object_subtree())
			.find_map(|entry| entry.materialized);
		expirations.push(expiration);
	}

	// Verify that the renewal within the time to touch keeps the earlier expiration.
	assert_eq!(
		expirations,
		vec![
			Some(tangram_index::permission::Expiration::At(1000)),
			Some(tangram_index::permission::Expiration::At(1000)),
			Some(tangram_index::permission::Expiration::At(1200))
		]
	);
}

#[tokio::test]
async fn object_processes_are_returned_in_pages() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add processes that share the log object.
	let mut processes = BTreeSet::new();
	for _ in 0..5 {
		let process = tg::process::Id::new();
		let writes = put_process_with_log_writes(&process, &log, None);
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
		processes.insert(process);
	}

	// Read the object processes in pages of two.
	let transaction = index.env.read_txn().unwrap();
	let mut pages = Vec::new();
	let mut after = None;
	loop {
		let (page, cursor) = Index::get_object_processes_page_with_transaction(
			&index.db,
			&index.subspace,
			&transaction,
			&log,
			after.as_deref(),
			2,
		)
		.unwrap();
		pages.push(page);
		let Some(cursor) = cursor else {
			break;
		};
		after = Some(cursor);
	}

	// Verify that the pages contain every process exactly once.
	assert_eq!(
		pages.iter().map(Vec::len).collect::<Vec<_>>(),
		vec![2, 2, 1]
	);
	let output = pages
		.into_iter()
		.flatten()
		.map(|(process, _)| process)
		.collect::<BTreeSet<_>>();
	assert_eq!(output, processes);
}

#[tokio::test]
async fn object_aspect_permissions_materialize_their_subtree_permissions_in_the_same_update() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;

	// Add a process without children on which a user has a node permission, and give the user a subtree permission on the log object.
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	let mut writes = put_process_with_log_writes(&process, &log, None);
	writes.truncate(1);
	let node = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		)
		.into(),
		resource: process.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	};
	writes.push(tangram_index::Write::PutPermission(Box::new(node)));
	index
		.write(tangram_index::write::Arg { writes })
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(&index).await;
	let permission = subtree_permission_arg(&log, &subject);
	index.put_permissions(&[permission]).await.unwrap();
	drain_permission_updates(&index).await;

	// Verify that the user materializes both the node and the subtree log permissions.
	let subtree_log_objects = tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::SubtreeLogObjects,
	);
	let entries = object_permission_entries_for_resource(&index, &process.clone().into(), &subject);
	assert!(has_materialized_node_log_objects(&entries));
	assert!(
		entries
			.iter()
			.any(|entry| entry.permission == subtree_log_objects && entry.materialized.is_some())
	);
}

fn node_log_objects() -> tg::authorization::Permission {
	tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeLogObjects,
	)
}

async fn put_log_object(index: &Index, log: &tg::object::Id) {
	let object = tangram_index::object::put::Arg {
		account: None,
		cached: false,
		checkout: None,
		children: BTreeSet::new(),
		id: log.clone(),
		metadata: tg::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage: tg::object::storage::Set::NODE,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	};
	index
		.write(tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutObject(Box::new(object))],
		})
		.await
		.unwrap()
		.unwrap();
	drain_permission_updates(index).await;
}

fn process_with_log(
	process: &tg::process::Id,
	log: &tg::object::Id,
	parent: Option<&tg::process::Id>,
) -> tangram_index::process::put::Arg {
	tangram_index::process::put::Arg {
		account: None,
		boot: None,
		cached: false,
		captures: tangram_index::capture::Captures::default(),
		children: None,
		command: None,
		command_id: log.clone(),
		data: None,
		error: None,
		id: process.clone(),
		location: None,
		log: Some(tg::update::Update::Set(log.clone())),
		metadata: tg::process::Metadata::default(),
		name: tg::Name::default(),
		output: None,
		parent: parent.cloned(),
		parent_process: None,
		permissions: Vec::new(),
		principal: tg::Principal::Process(process.clone()),
		queue: None,
		sandbox: None,
		sequence: 0,
		storage: tg::process::storage::Set::NODE,
		strict: false,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	}
}

fn process_node_permission(
	process: &tg::process::Id,
	subject: tg::authorization::Subject,
) -> tangram_index::permission::put::Arg {
	tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		)
		.into(),
		resource: process.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject,
		time_to_touch: None,
		version: None,
	}
}

fn put_process_with_log_writes(
	process: &tg::process::Id,
	log: &tg::object::Id,
	parent: Option<&tg::process::Id>,
) -> Vec<tangram_index::Write> {
	let subject = tg::authorization::Subject::Process(process.clone());
	let put_process = process_with_log(process, log, parent);
	let put_node_permission = process_node_permission(process, subject.clone());
	let put_log_permission = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		)
		.into(),
		resource: log.clone().into(),
		source: tangram_index::permission::Source::Direct { expires_at: None },
		subject,
		time_to_touch: None,
		version: None,
	};
	vec![
		tangram_index::Write::PutProcess(Box::new(put_process)),
		tangram_index::Write::PutPermission(Box::new(put_node_permission)),
		tangram_index::Write::PutPermission(Box::new(put_log_permission)),
	]
}

fn process_permission_entries(
	index: &Index,
	resource: &tg::process::Id,
	subject: &tg::process::Id,
) -> Vec<super::super::permission::PermissionEntry> {
	let transaction = index.env.read_txn().unwrap();
	Index::get_resource_permission_entries_for_subject_with_transaction(
		&index.db,
		&index.subspace,
		&transaction,
		&resource.clone().into(),
		&tg::authorization::Subject::Process(subject.clone()),
	)
	.unwrap()
}

fn has_materialized_node_log_objects(
	entries: &[super::super::permission::PermissionEntry],
) -> bool {
	entries
		.iter()
		.any(|entry| entry.permission == node_log_objects() && entry.materialized.is_some())
}

fn put_parent_object_writes(
	parent: &tg::object::Id,
	child: &tg::object::Id,
	subject: &tg::authorization::Subject,
) -> Vec<tangram_index::Write> {
	let put_object = tangram_index::object::put::Arg {
		account: None,
		cached: false,
		checkout: None,
		children: BTreeSet::from([child.clone()]),
		id: parent.clone(),
		metadata: tg::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage: tg::object::storage::Set::NODE,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	};
	let put_node_permission = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		)
		.into(),
		resource: parent.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	};
	vec![
		tangram_index::Write::PutObject(Box::new(put_object)),
		tangram_index::Write::PutPermission(Box::new(put_node_permission)),
	]
}

fn subtree_permission_arg(
	resource: &tg::object::Id,
	subject: &tg::authorization::Subject,
) -> tangram_index::permission::put::Arg {
	tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: object_subtree().into(),
		resource: resource.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	}
}

fn object_permission_entries(
	index: &Index,
	resource: &tg::object::Id,
	subject: &tg::authorization::Subject,
) -> Vec<super::super::permission::PermissionEntry> {
	object_permission_entries_for_resource(index, &resource.clone().into(), subject)
}

fn object_permission_entries_for_resource(
	index: &Index,
	resource: &tg::Id,
	subject: &tg::authorization::Subject,
) -> Vec<super::super::permission::PermissionEntry> {
	let transaction = index.env.read_txn().unwrap();
	Index::get_resource_permission_entries_for_subject_with_transaction(
		&index.db,
		&index.subspace,
		&transaction,
		resource,
		subject,
	)
	.unwrap()
}

fn object_subtree() -> tg::authorization::Permission {
	tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	)
}

fn enqueue_permission_update(
	index: &Index,
	process: &tg::process::Id,
	subject: &tg::authorization::Subject,
) {
	let mut transaction = index.env.write_txn().unwrap();
	Index::enqueue_update_with_kind(
		&index.db,
		&index.subspace,
		&mut transaction,
		tg::Either::Right(process.clone()),
		super::super::update::Kind::Permission(subject.clone()),
		super::super::update::Source::Propagate,
		None,
	)
	.unwrap();
	transaction.commit().unwrap();
}

#[tokio::test]
async fn parent_log_updates_preserve_the_wait_version() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(parent.clone());
	let mut parent_put = process_with_log(&parent, &log, None);
	parent_put.children = Some(vec![tg::process::data::Child {
		cached: false,
		location: None,
		process: tg::Named::with_node(child.clone()),
	}]);
	let writes = vec![
		tangram_index::Write::PutProcess(Box::new(process_with_log(&child, &log, None))),
		tangram_index::Write::PutProcess(Box::new(parent_put)),
	];
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	drain_permission_updates(&index).await;
	let enqueue = |version| {
		let mut txn = index.env.write_txn().unwrap();
		let cutoff = txn.id() as u64;
		Index::enqueue_update_with_kind(
			&index.db,
			&index.subspace,
			&mut txn,
			tg::Either::Left(log.clone()),
			super::super::update::Kind::Permission(subject.clone()),
			super::super::update::Source::Put,
			version,
		)
		.unwrap();
		txn.commit().unwrap();
		cutoff
	};
	let kind = tangram_index::update::Kind::Permission;
	let update = async || {
		assert_eq!(
			index
				.update(super::update_arg(kind, 1))
				.await
				.unwrap()
				.count,
			1
		);
		index
			.try_get_oldest_update_transaction_id(kind, jiff::Timestamp::UNIX_EPOCH)
			.await
			.unwrap()
	};

	// A pending child Put must inherit the log's earlier version.
	let cutoff = enqueue(None);
	let mut permission = process_node_permission(&child, subject.clone());
	permission.permissions = tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::Parent,
	)
	.into();
	let writes = vec![tangram_index::Write::PutPermission(Box::new(permission))];
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	assert_eq!(update().await, Some(cutoff));
	drain_permission_updates(&index).await;

	// Replay a delayed update from before the child propagated.
	enqueue(Some(cutoff - 1));
	assert_eq!(update().await, Some(cutoff - 1));
	drain_permission_updates(&index).await;

	// Once caught up, another log update should finish without enqueueing the process.
	enqueue(None);
	assert_eq!(update().await, None);
}

#[tokio::test]
async fn a_late_parent_link_clears_materialized_log_permissions() {
	let (_dir, index) = super::new_index();
	let log = object_id(0);
	put_log_object(&index, &log).await;
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(parent.clone());

	// The expiring Parent permission cannot cover a permanent log permission until the link arrives.
	let mut permission = process_node_permission(&child, subject.clone());
	permission.permissions = tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::Parent,
	)
	.into();
	let mut child_put = process_with_log(&child, &log, None);
	child_put.permissions.push(permission);
	let mut access = subtree_permission_arg(&log, &subject);
	access.source = tangram_index::permission::Source::Direct { expires_at: None };
	let writes = vec![tangram_index::Write::PutProcess(Box::new(child_put))];
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	drain_permission_updates(&index).await;
	let writes = vec![tangram_index::Write::PutPermission(Box::new(access))];
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	drain_permission_updates(&index).await;
	let materialized =
		|| has_materialized_node_log_objects(&process_permission_entries(&index, &child, &parent));
	assert!(materialized());

	// Once linked, a log update must still reach the child to remove the derived permission.
	let mut parent_put = process_with_log(&parent, &log, None);
	parent_put.children = Some(vec![tg::process::data::Child {
		cached: false,
		location: None,
		process: tg::Named::with_node(child.clone()),
	}]);
	let writes = vec![tangram_index::Write::PutProcess(Box::new(parent_put))];
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	assert!(materialized());
	drain_permission_updates(&index).await;
	assert!(!materialized());
}
