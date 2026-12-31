use {
	super::super::Index,
	std::{collections::BTreeSet, time::Duration},
	tangram_client::prelude::*,
};

#[tokio::test]
async fn delegation_traversal_and_propagation() {
	let (_dir, index) = super::new_index();
	let root = object(0);
	let child = object(1);
	let process = tg::process::Id::new();
	let intermediate = tg::process::Id::new();
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let subject = tg::authorization::Subject::Process(process.clone());
	let middle = tg::authorization::Subject::Process(intermediate);
	let arg = tangram_index::write::Arg {
		writes: vec![
			put_object(&root, BTreeSet::from([child.clone()])),
			put_object(&child, BTreeSet::new()),
			delegation(&root, &middle, &source),
			delegation(&root, &subject, &middle),
			permission(&root, &source, false),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	assert!(verified(&index, &root, &process, false).await);
	assert!(!verified(&index, &root, &process, true).await);
	assert!(!verified(&index, &root, &tg::process::Id::new(), false).await);

	let arg = tangram_index::write::Arg {
		writes: vec![permission(&child, &source, true)],
	};
	index.write(arg).await.unwrap().unwrap();
	assert!(verified(&index, &root, &process, true).await);
	drain(&index).await;
	assert!(verified(&index, &root, &process, true).await);

	// Attach the object after propagation to exercise the other insertion order.
	let arg = tangram_index::process::put::Arg {
		account: None,
		boot: None,
		cached: false,
		captures: tangram_index::capture::Captures::default(),
		children: None,
		command: Some(vec![root.clone()]),
		command_id: root.clone(),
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
		time_to_touch: Duration::ZERO,
		touched_at: 0,
	};
	index
		.write(tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(arg))],
		})
		.await
		.unwrap()
		.unwrap();
	drain(&index).await;
	let arg = tangram_index::clean::Arg {
		batch_size: 100,
		max_object_touched_at: i64::MIN,
		max_process_touched_at: i64::MIN,
		max_sandbox_touched_at: i64::MIN,
		now: 1000,
		partition_end: 1,
		partition_start: 0,
		time_to_touch: std::time::Duration::ZERO,
		usage: None,
	};
	index.clean(arg).await.unwrap();
	drain(&index).await;
	assert!(verified(&index, &root, &process, true).await);
	let transaction = index.env.read_txn().unwrap();
	let entries = Index::get_resource_permission_entries_for_subject_with_transaction(
		&index.db,
		&index.subspace,
		&transaction,
		&child.into(),
		&subject,
	)
	.unwrap();
	assert_eq!(entries.len(), 0);
}

#[tokio::test]
async fn expired_delegations_remove_temporary_permissions() {
	let (_dir, index) = super::new_index();
	let root = object(0);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let arg = tangram_index::write::Arg {
		writes: vec![
			put_object(&root, BTreeSet::new()),
			permission(&root, &source, true),
			delegation(&root, &subject, &source),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	drain(&index).await;
	assert!(verified(&index, &root, &process, true).await);
	let arg = tangram_index::clean::Arg {
		batch_size: 100,
		max_object_touched_at: i64::MIN,
		max_process_touched_at: i64::MIN,
		max_sandbox_touched_at: i64::MIN,
		now: 1000,
		partition_end: 1,
		partition_start: 0,
		time_to_touch: std::time::Duration::ZERO,
		usage: None,
	};
	index.clean(arg).await.unwrap();
	drain(&index).await;
	assert!(!verified(&index, &root, &process, true).await);
}

#[tokio::test]
async fn removing_a_source_permission_does_not_leave_a_materialized_subtree() {
	let (_dir, index) = super::new_index();
	let root = object(0);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let arg = tangram_index::write::Arg {
		writes: vec![
			put_object(&root, BTreeSet::new()),
			permission(&root, &source, false),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	drain(&index).await;
	let arg = tangram_index::write::Arg {
		writes: vec![delegation(&root, &subject, &source)],
	};
	index.write(arg).await.unwrap().unwrap();
	drain(&index).await;
	assert!(verified(&index, &root, &process, true).await);
	let arg = tangram_index::permission::delete::Arg {
		permissions: tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		)
		.into(),
		resource: root.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(200),
		},
		subject: source,
	};
	index.delete_permissions(&[arg]).await.unwrap();
	drain(&index).await;
	assert!(!verified(&index, &root, &process, true).await);
}

#[tokio::test]
async fn node_permissions_wait_for_object_children() {
	for has_child in [false, true] {
		let (_dir, index) = super::new_index();
		let root = object(0);
		let child = object(1);
		let process = tg::process::Id::new();
		let subject = tg::authorization::Subject::Process(process.clone());
		let source = tg::authorization::Subject::User(tg::user::Id::new());
		let arg = tangram_index::write::Arg {
			writes: vec![
				process_object(&process, &root),
				permission(&root, &source, false),
				delegation(&root, &subject, &source),
			],
		};
		index.write(arg).await.unwrap().unwrap();
		drain(&index).await;
		assert!(!verified(&index, &root, &process, true).await);

		let children = if has_child {
			BTreeSet::from([child.clone()])
		} else {
			BTreeSet::new()
		};
		let arg = tangram_index::write::Arg {
			writes: vec![
				put_object(&root, children),
				put_object(&child, BTreeSet::new()),
			],
		};
		index.write(arg).await.unwrap().unwrap();
		drain(&index).await;
		assert_eq!(verified(&index, &root, &process, true).await, !has_child);
		if has_child {
			let arg = tangram_index::write::Arg {
				writes: vec![permission(&child, &source, true)],
			};
			index.write(arg).await.unwrap().unwrap();
			drain(&index).await;
		}
		clean(&index).await;
		assert!(verified(&index, &root, &process, true).await);
	}
}

#[tokio::test]
async fn explicit_subtree_permissions_do_not_wait_for_indexing() {
	let (_dir, index) = super::new_index();
	let root = object(0);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let arg = tangram_index::write::Arg {
		writes: vec![
			process_object(&process, &root),
			permission(&root, &source, true),
			delegation(&root, &subject, &source),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	drain(&index).await;
	clean(&index).await;
	let arg = tangram_index::write::Arg {
		writes: vec![put_object(&root, BTreeSet::new())],
	};
	index.write(arg).await.unwrap().unwrap();
	assert!(verified(&index, &root, &process, true).await);
}

#[tokio::test]
async fn process_parent_traverses_delegations_before_propagation() {
	for has_parent in [false, true] {
		for has_source in [false, true] {
			let (_dir, index) = super::new_index();
			let root = object(0);
			let process = tg::process::Id::new();
			let user = tg::user::Id::new();
			let recipient = tg::authorization::Subject::Process(process.clone());
			let source = tg::authorization::Subject::User(tg::user::Id::new());
			let mut writes = vec![
				put_object(&root, BTreeSet::new()),
				process_object(&process, &root),
				delegation(&root, &recipient, &source),
			];
			if has_source {
				writes.push(permission(&root, &source, true));
			}
			if has_parent {
				let arg = tangram_index::permission::put::Arg {
					created_at: 0,
					permissions: tg::authorization::Permission::Process(
						tg::authorization::permission::process::Permission::Parent,
					)
					.into(),
					resource: process.into(),
					source: tangram_index::permission::Source::Direct {
						expires_at: Some(200),
					},
					subject: tg::authorization::Subject::User(user.clone()),
					time_to_touch: None,
					version: None,
				};
				writes.push(tangram_index::Write::PutPermission(Box::new(arg)));
			}
			let arg = tangram_index::write::Arg { writes };
			index.write(arg).await.unwrap().unwrap();
			let permission = tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			);
			let arg = tangram_server_verification::Arg {
				entries: Vec::new(),
				requested: permission.into(),
				required: permission.into(),
				resource: tg::Selector::Id(root.into()),
				subject: None,
			};
			let outputs = tangram_server_verification::verify_batch(
				&index,
				&[arg],
				tangram_index::verify::Config::default(),
				&tg::Principal::User(user),
			)
			.await
			.unwrap();
			let verified = outputs[0].permissions.contains(permission);
			assert_eq!(verified, has_parent && has_source);
		}
	}
}

#[tokio::test]
async fn node_requests_resolve_delegated_subtree_derivation() {
	for has_child_permission in [false, true] {
		let (_dir, index) = super::new_index();
		let ancestor = object(0);
		let root = object(1);
		let process = tg::process::Id::new();
		let recipient = tg::authorization::Subject::Process(process.clone());
		let middle = tg::authorization::Subject::Process(tg::process::Id::new());
		let source = tg::authorization::Subject::User(tg::user::Id::new());
		let mut writes = vec![
			put_object(&ancestor, BTreeSet::from([root.clone()])),
			put_object(&root, BTreeSet::new()),
			permission(&ancestor, &source, false),
			delegation(&ancestor, &middle, &source),
			delegation(&root, &recipient, &middle),
		];
		if has_child_permission {
			writes.push(permission(&root, &source, true));
		}
		let arg = tangram_index::write::Arg { writes };
		index.write(arg).await.unwrap().unwrap();
		for subtree in [false, true] {
			assert_eq!(
				verified(&index, &root, &process, subtree).await,
				has_child_permission
			);
		}
	}
}

fn process_object(process: &tg::process::Id, root: &tg::object::Id) -> tangram_index::Write {
	let arg = tangram_index::process::put::Arg {
		account: None,
		boot: None,
		cached: false,
		captures: tangram_index::capture::Captures::default(),
		children: None,
		command: Some(vec![root.clone()]),
		command_id: root.clone(),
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
		time_to_touch: Duration::ZERO,
		touched_at: 0,
	};
	tangram_index::Write::PutProcess(Box::new(arg))
}
async fn clean(index: &Index) {
	let arg = tangram_index::clean::Arg {
		batch_size: 1000,
		max_object_touched_at: i64::MIN,
		max_process_touched_at: i64::MIN,
		max_sandbox_touched_at: i64::MIN,
		now: 1000,
		partition_end: 1,
		partition_start: 0,
		time_to_touch: std::time::Duration::ZERO,
		usage: None,
	};
	index.clean(arg).await.unwrap();
	drain(index).await;
}

fn object(value: u8) -> tg::object::Id {
	tg::object::Id::new(tg::object::Kind::Blob, &vec![value].into())
}

fn put_object(id: &tg::object::Id, children: BTreeSet<tg::object::Id>) -> tangram_index::Write {
	let arg = tangram_index::object::put::Arg {
		account: None,
		cached: false,
		checkout: None,
		children,
		id: id.clone(),
		metadata: tg::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage: tg::object::storage::Set::NODE,
		time_to_touch: Duration::ZERO,
		touched_at: 0,
	};
	tangram_index::Write::PutObject(Box::new(arg))
}

fn delegation(
	resource: &tg::object::Id,
	subject: &tg::authorization::Subject,
	source: &tg::authorization::Subject,
) -> tangram_index::Write {
	let arg = tangram_index::delegation::put::Arg {
		expires_at: 100,
		resource: resource.clone().into(),
		source: source.clone(),
		subject: subject.clone(),
		version: None,
	};
	tangram_index::Write::PutDelegation(Box::new(arg))
}

fn permission(
	resource: &tg::object::Id,
	subject: &tg::authorization::Subject,
	subtree: bool,
) -> tangram_index::Write {
	let permission = tg::authorization::Permission::Object(if subtree {
		tg::authorization::permission::object::Permission::Subtree
	} else {
		tg::authorization::permission::object::Permission::Node
	});
	let arg = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: permission.into(),
		resource: resource.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(200),
		},
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	};
	tangram_index::Write::PutPermission(Box::new(arg))
}

async fn verified(
	index: &Index,
	resource: &tg::object::Id,
	process: &tg::process::Id,
	subtree: bool,
) -> bool {
	let permission = tg::authorization::Permission::Object(if subtree {
		tg::authorization::permission::object::Permission::Subtree
	} else {
		tg::authorization::permission::object::Permission::Node
	});
	let arg = tangram_server_verification::Arg {
		entries: Vec::new(),
		requested: permission.into(),
		required: permission.into(),
		resource: tg::Selector::Id(resource.clone().into()),
		subject: None,
	};
	let outputs = tangram_server_verification::verify_batch(
		index,
		&[arg],
		tangram_index::verify::Config::default(),
		&tg::Principal::Process(process.clone()),
	)
	.await
	.unwrap();
	outputs[0].permissions.contains(permission)
}

async fn drain(index: &Index) {
	for _ in 0..100 {
		if index
			.update(crate::tests::update_arg(
				tangram_index::update::Kind::Permission,
				100,
			))
			.await
			.unwrap()
			.count
			== 0
		{
			return;
		}
	}
	panic!("permission propagation did not finish");
}

#[tokio::test]
async fn graph_delegation_preserves_individual_descendant_permissions() {
	let (_dir, index) = super::new_index();
	let root = object(10);
	let file = object(11);
	let missing = object(12);
	let unrelated = object(13);
	let process = tg::process::Id::new();
	let recipient = tg::authorization::Subject::Process(process.clone());
	let middle = tg::authorization::Subject::Process(tg::process::Id::new());
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let arg = tangram_index::write::Arg {
		writes: vec![
			put_object(&root, BTreeSet::from([file.clone(), missing])),
			put_object(&file, BTreeSet::new()),
			put_object(&unrelated, BTreeSet::new()),
			permission(&root, &source, false),
			permission(&file, &source, false),
			permission(&unrelated, &source, true),
			delegation(&root, &middle, &source),
			delegation(&root, &recipient, &middle),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	for propagate in [false, true] {
		if propagate {
			drain(&index).await;
		}
		assert!(verified(&index, &root, &process, false).await);
		assert!(verified(&index, &file, &process, false).await);
		assert!(!verified(&index, &root, &process, true).await);
		assert!(!verified(&index, &unrelated, &process, false).await);
	}
	clean(&index).await;
	assert!(!verified(&index, &file, &process, false).await);
}

#[tokio::test]
async fn shared_ancestor_paths_are_bounded_by_states() {
	let (_dir, index) = super::new_index();
	let file = object(30);
	let root = object(31);
	let missing = object(32);
	let process = tg::process::Id::new();
	let recipient = tg::authorization::Subject::Process(process.clone());
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let mut writes = vec![put_object(&file, BTreeSet::new())];
	let mut children = BTreeSet::from([file.clone(), missing]);
	for level in 0..10 {
		let first = object(40 + level * 2);
		let second = object(41 + level * 2);
		writes.push(put_object(&first, children.clone()));
		writes.push(put_object(&second, children));
		children = BTreeSet::from([first, second]);
	}
	writes.extend([
		put_object(&root, children),
		permission(&file, &source, false),
		delegation(&root, &recipient, &source),
	]);
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	let permission = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Node,
	);
	let arg = tangram_server_verification::Arg {
		entries: Vec::new(),
		requested: permission.into(),
		required: permission.into(),
		resource: tg::Selector::Id(file.into()),
		subject: None,
	};
	let mut config = tangram_index::verify::Config::default();
	config.permissions.ancestor.max_nodes = 128;
	config.permissions.ancestor.max_edges = 256;
	let outputs = tangram_server_verification::verify_batch(
		&index,
		&[arg],
		config,
		&tg::Principal::Process(process),
	)
	.await
	.unwrap();
	assert!(matches!(
		outputs[0].outcome,
		tangram_index::verify::Outcome::Satisfied
	));
}

#[tokio::test]
async fn subject_deletion_removes_all_delegation_indexes() {
	let (_dir, index) = super::new_index();
	let root = object(100);
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let first = tg::process::Id::new();
	let second = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(first.clone());
	let arg = tangram_index::write::Arg {
		writes: vec![
			put_object(&root, BTreeSet::new()),
			permission(&root, &source, true),
			delegation(&root, &subject, &source),
			delegation(
				&root,
				&tg::authorization::Subject::Process(second.clone()),
				&source,
			),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::DeleteDelegations(Box::new(
			tangram_index::delegation::delete::Arg {
				subject: subject.clone(),
			},
		))],
	};
	index.write(arg).await.unwrap().unwrap();
	drain(&index).await;
	assert!(!verified(&index, &root, &first, true).await);
	assert!(verified(&index, &root, &second, true).await);
	let transaction = index.env.read_txn().unwrap();
	for entry in index.db.iter(&transaction).unwrap() {
		let (key, _) = entry.unwrap();
		if let crate::Key::Delegation(key) = Index::unpack(&index.subspace, key).unwrap() {
			let recipient = match key {
				crate::delegation::Key::Delegation { subject, .. }
				| crate::delegation::Key::ExpiresAt { subject, .. }
				| crate::delegation::Key::Source { subject, .. }
				| crate::delegation::Key::Subject { subject, .. } => subject,
			};
			assert_ne!(recipient, subject);
		}
	}
}

#[tokio::test]
async fn entries_satisfy_dependencies_and_preserve_expiration() {
	let (_dir, index) = super::new_index();
	let root = object(110);
	let first = object(111);
	let second = object(112);
	let process = tg::process::Id::new();
	let recipient = tg::authorization::Subject::Process(process.clone());
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let arg = tangram_index::write::Arg {
		writes: vec![
			put_object(&root, BTreeSet::from([first.clone(), second.clone()])),
			put_object(&first, BTreeSet::new()),
			put_object(&second, BTreeSet::new()),
			delegation(&root, &recipient, &source),
			permission(&root, &source, false),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	let subtree = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let mut arg = tangram_server_verification::Arg {
		entries: Vec::new(),
		requested: subtree.into(),
		required: subtree.into(),
		resource: tg::Selector::Id(root.clone().into()),
		subject: None,
	};
	let config = tangram_index::verify::Config::default();
	let principal = tg::Principal::Process(process);
	let outcomes =
		tangram_server_verification::verify_batch(&index, &[arg.clone()], config, &principal)
			.await
			.unwrap();
	assert!(matches!(
		outcomes[0].outcome,
		tangram_index::verify::Outcome::Unsatisfied
	));
	arg.entries.push((
		first.into(),
		tangram_server_verification::Entry {
			condition: None,
			expires_at: 90,
			permissions: vec![subtree],
		},
	));
	let outcomes =
		tangram_server_verification::verify_batch(&index, &[arg.clone()], config, &principal)
			.await
			.unwrap();
	assert!(matches!(
		outcomes[0].outcome,
		tangram_index::verify::Outcome::Unsatisfied
	));
	arg.entries.push((
		second.into(),
		tangram_server_verification::Entry {
			condition: None,
			expires_at: 80,
			permissions: vec![subtree],
		},
	));
	let no_proofs = tangram_server_verification::Arg {
		entries: Vec::new(),
		..arg.clone()
	};
	let outcomes =
		tangram_server_verification::verify_batch(&index, &[arg, no_proofs], config, &principal)
			.await
			.unwrap();
	assert!(matches!(
		outcomes[0].outcome,
		tangram_index::verify::Outcome::Satisfied
	));
	assert_eq!(outcomes[0].expires_at, Some(80));
	assert!(matches!(
		outcomes[1].outcome,
		tangram_index::verify::Outcome::Unsatisfied
	));
}

#[tokio::test]
async fn verification_as_a_tag_does_not_inherit_root_authority() {
	let (_dir, index) = super::new_index();
	let root = object(130);
	let tag = tg::authorization::Subject::Tag(tg::tag::Id::new());
	let node = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Node,
	);
	let arg = tangram_index::write::Arg {
		writes: vec![put_object(&root, BTreeSet::new())],
	};
	index.write(arg).await.unwrap().unwrap();
	let arg = tangram_server_verification::Arg {
		entries: Vec::new(),
		requested: node.into(),
		required: node.into(),
		resource: tg::Selector::Id(root.clone().into()),
		subject: Some(tag.clone()),
	};
	let config = tangram_index::verify::Config::default();
	let outcomes = tangram_server_verification::verify_batch(
		&index,
		std::slice::from_ref(&arg),
		config,
		&tg::Principal::Root,
	)
	.await
	.unwrap();
	assert!(matches!(
		outcomes[0].outcome,
		tangram_index::verify::Outcome::Unsatisfied
	));
	let put = tangram_index::write::Arg {
		writes: vec![permission(&root, &tag, true)],
	};
	index.write(put).await.unwrap().unwrap();
	let outcomes =
		tangram_server_verification::verify_batch(&index, &[arg], config, &tg::Principal::Root)
			.await
			.unwrap();
	assert!(matches!(
		outcomes[0].outcome,
		tangram_index::verify::Outcome::Satisfied
	));
}

#[tokio::test]
async fn verification_entries_apply_only_to_their_request() {
	let (_dir, index) = super::new_index();
	let resource = object(140);
	let subtree = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let arg = tangram_server_verification::Arg {
		entries: vec![(
			resource.clone().into(),
			tangram_server_verification::Entry {
				condition: None,
				expires_at: 80,
				permissions: vec![subtree],
			},
		)],
		requested: subtree.into(),
		required: subtree.into(),
		resource: tg::Selector::Id(resource.into()),
		subject: Some(tg::authorization::Subject::Tag(tg::tag::Id::new())),
	};
	let without_entries = tangram_server_verification::Arg {
		entries: Vec::new(),
		..arg.clone()
	};
	let outputs = tangram_server_verification::verify_batch(
		&index,
		&[arg, without_entries],
		tangram_index::verify::Config::default(),
		&tg::Principal::Root,
	)
	.await
	.unwrap();
	assert_eq!(
		outputs[0].outcome,
		tangram_index::verify::Outcome::Satisfied
	);
	assert_eq!(outputs[0].expires_at, Some(80));
	assert_eq!(
		outputs[1].outcome,
		tangram_index::verify::Outcome::Unsatisfied
	);
}

#[tokio::test]
async fn process_output_grant_uses_permissions_inherited_on_an_input_descendant() {
	let (_dir, index) = super::new_index();
	let directory = object(150);
	let file = object(151);
	let process = tg::process::Id::new();
	let parent = tg::authorization::Subject::User(tg::user::Id::new());
	let recipient = tg::authorization::Subject::Process(process.clone());
	let process_arg = tangram_index::process::put::Arg {
		account: None,
		boot: None,
		cached: false,
		captures: tangram_index::capture::Captures::default(),
		children: None,
		command: Some(vec![directory.clone()]),
		command_id: directory.clone(),
		data: None,
		error: None,
		id: process.clone(),
		location: None,
		log: None,
		metadata: tg::process::Metadata::default(),
		name: tg::Name::default(),
		output: Some(tg::update::Update::Set(vec![file.clone()])),
		parent: None,
		parent_process: None,
		permissions: Vec::new(),
		principal: tg::Principal::Process(process.clone()),
		queue: None,
		sandbox: None,
		sequence: 0,
		storage: tg::process::storage::Set::NODE,
		strict: false,
		time_to_touch: Duration::ZERO,
		touched_at: 0,
	};
	let put = tangram_index::write::Arg {
		writes: vec![
			put_object(&directory, BTreeSet::from([file.clone()])),
			tangram_index::Write::PutProcess(Box::new(process_arg)),
			delegation(&directory, &recipient, &parent),
		],
	};
	index.write(put).await.unwrap().unwrap();
	let subtree = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let output = tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeOutputObjects,
	);
	let arg = tangram_server_verification::Arg {
		entries: vec![(
			process.into(),
			tangram_server_verification::Entry {
				condition: None,
				expires_at: 90,
				permissions: vec![output],
			},
		)],
		requested: subtree.into(),
		required: subtree.into(),
		resource: tg::Selector::Id(file.into()),
		subject: None,
	};
	let config = tangram_index::verify::Config::default();
	let results = tangram_server_verification::verify_batch(
		&index,
		std::slice::from_ref(&arg),
		config,
		&tg::Principal::Anonymous,
	)
	.await
	.unwrap();
	assert!(matches!(
		results[0].outcome,
		tangram_index::verify::Outcome::Unsatisfied
	));
	let put = tangram_index::write::Arg {
		writes: vec![permission(&directory, &parent, true)],
	};
	index.write(put).await.unwrap().unwrap();
	let results = tangram_server_verification::verify_batch(
		&index,
		&[arg],
		config,
		&tg::Principal::Anonymous,
	)
	.await
	.unwrap();
	assert!(matches!(
		results[0].outcome,
		tangram_index::verify::Outcome::Satisfied
	));
	assert_eq!(results[0].expires_at, Some(90));
}

#[tokio::test]
async fn process_output_aspect_preserves_permanent_descendant_node_permissions() {
	let (_dir, index) = super::new_index();
	let directory = object(180);
	let file = object(181);
	let missing = object(182);
	let unrelated = object(183);
	let middle = object(184);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let mut process_write = process_object(&process, &directory);
	let tangram_index::Write::PutProcess(process_arg) = &mut process_write else {
		unreachable!()
	};
	process_arg.command = Some(vec![unrelated.clone()]);
	process_arg.output = Some(tg::update::Update::Set(vec![directory.clone()]));
	let mut writes = vec![
		put_object(&directory, BTreeSet::from([middle.clone(), missing])),
		put_object(&middle, BTreeSet::from([file.clone()])),
		put_object(&file, BTreeSet::new()),
		put_object(&unrelated, BTreeSet::new()),
		process_write,
	];
	for object in [&directory, &file, &unrelated] {
		let mut write = permission(object, &subject, false);
		let tangram_index::Write::PutPermission(arg) = &mut write else {
			unreachable!()
		};
		arg.source = tangram_index::permission::Source::Direct { expires_at: None };
		writes.push(write);
	}
	let put = tangram_index::write::Arg { writes };
	index.write(put).await.unwrap().unwrap();
	let node = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Node,
	);
	let output = tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeOutputObjects,
	);
	let arg = tangram_server_verification::Arg {
		entries: vec![(
			process.clone().into(),
			tangram_server_verification::Entry {
				condition: None,
				expires_at: 1000,
				permissions: vec![output],
			},
		)],
		requested: node.into(),
		required: node.into(),
		resource: tg::Selector::Id(file.clone().into()),
		subject: None,
	};
	for direction in 0..3 {
		let mut config = tangram_index::verify::Config::default();
		if direction == 1 {
			config.permissions.descendant.max_nodes = 0;
		}
		if direction == 2 {
			config.permissions.ancestor.max_nodes = 0;
		}
		let result = tangram_server_verification::verify_batch(
			&index,
			std::slice::from_ref(&arg),
			config,
			&tg::Principal::Anonymous,
		)
		.await
		.unwrap();
		assert!(
			matches!(result[0].outcome, tangram_index::verify::Outcome::Satisfied),
			"direction {direction}: {:?}",
			result[0]
		);
		assert_eq!(result[0].expires_at, Some(1000));
		let tag_arg = tangram_server_verification::Arg {
			subject: Some(tg::authorization::Subject::Tag(tg::tag::Id::new())),
			..arg.clone()
		};
		let result = tangram_server_verification::verify_batch(
			&index,
			&[tag_arg],
			config,
			&tg::Principal::Root,
		)
		.await
		.unwrap();
		assert_eq!(result[0].outcome, tangram_index::verify::Outcome::Satisfied);
		assert_eq!(result[0].expires_at, Some(1000));

		for denied in [
			tangram_server_verification::Arg {
				entries: Vec::new(),
				..arg.clone()
			},
			tangram_server_verification::Arg {
				resource: tg::Selector::Id(unrelated.clone().into()),
				..arg.clone()
			},
			tangram_server_verification::Arg {
				requested: tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::SUBTREE,
				),
				required: tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::SUBTREE,
				),
				resource: tg::Selector::Id(directory.clone().into()),
				..arg.clone()
			},
			tangram_server_verification::Arg {
				subject: Some(tg::authorization::Subject::Tag(tg::tag::Id::new())),
				entries: Vec::new(),
				..arg.clone()
			},
		] {
			let result = tangram_server_verification::verify_batch(
				&index,
				&[denied],
				config,
				&tg::Principal::Anonymous,
			)
			.await
			.unwrap();
			assert!(
				!matches!(result[0].outcome, tangram_index::verify::Outcome::Satisfied),
				"direction {direction}: {:?}",
				result[0]
			);
		}
	}
	let denied = tangram_server_verification::Arg {
		subject: Some(tg::authorization::Subject::Tag(tg::tag::Id::new())),
		entries: Vec::new(),
		..arg.clone()
	};
	let result = tangram_server_verification::verify_batch(
		&index,
		&[denied],
		tangram_index::verify::Config::default(),
		&tg::Principal::Root,
	)
	.await
	.unwrap();
	assert!(
		!matches!(result[0].outcome, tangram_index::verify::Outcome::Satisfied),
		"{:?}",
		result[0]
	);
	// The same guard also follows the process's delegation in the graph before capture.
	let delete = tangram_index::permission::delete::Arg {
		permissions: node.into(),
		resource: file.clone().into(),
		source: tangram_index::permission::Source::Direct { expires_at: None },
		subject: subject.clone(),
	};
	index.delete_permissions(&[delete]).await.unwrap();
	let result = tangram_server_verification::verify_batch(
		&index,
		std::slice::from_ref(&arg),
		tangram_index::verify::Config::default(),
		&tg::Principal::Anonymous,
	)
	.await
	.unwrap();
	assert!(
		!matches!(result[0].outcome, tangram_index::verify::Outcome::Satisfied),
		"{:?}",
		result[0]
	);
	let source = tg::authorization::Subject::User(tg::user::Id::new());
	let put = tangram_index::write::Arg {
		writes: vec![
			delegation(&directory, &subject, &source),
			permission(&file, &source, false),
		],
	};
	index.write(put).await.unwrap().unwrap();
	for descendant_enabled in [false, true] {
		let mut config = tangram_index::verify::Config::default();
		if !descendant_enabled {
			config.permissions.descendant.max_nodes = 0;
		}
		let result = tangram_server_verification::verify_batch(
			&index,
			std::slice::from_ref(&arg),
			config,
			&tg::Principal::Anonymous,
		)
		.await
		.unwrap();
		assert!(
			matches!(result[0].outcome, tangram_index::verify::Outcome::Satisfied),
			"{:?}",
			result[0]
		);
		assert_eq!(result[0].expires_at, Some(100));
	}
	let tag_subject = tg::authorization::Subject::Tag(tg::tag::Id::new());
	let put = tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: output.into(),
		resource: process.into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(70),
		},
		subject: tag_subject.clone(),
		time_to_touch: None,
		version: None,
	};
	index.put_permissions(&[put]).await.unwrap();
	let arg = tangram_server_verification::Arg {
		subject: Some(tag_subject),
		entries: Vec::new(),
		..arg
	};
	let result = tangram_server_verification::verify_batch(
		&index,
		&[arg],
		tangram_index::verify::Config::default(),
		&tg::Principal::Root,
	)
	.await
	.unwrap();
	assert!(
		matches!(result[0].outcome, tangram_index::verify::Outcome::Satisfied),
		"{:?}",
		result[0]
	);
	assert_eq!(result[0].expires_at, Some(100));
}
