use {
	super::{
		Index,
		clean::{clean_arg, count_removed, drain},
		directory, process, put, run,
	},
	tangram_client::prelude::*,
	tangram_index::update::Kind,
};

#[tokio::test]
async fn storage_preserves_the_wait_version_for_permissions() {
	run(async |index| {
		let mut object = directory(&[]);
		let grant = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::NODE,
			),
			resource: object.id.clone().into(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(4_000_000_000),
			},
			subject: tg::authorization::Subject::Public,
			time_to_touch: None,
			version: None,
		};
		object.permissions.push(grant);
		put(index, vec![object]).await;
		let cutoff = index.get_transaction_id().await.unwrap();

		// Finish the direct grant before the storage update resumes permission derivation.
		for _ in 0..10 {
			let arg = crate::tests::update_arg(Kind::Permission, 100, 0, 2);
			if index.update(arg).await.unwrap().count == 0 {
				break;
			}
		}
		let oldest = index
			.try_get_oldest_update_transaction_id(Kind::Permission, jiff::Timestamp::UNIX_EPOCH)
			.await
			.unwrap();
		assert!(oldest.is_none());

		super::drain(index).await;
		let oldest = index
			.try_get_oldest_update_transaction_id(Kind::Permission, jiff::Timestamp::UNIX_EPOCH)
			.await
			.unwrap();
		assert!(oldest.is_some_and(|version| version <= cutoff));
	})
	.await;
}

#[tokio::test]
async fn revocations_preserve_the_wait_version_within_a_batch() {
	for shared in [false, true] {
		run(async |index| revocations(index, shared, false).await).await;
	}
}

#[tokio::test]
async fn revocations_preserve_the_wait_version_across_partitions() {
	for shared in [false, true] {
		run(async |index| revocations(index, shared, true).await).await;
	}
}

async fn revocations(index: &Index, shared: bool, separate: bool) {
	// Place the middle directory in the same partition as the leaf or in the other partition.
	let leaf = directory(&[]);
	let partition = Index::partition_for_id(leaf.id.to_bytes().as_ref(), 2);
	let middle_partition = if separate { 1 - partition } else { partition };
	let middle = (0..100)
		.map(|i| directory(&[(&format!("leaf_{i}"), leaf.id.clone())]))
		.find(|object| {
			Index::partition_for_id(object.id.to_bytes().as_ref(), 2) == middle_partition
		})
		.unwrap();
	let root = directory(&[("middle", middle.id.clone())]);
	let subject = tg::authorization::Subject::User(tg::user::Id::new());
	let node = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Node,
	);
	let subtree = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let source = tangram_index::permission::Source::Direct {
		expires_at: Some(4_000_000_000),
	};
	let grant = |id: &tg::object::Id| tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: node.into(),
		resource: id.clone().into(),
		source,
		subject: subject.clone(),
		time_to_touch: None,
		version: None,
	};
	let mut objects = vec![leaf.clone(), middle.clone(), root.clone()];
	for object in &mut objects {
		object.permissions.push(grant(&object.id));
	}

	// Force the lookup to exhaust the subject's entries before the leaf's parents.
	if shared {
		objects.extend((0..32).map(|i| directory(&[(&format!("other_{i}"), leaf.id.clone())])));
	}
	for object in &mut objects {
		object.touched_at = 100;
	}
	put(index, objects).await;

	// Check the subject and an independent delegate at the same wait boundary.
	let delegate = tg::authorization::Subject::User(tg::user::Id::new());
	let delegation = tangram_index::delegation::put::Arg {
		expires_at: 4_000_000_000,
		resource: root.id.clone().into(),
		source: subject.clone(),
		subject: delegate.clone(),
		version: None,
	};
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutDelegation(Box::new(delegation))],
	};
	index.write(arg).await.unwrap().unwrap();
	drain(index).await;
	let args = [subject.clone(), delegate].map(|subject| tangram_index::permission::get::Arg {
		resource: root.id.clone().into(),
		subject,
	});
	let root_permissions = async || {
		index
			.get_permissions(&args)
			.await
			.unwrap()
			.into_iter()
			.map(|output| output.permissions)
			.collect::<Vec<_>>()
	};
	assert!(
		root_permissions()
			.await
			.iter()
			.all(|permissions| permissions.contains(&subtree))
	);

	// Take a wait cutoff between two independent revocations.
	revoke(index, &grant(&leaf.id)).await;
	let cutoff = index.get_transaction_id().await.unwrap();
	revoke(index, &grant(&middle.id)).await;

	// Process the later revocation first and run cleanup while the older child is still pending.
	if separate {
		let arg =
			crate::tests::update_arg(Kind::Permission, 1, middle_partition, middle_partition + 1);
		assert_eq!(index.update(arg).await.unwrap().count, 1);
		index.clean(clean_arg(100, 0, 2)).await.unwrap();
		let arg = crate::tests::update_arg(Kind::Permission, 1, partition, partition + 1);
		assert_eq!(index.update(arg).await.unwrap().count, 1);
	} else {
		let arg = crate::tests::update_arg(Kind::Permission, 1024, 0, 2);
		assert_eq!(index.update(arg).await.unwrap().count, 2);
	}

	wait(index, cutoff).await;
	assert_eq!(root_permissions().await, vec![vec![node], vec![node]]);
	assert_eq!(count_removed(index).await, 2);

	// Restore access before the old cleanup candidates are collected.
	let writes = [&leaf.id, &middle.id]
		.map(|id| tangram_index::Write::PutPermission(Box::new(grant(id))))
		.into();
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	drain(index).await;
	index.clean(clean_arg(100, 0, 2)).await.unwrap();
	assert_eq!(count_removed(index).await, 0);
	assert!(
		root_permissions()
			.await
			.iter()
			.all(|permissions| permissions.contains(&subtree))
	);
}

#[tokio::test]
async fn revoking_a_command_reaches_the_parent_process_before_the_wait_finishes() {
	run(async |index| {
		let subject = tg::authorization::Subject::User(tg::user::Id::new());
		let source = tangram_index::permission::Source::Direct {
			expires_at: Some(4_000_000_000),
		};
		let grant = |resource, permission: tg::authorization::Permission| {
			tangram_index::permission::put::Arg {
				created_at: 0,
				permissions: permission.into(),
				resource,
				source,
				subject: subject.clone(),
				time_to_touch: None,
				version: None,
			}
		};
		let mut command = directory(&[]);
		let mut child = process(tg::process::Id::new(), command.id.clone());
		child.children = Some(Vec::new());
		let mut parent = process(
			tg::process::Id::new(),
			tg::command::Id::new(b"parent").into(),
		);
		let reference = tg::process::data::Child {
			cached: false,
			location: None,
			process: tg::Named::with_node(child.id.clone()),
		};
		parent.children = Some(vec![reference]);

		// Derive access to the command through the child process.
		let object_node = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let process_node = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		);
		let node_commands = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::NodeCommandObjects,
		);
		let subtree_commands = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::SubtreeCommandObjects,
		);
		command
			.permissions
			.push(grant(command.id.clone().into(), object_node));
		child
			.permissions
			.push(grant(child.id.clone().into(), process_node));
		parent
			.permissions
			.push(grant(parent.id.clone().into(), node_commands));
		let root = tangram_index::permission::get::Arg {
			resource: parent.id.clone().into(),
			subject: subject.clone(),
		};
		let permissions = async || {
			index
				.get_permissions(std::slice::from_ref(&root))
				.await
				.unwrap()
				.remove(0)
				.permissions
		};
		let command_id = command.id.clone();
		let child_id = child.id.clone();
		let writes = vec![
			tangram_index::Write::PutObject(Box::new(command)),
			tangram_index::Write::PutProcess(Box::new(child)),
			tangram_index::Write::PutProcess(Box::new(parent)),
		];
		let arg = tangram_index::write::Arg { writes };
		index.write(arg).await.unwrap().unwrap();
		drain(index).await;
		assert!(permissions().await.contains(&subtree_commands));

		// Revoke the command before removing the child's last direct permission.
		revoke(index, &grant(command_id.into(), object_node)).await;
		let cutoff = index.get_transaction_id().await.unwrap();
		revoke(index, &grant(child_id.into(), process_node)).await;
		let arg = crate::tests::update_arg(Kind::Permission, 1024, 0, 2);
		index.update(arg).await.unwrap();
		wait(index, cutoff).await;
		assert!(!permissions().await.contains(&subtree_commands));
	})
	.await;
}

async fn revoke(index: &Index, grant: &tangram_index::permission::put::Arg) {
	let arg = tangram_index::permission::delete::Arg {
		permissions: grant.permissions,
		resource: grant.resource.clone(),
		source: grant.source,
		subject: grant.subject.clone(),
	};
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::DeletePermission(Box::new(arg))],
	};
	index.write(arg).await.unwrap().unwrap();
}

async fn wait(index: &Index, cutoff: u64) {
	// Stop at the first commit where the wait can finish.
	for _ in 0..20 {
		let oldest = index
			.try_get_oldest_update_transaction_id(Kind::Permission, jiff::Timestamp::UNIX_EPOCH)
			.await
			.unwrap();
		if oldest.is_none_or(|oldest| oldest > cutoff) {
			return;
		}
		let arg = crate::tests::update_arg(Kind::Permission, 1, 0, 2);
		assert!(index.update(arg).await.unwrap().count > 0);
	}
	panic!("the permission queue did not advance beyond the cutoff");
}

#[tokio::test]
async fn permanent_process_permissions_follow_the_queue_order() {
	let totals = crate::PartitionTotals {
		cleaning: 1,
		permissions: 1,
		storage_and_metadata: 1,
		usage_aggregation: 1,
		usage_propagation: 1,
	};
	for width in [2, super::super::PERMISSION_CHILD_LIMIT + 1] {
		for parent_first in [true, false] {
			super::run_with_partition_totals(totals, async |index| {
				// Anchor the parent in the process's command and give each sibling the same temporary permission.
				let leaf = directory(&[]);
				let children = (0..width)
					.map(|i| directory(&[(&format!("leaf_{i}"), leaf.id.clone())]))
					.collect::<Vec<_>>();
				let names = (0..width).map(|i| format!("child_{i}")).collect::<Vec<_>>();
				let entries = names
					.iter()
					.zip(&children)
					.map(|(name, child)| (name.as_str(), child.id.clone()))
					.collect::<Vec<_>>();
				let parent = directory(&entries);
				let mut objects = children.clone();
				objects.extend([leaf, parent.clone()]);
				put(index, objects).await;
				let process = process(tg::process::Id::new(), parent.id.clone());
				let subject = tg::authorization::Subject::Process(process.id.clone());
				let arg = tangram_index::write::Arg {
					writes: vec![tangram_index::Write::PutProcess(Box::new(process))],
				};
				index.write(arg).await.unwrap().unwrap();
				drain(index).await;

				// Commit the grants separately so both versions are pending in a single batch.
				let node = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Node,
				);
				let grant = |object: &tangram_index::object::put::Arg| {
					let arg = tangram_index::permission::put::Arg {
						created_at: 0,
						permissions: node.into(),
						resource: object.id.clone().into(),
						source: tangram_index::permission::Source::Direct {
							expires_at: Some(10),
						},
						subject: subject.clone(),
						time_to_touch: None,
						version: None,
					};
					tangram_index::Write::PutPermission(Box::new(arg))
				};
				let mut batches = [vec![grant(&parent)], children.iter().map(grant).collect()];
				if !parent_first {
					batches.reverse();
				}
				for writes in batches {
					let arg = tangram_index::write::Arg { writes };
					index.write(arg).await.unwrap().unwrap();
				}
				let arg = crate::tests::update_arg(Kind::Permission, 1024, 0, 1);
				assert_eq!(index.update(arg).await.unwrap().count, width + 1);

				// Only children processed after the parent inherit its permanent direct permission.
				for child in &children {
					let resource = child.id.clone().into();
					let entries = crate::run(&index.database, async |txn| {
						Index::get_resource_permission_entries_for_subject_with_transaction(
							txn,
							&index.subspace,
							&resource,
							&subject,
						)
						.await
					})
					.await
					.unwrap();
					let expected = if parent_first {
						tangram_index::permission::Expiration::Never
					} else {
						tangram_index::permission::Expiration::At(10)
					};
					let entry = entries
						.iter()
						.find(|entry| entry.permission == node)
						.unwrap();
					assert_eq!(entry.direct, Some(expected));
				}
			})
			.await;
		}
	}
}

#[tokio::test]
async fn permanent_subtree_permissions_replace_materialized_permissions() {
	run(async |index| {
		// Give the process a temporary node permission on an empty directory.
		let object = directory(&[]);
		let resource = tg::Id::from(object.id.clone());
		let subject = tg::authorization::Subject::Process(tg::process::Id::new());
		let node = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let mut arg = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: node.into(),
			resource: resource.clone(),
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(10),
			},
			subject: subject.clone(),
			time_to_touch: None,
			version: None,
		};
		put(index, vec![object]).await;
		index
			.put_permissions(std::slice::from_ref(&arg))
			.await
			.unwrap();
		drain(index).await;

		// The empty directory inherits the expiration of the node permission.
		let entries = async || {
			crate::run(&index.database, async |txn| {
				Index::get_resource_permission_entries_for_subject_with_transaction(
					txn,
					&index.subspace,
					&resource,
					&subject,
				)
				.await
			})
			.await
			.unwrap()
		};
		let before = entries().await;
		let entry = before
			.iter()
			.find(|entry| entry.permission == subtree)
			.unwrap();
		assert_eq!(
			entry.materialized,
			Some(tangram_index::permission::Expiration::At(10))
		);

		// Capture both permissions and remove the obsolete materialized permission.
		arg.permissions.insert(subtree.into());
		arg.source = tangram_index::permission::Source::Direct { expires_at: None };
		index.put_permissions(&[arg]).await.unwrap();
		drain(index).await;
		let after = entries().await;
		for permission in [node, subtree] {
			let entry = after
				.iter()
				.find(|entry| entry.permission == permission)
				.unwrap();
			assert_eq!(
				entry.direct,
				Some(tangram_index::permission::Expiration::Never)
			);
			assert_eq!(entry.materialized, None);
		}
	})
	.await;
}

#[tokio::test]
async fn shared_object_permissions_preserve_delegation_order() {
	run(async |index| {
		let object = directory(&[]);
		let resource = tg::Id::from(object.id.clone());
		put(index, vec![object]).await;
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let source = tg::authorization::Subject::Process(tg::process::Id::new());
		let permission = tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: subtree.into(),
			resource: resource.clone(),
			source: tangram_index::permission::Source::Direct { expires_at: None },
			subject: source.clone(),
			time_to_touch: None,
			version: None,
		};
		index.put_permissions(&[permission]).await.unwrap();
		drain(index).await;
		let subjects = (0..32)
			.map(|_| tg::authorization::Subject::Process(tg::process::Id::new()))
			.collect::<Vec<_>>();
		let delegate = async |source: tg::authorization::Subject,
		                      subjects: &[tg::authorization::Subject]| {
			let writes = subjects
				.iter()
				.map(|subject| {
					tangram_index::Write::PutDelegation(Box::new(
						tangram_index::delegation::put::Arg {
							expires_at: 4_000_000_000,
							resource: resource.clone(),
							source: source.clone(),
							subject: subject.clone(),
							version: None,
						},
					))
				})
				.collect();
			index
				.write(tangram_index::write::Arg { writes })
				.await
				.unwrap()
				.unwrap();
		};
		// Independent destinations can all read the same source.
		delegate(source, &subjects).await;
		let update = async || {
			index
				.update(crate::tests::update_arg(Kind::Permission, 1024, 0, 2))
				.await
				.unwrap()
		};
		update().await;
		let check = async |subjects: &[tg::authorization::Subject]| {
			let args = subjects
				.iter()
				.map(|subject| tangram_index::permission::get::Arg {
					resource: resource.clone(),
					subject: subject.clone(),
				})
				.collect::<Vec<_>>();
			assert!(
				index
					.get_permissions(&args)
					.await
					.unwrap()
					.iter()
					.all(|output| output.permissions.contains(&subtree))
			);
		};
		check(&subjects).await;
		drain(index).await;
		// The second delegation must see the first one's write in this very batch.
		let chain = [(); 2].map(|()| tg::authorization::Subject::Process(tg::process::Id::new()));
		delegate(subjects[0].clone(), &chain[..1]).await;
		delegate(chain[0].clone(), &chain[1..]).await;
		update().await;
		check(&chain).await;
	})
	.await;
}

#[tokio::test]
async fn command_and_delegation_share_one_permission_update() {
	let totals = crate::PartitionTotals {
		cleaning: 1,
		permissions: 2,
		storage_and_metadata: 1,
		usage_aggregation: 1,
		usage_propagation: 1,
	};
	super::run_with_partition_totals(totals, async |index| {
		// A command in permission partition one would land in cleaning partition zero.
		let command = (0..100)
			.map(|i| tg::object::Id::from(tg::command::Id::new(format!("command_{i}").as_bytes())))
			.find(|id| Index::partition_for_id(id.to_bytes().as_ref(), 2) == 1)
			.unwrap();
		let mut process = process(tg::process::Id::new(), command.clone());
		process
			.captures
			.delegations
			.push(tangram_index::delegation::put::Arg {
				expires_at: 4_000_000_000,
				resource: command.into(),
				source: tg::authorization::Subject::Public,
				subject: tg::authorization::Subject::Process(process.id.clone()),
				version: None,
			});
		let writes = vec![tangram_index::Write::PutProcess(Box::new(process))];
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
		let arg = crate::tests::update_arg(Kind::Permission, 100, 0, 1);
		assert_eq!(index.update(arg).await.unwrap().count, 0);
		let arg = crate::tests::update_arg(Kind::Permission, 100, 1, 2);
		assert_eq!(index.update(arg).await.unwrap().count, 1);
	})
	.await;
}

#[tokio::test]
async fn object_revocation_skips_only_the_process_itself() {
	use tg::authorization::{
		Permission, Subject,
		permission::{object, process as proc},
	};
	for extra in [0, 8] {
		run(async |index| {
			let command = directory(&[]);
			let mut ids = [(); 3].map(|()| tg::process::Id::new());
			ids.sort();
			let subject = Subject::Process(ids[1].clone());
			let grant = |resource, permission: Permission, expires_at| {
				tangram_index::permission::put::Arg {
					created_at: 0,
					permissions: permission.into(),
					resource,
					source: tangram_index::permission::Source::Direct { expires_at },
					subject: subject.clone(),
					time_to_touch: None,
					version: None,
				}
			};
			let object = grant(
				command.id.clone().into(),
				Permission::Object(object::Permission::Subtree),
				None,
			);
			let mut writes = vec![
				tangram_index::Write::PutObject(Box::new(command.clone())),
				tangram_index::Write::PutPermission(Box::new(object.clone())),
			];
			let args = ids
				.each_ref()
				.map(|id| tangram_index::permission::get::Arg {
					resource: id.clone().into(),
					subject: subject.clone(),
				});
			for id in &ids {
				let mut child = process(id.clone(), command.id.clone());
				child.children = Some(vec![]);
				child.permissions.push(grant(
					id.clone().into(),
					Permission::Process(proc::Permission::Node),
					Some(4_000_000_000),
				));
				writes.push(tangram_index::Write::PutProcess(Box::new(child)));
			}
			// Exercise both sides of the intersection with the subject's permissions.
			for _ in 0..extra {
				writes.push(tangram_index::Write::PutProcess(Box::new(process(
					tg::process::Id::new(),
					command.id.clone(),
				))));
			}
			index
				.write(tangram_index::write::Arg { writes })
				.await
				.unwrap()
				.unwrap();
			drain(index).await;
			let covered = async || {
				index
					.get_permissions(&args)
					.await
					.unwrap()
					.iter()
					.map(|output| {
						output
							.permissions
							.contains(&Permission::Process(proc::Permission::NodeCommandObjects))
					})
					.collect::<Vec<_>>()
			};
			assert_eq!(covered().await, [true, false, true]);
			revoke(index, &object).await;
			let cutoff = index.get_transaction_id().await.unwrap();
			let update = async || {
				index
					.update(crate::tests::update_arg(Kind::Permission, 100, 0, 2))
					.await
					.unwrap()
					.count
			};
			assert_eq!(update().await, 1);
			assert_eq!(update().await, 2);
			wait(index, cutoff).await;
			assert_eq!(covered().await, [false, false, false]);
			index.put_permissions(&[object]).await.unwrap();
			wait(index, index.get_transaction_id().await.unwrap()).await;
			assert_eq!(covered().await, [true, false, true]);
		})
		.await;
	}
}

#[tokio::test]
async fn child_revocation_still_updates_the_parents_own_subtree_permission() {
	use tg::authorization::{Permission, Subject, permission::process as proc};
	run(async |index| {
		let mut child = process(
			tg::process::Id::new(),
			tg::command::Id::new(b"child").into(),
		);
		child.children = Some(Vec::new());
		let mut parent = process(
			tg::process::Id::new(),
			tg::command::Id::new(b"parent").into(),
		);
		parent.children = Some(vec![tg::process::data::Child {
			cached: false,
			location: None,
			process: tg::Named::with_node(child.id.clone()),
		}]);
		let subject = Subject::Process(parent.id.clone());
		let node = Permission::Process(proc::Permission::NodeCommandObjects);
		let subtree = Permission::Process(proc::Permission::SubtreeCommandObjects);
		let permission = |resource| tangram_index::permission::put::Arg {
			created_at: 0,
			permissions: node.into(),
			resource,
			source: tangram_index::permission::Source::Direct {
				expires_at: Some(4_000_000_000),
			},
			subject: subject.clone(),
			time_to_touch: None,
			version: None,
		};
		let arg = permission(child.id.clone().into());
		child.permissions.push(arg.clone());
		parent
			.permissions
			.push(permission(parent.id.clone().into()));
		let get = tangram_index::permission::get::Arg {
			resource: parent.id.clone().into(),
			subject,
		};
		let permissions = async || {
			index
				.get_permissions(std::slice::from_ref(&get))
				.await
				.unwrap()
				.remove(0)
				.permissions
		};
		let writes = vec![
			tangram_index::Write::PutProcess(Box::new(child)),
			tangram_index::Write::PutProcess(Box::new(parent)),
		];
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
		drain(index).await;
		assert!(permissions().await.contains(&subtree));
		revoke(index, &arg).await;
		wait(index, index.get_transaction_id().await.unwrap()).await;
		assert_eq!(permissions().await, vec![node]);
	})
	.await;
}

#[tokio::test]
async fn parent_command_updates_preserve_the_wait_version() {
	for process_first in [false, true] {
		run(async |index| {
			// Put the child in the other partition so we can process the two updates in either order.
			let command = directory(&[]);
			let partition = Index::partition_for_id(command.id.to_bytes().as_ref(), 2);
			let child = (0..100)
				.map(|_| tg::process::Id::new())
				.find(|id| Index::partition_for_id(id.to_bytes().as_ref(), 2) != partition)
				.unwrap();
			let parent = tg::process::Id::new();
			let subject = tg::authorization::Subject::Process(parent.clone());
			let mut parent = process(parent, tg::command::Id::new(b"parent").into());
			parent.children = Some(vec![tg::process::data::Child {
				cached: false,
				location: None,
				process: tg::Named::with_node(child.clone()),
			}]);
			let writes = vec![
				tangram_index::Write::PutObject(Box::new(command.clone())),
				tangram_index::Write::PutProcess(Box::new(process(
					child.clone(),
					command.id.clone(),
				))),
				tangram_index::Write::PutProcess(Box::new(parent)),
			];
			let arg = tangram_index::write::Arg { writes };
			index.write(arg).await.unwrap().unwrap();
			drain(index).await;
			let enqueue = async || {
				crate::run(&index.database, async |txn| {
					Index::enqueue_update_with_kind(
						txn,
						&index.subspace,
						&tg::Either::Left(command.id.clone()),
						&super::Kind::Permission(subject.clone()),
						super::super::Source::Put,
						2,
					);
					Ok(std::ops::ControlFlow::Break(()))
				})
				.await
				.unwrap();
			};

			// The child Put must inherit the command's earlier version even if it already propagated.
			enqueue().await;
			let cutoff = index.get_transaction_id().await.unwrap();
			let permission = tangram_index::permission::put::Arg {
				created_at: 0,
				permissions: tg::authorization::Permission::Process(
					tg::authorization::permission::process::Permission::Parent,
				)
				.into(),
				resource: child.into(),
				source: tangram_index::permission::Source::Direct {
					expires_at: Some(4_000_000_000),
				},
				subject: subject.clone(),
				time_to_touch: None,
				version: None,
			};
			let writes = vec![tangram_index::Write::PutPermission(Box::new(permission))];
			let arg = tangram_index::write::Arg { writes };
			index.write(arg).await.unwrap().unwrap();
			let update = async |partition| {
				let arg = crate::tests::update_arg(Kind::Permission, 1, partition, partition + 1);
				assert_eq!(index.update(arg).await.unwrap().count, 1);
			};
			if process_first {
				update(1 - partition).await;
			}
			update(partition).await;
			let oldest = async || {
				index
					.try_get_oldest_update_transaction_id(
						Kind::Permission,
						jiff::Timestamp::UNIX_EPOCH,
					)
					.await
					.unwrap()
			};
			assert!(oldest().await.is_some_and(|version| version <= cutoff));
			drain(index).await;

			// Once caught up, another command update should finish without enqueueing the process.
			enqueue().await;
			update(partition).await;
			assert_eq!(oldest().await, None);
		})
		.await;
	}
}
