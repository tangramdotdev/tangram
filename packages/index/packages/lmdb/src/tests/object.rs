use {
	super::super::{Index, Key},
	std::collections::BTreeSet,
	tangram_client::prelude::*,
};

fn complete_metadata() -> tg::object::Metadata {
	tg::object::Metadata {
		subtree: tg::object::metadata::Subtree {
			count: Some(1),
			depth: Some(1),
			size: Some(1),
			solvable: Some(false),
			solved: Some(true),
		},
		..Default::default()
	}
}

fn object_arg(
	id: tg::object::Id,
	checkout: Option<tg::artifact::Id>,
) -> tangram_index::object::put::Arg {
	tangram_index::object::put::Arg {
		account: None,
		cached: true,
		checkout,
		children: BTreeSet::new(),
		id,
		metadata: complete_metadata(),
		permissions: Vec::new(),
		put: [1; 16],
		storage: tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 10,
	}
}

async fn drain_updates(index: &Index) -> usize {
	let mut count = 0;
	for kind in [
		tangram_index::update::Kind::Permission,
		tangram_index::update::Kind::StorageAndMetadata,
		tangram_index::update::Kind::UsagePropagation,
	] {
		loop {
			let arg = crate::tests::update_arg(kind, 100);
			let output = index.update(arg).await.unwrap();
			if output.count == 0 {
				break;
			}
			count += output.count;
		}
	}
	count
}

fn put_checkout_arg(id: tg::artifact::Id) -> tangram_index::checkout::put::Arg {
	tangram_index::checkout::put::Arg {
		dependencies: Vec::new(),
		id: id.into(),
		pointer: None,
		put: [1; 16],
		replace: false,
		touched_at: 0,
	}
}

fn relationship_exists(
	index: &Index,
	object: &tg::object::Id,
	checkout: &tg::artifact::Id,
) -> bool {
	let transaction = index.env.read_txn().unwrap();
	let key = Key::Object(crate::object::Key::ObjectCheckout {
		checkout: checkout.clone(),
		object: object.clone(),
	});
	let key = Index::pack(&index.subspace, &key);

	index.db.get(&transaction, &key).unwrap().is_some()
}

#[tokio::test]
async fn put_updates_put_while_honoring_time_to_touch() {
	let (_directory, index) = super::new_index();
	let id = tg::object::Id::new(
		tg::object::Kind::Blob,
		&b"object".as_slice().to_vec().into(),
	);
	let mut arg = object_arg(id.clone(), None);
	arg.time_to_touch = std::time::Duration::from_secs(100);
	let write_arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutObject(Box::new(arg.clone()))],
	};
	index.write(write_arg).await.unwrap().unwrap();
	arg.put = [2; 16];
	arg.touched_at = 20;
	let write_arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutObject(Box::new(arg))],
	};
	index.write(write_arg).await.unwrap().unwrap();

	let object = index
		.try_get_objects(&[id])
		.await
		.unwrap()
		.pop()
		.unwrap()
		.unwrap();
	assert_eq!(object.put, [2; 16]);
	assert_eq!(object.touched_at, 10);
}

#[tokio::test]
async fn replacing_or_removing_an_object_checkout_removes_the_previous_relationship() {
	let (_directory, index) = super::new_index();
	let object = tg::object::Id::new(
		tg::object::Kind::Blob,
		&b"object".as_slice().to_vec().into(),
	);
	let checkout_a = tg::artifact::Id::from(tg::file::Id::new(b"checkout_a"));
	let checkout_b = tg::artifact::Id::from(tg::file::Id::new(b"checkout_b"));
	let tag = tg::tag::Id::new();
	let arg = tangram_index::write::Arg {
		writes: vec![
			tangram_index::Write::PutCheckout(Box::new(put_checkout_arg(checkout_a.clone()))),
			tangram_index::Write::PutObject(Box::new(object_arg(
				object.clone(),
				Some(checkout_a.clone()),
			))),
			tangram_index::Write::PutTag(Box::new(tangram_index::tag::put::Arg {
				captures: tangram_index::capture::Captures::default(),
				groups: Vec::new(),
				permissions: Vec::new(),
				touched_at: 0,
				version: "initial".into(),
				account: None,
				id: tag,
				name: "tag".to_owned(),
				parent: None,
				specifier: "tag".parse().unwrap(),
				target: tg::Either::Left(object.clone()),
			})),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	assert!(relationship_exists(&index, &object, &checkout_a));
	let output = index
		.clean(tangram_index::clean::Arg {
			batch_size: 100,
			max_object_touched_at: 0,
			max_process_touched_at: 0,
			max_sandbox_touched_at: 0,
			now: 0,
			partition_end: 1,
			partition_start: 0,
			time_to_touch: std::time::Duration::ZERO,
			usage: None,
		})
		.await
		.unwrap();
	assert!(output.checkouts.is_empty());

	let arg = tangram_index::write::Arg {
		writes: vec![
			tangram_index::Write::PutCheckout(Box::new(put_checkout_arg(checkout_b.clone()))),
			tangram_index::Write::PutObject(Box::new(object_arg(
				object.clone(),
				Some(checkout_b.clone()),
			))),
		],
	};
	index.write(arg).await.unwrap().unwrap();

	let indexed = index
		.try_get_objects(std::slice::from_ref(&object))
		.await
		.unwrap()
		.pop()
		.unwrap()
		.unwrap();
	assert_eq!(indexed.checkout, Some(checkout_b.clone()));
	assert!(!relationship_exists(&index, &object, &checkout_a));
	assert!(relationship_exists(&index, &object, &checkout_b));

	let output = index
		.clean(tangram_index::clean::Arg {
			batch_size: 100,
			max_object_touched_at: 0,
			max_process_touched_at: 0,
			max_sandbox_touched_at: 0,
			now: 0,
			partition_end: 1,
			partition_start: 0,
			time_to_touch: std::time::Duration::ZERO,
			usage: None,
		})
		.await
		.unwrap();
	let checkouts = output
		.checkouts
		.into_iter()
		.map(|checkout| checkout.id)
		.collect::<Vec<_>>();
	assert_eq!(checkouts, vec![checkout_a.into()]);

	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutObject(Box::new(object_arg(
			object.clone(),
			None,
		)))],
	};
	index.write(arg).await.unwrap().unwrap();

	let indexed = index
		.try_get_objects(std::slice::from_ref(&object))
		.await
		.unwrap()
		.pop()
		.unwrap()
		.unwrap();
	assert_eq!(indexed.checkout, None);
	assert!(!relationship_exists(&index, &object, &checkout_b));

	let output = index
		.clean(tangram_index::clean::Arg {
			batch_size: 100,
			max_object_touched_at: 0,
			max_process_touched_at: 0,
			max_sandbox_touched_at: 0,
			now: 0,
			partition_end: 1,
			partition_start: 0,
			time_to_touch: std::time::Duration::ZERO,
			usage: None,
		})
		.await
		.unwrap();
	let checkouts = output
		.checkouts
		.into_iter()
		.map(|checkout| checkout.id)
		.collect::<Vec<_>>();
	assert_eq!(checkouts, vec![checkout_b.into()]);
}

#[tokio::test]
async fn an_older_put_does_not_replace_the_object_checkout() {
	let (_directory, index) = super::new_index();
	let object = tg::object::Id::new(
		tg::object::Kind::Blob,
		&b"object".as_slice().to_vec().into(),
	);
	let checkout_a = tg::artifact::Id::from(tg::file::Id::new(b"checkout_a"));
	let checkout_b = tg::artifact::Id::from(tg::file::Id::new(b"checkout_b"));

	// Write the newer put of the object, in checkout A, before the older put, in checkout B, as the cache keeps the newer put's checkout pointer in either order.
	let mut newer = object_arg(object.clone(), Some(checkout_a.clone()));
	newer.put = [2; 16];
	let older = object_arg(object.clone(), Some(checkout_b.clone()));
	let arg = tangram_index::write::Arg {
		writes: vec![
			tangram_index::Write::PutCheckout(Box::new(put_checkout_arg(checkout_a.clone()))),
			tangram_index::Write::PutCheckout(Box::new(put_checkout_arg(checkout_b.clone()))),
			tangram_index::Write::PutObject(Box::new(newer)),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutObject(Box::new(older))],
	};
	index.write(arg).await.unwrap().unwrap();

	let indexed = index
		.try_get_objects(std::slice::from_ref(&object))
		.await
		.unwrap()
		.pop()
		.unwrap()
		.unwrap();
	assert_eq!(indexed.put, [2; 16]);
	assert_eq!(indexed.checkout, Some(checkout_a.clone()));
	assert!(relationship_exists(&index, &object, &checkout_a));
	assert!(!relationship_exists(&index, &object, &checkout_b));
}

#[tokio::test]
async fn a_newer_incomplete_put_without_a_checkout_removes_the_object_checkout() {
	let object = tg::object::Id::new(
		tg::object::Kind::Blob,
		&b"object".as_slice().to_vec().into(),
	);
	let checkout_a = tg::artifact::Id::from(tg::file::Id::new(b"checkout_a"));

	for reverse in [false, true] {
		let (_directory, index) = super::new_index();
		let older = object_arg(object.clone(), Some(checkout_a.clone()));
		let mut newer = object_arg(object.clone(), None);
		newer.metadata = tg::object::Metadata::default();
		newer.put = [2; 16];
		newer.storage = tg::object::storage::Set::NODE;
		let (first, second) = if reverse {
			(newer, older)
		} else {
			(older, newer)
		};

		let arg = tangram_index::write::Arg {
			writes: vec![
				tangram_index::Write::PutCheckout(Box::new(put_checkout_arg(checkout_a.clone()))),
				tangram_index::Write::PutObject(Box::new(first)),
			],
		};
		index.write(arg).await.unwrap().unwrap();
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutObject(Box::new(second))],
		};
		index.write(arg).await.unwrap().unwrap();

		let indexed = index
			.try_get_objects(std::slice::from_ref(&object))
			.await
			.unwrap()
			.pop()
			.unwrap()
			.unwrap();
		assert_eq!(indexed.put, [2; 16]);
		assert_eq!(indexed.checkout, None);
		assert_eq!(indexed.metadata, complete_metadata());
		assert_eq!(
			indexed.storage,
			tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
		);
		assert!(!relationship_exists(&index, &object, &checkout_a));
	}
}

/// Create a permission on an object for a subject.
fn object_permission(
	id: &tg::object::Id,
	subject: &tg::authorization::Subject,
) -> tangram_index::permission::put::Arg {
	tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		)
		.into(),
		resource: id.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(100),
		},
		subject: subject.clone(),
		time_to_touch: Some(std::time::Duration::ZERO),
		version: None,
	}
}

/// Get every order of the numbers below the length.
fn permutations(length: usize) -> Vec<Vec<usize>> {
	if length == 0 {
		return vec![Vec::new()];
	}
	let mut output = Vec::new();
	for order in permutations(length - 1) {
		for position in 0..=order.len() {
			let mut order = order.clone();
			order.insert(position, length - 1);
			output.push(order);
		}
	}
	output
}

#[tokio::test]
async fn an_object_put_grants_its_permissions_in_every_order() {
	for order in permutations(3) {
		let (_directory, index) = super::new_index();
		let id = tg::object::Id::new(
			tg::object::Kind::Blob,
			&b"object".as_slice().to_vec().into(),
		);
		let subjects = [
			tg::authorization::Subject::Process(tg::process::Id::new()),
			tg::authorization::Subject::Process(tg::process::Id::new()),
			tg::authorization::Subject::Process(tg::process::Id::new()),
		];

		// Create a put of the object with a permission, a repeated put of the object with another permission, and a separate permission.
		let mut first = object_arg(id.clone(), None);
		first.permissions = vec![object_permission(&id, &subjects[0])];
		let mut second = object_arg(id.clone(), None);
		second.permissions = vec![object_permission(&id, &subjects[1])];
		let writes = [
			tangram_index::Write::PutObject(Box::new(first)),
			tangram_index::Write::PutObject(Box::new(second)),
			tangram_index::Write::PutPermission(Box::new(object_permission(&id, &subjects[2]))),
		];

		// Apply the writes in the order.
		for position in &order {
			let arg = tangram_index::write::Arg {
				writes: vec![writes[*position].clone()],
			};
			index.write(arg).await.unwrap().unwrap();
		}

		// Verify that every subject has its permission on the object.
		let transaction = index.env.read_txn().unwrap();
		let granted = Index::get_resource_permission_subjects_with_transaction(
			&index.db,
			&index.subspace,
			&transaction,
			&id.clone().into(),
		)
		.unwrap();
		assert_eq!(
			granted,
			subjects.iter().cloned().collect(),
			"the order {order:?} lost a permission"
		);
	}
}

#[tokio::test]
async fn an_object_put_rejects_a_permission_on_another_resource() {
	let (_directory, index) = super::new_index();
	let id = tg::object::Id::new(
		tg::object::Kind::Blob,
		&b"object".as_slice().to_vec().into(),
	);
	let other = tg::object::Id::new(tg::object::Kind::Blob, &b"other".as_slice().to_vec().into());
	let subject = tg::authorization::Subject::Process(tg::process::Id::new());
	let mut arg = object_arg(id, None);
	arg.permissions = vec![object_permission(&other, &subject)];
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutObject(Box::new(arg))],
	};
	let result = index.write(arg).await.unwrap();
	assert!(
		result.is_err(),
		"the put should reject a permission on another object"
	);
}

#[tokio::test]
async fn repeating_an_unchanged_put_of_a_shared_child_enqueues_no_update() {
	let (_directory, index) = super::new_index();
	let time_to_touch = std::time::Duration::from_secs(100);

	// Put a child and parents that share it.
	let child = tg::object::Id::new(tg::object::Kind::Blob, &b"child".as_slice().to_vec().into());
	let mut child_arg = object_arg(child.clone(), None);
	child_arg.time_to_touch = time_to_touch;
	let mut writes = vec![tangram_index::Write::PutObject(Box::new(child_arg.clone()))];
	for n in 0..64u32 {
		let parent = tg::object::Id::new(
			tg::object::Kind::Directory,
			&n.to_le_bytes().as_slice().to_vec().into(),
		);
		let mut arg = object_arg(parent, None);
		arg.children = [child.clone()].into();
		arg.time_to_touch = time_to_touch;
		writes.push(tangram_index::Write::PutObject(Box::new(arg)));
	}
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	assert!(drain_updates(&index).await > 0);

	// Put the child again within the time to touch, which must not enqueue an update that would read its parents.
	child_arg.touched_at += 1;
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutObject(Box::new(child_arg))],
	};
	index.write(arg).await.unwrap().unwrap();
	assert_eq!(drain_updates(&index).await, 0);
}

#[tokio::test]
async fn a_newer_complete_put_replaces_storage_and_metadata() {
	let (_directory, index) = super::new_index();
	let id: tg::object::Id = tg::blob::Id::new(b"object").into();
	let mut newer = object_arg(id.clone(), None);
	newer.put = [2; 16];
	newer.metadata.subtree = tg::object::metadata::Subtree {
		count: Some(1),
		depth: Some(1),
		size: Some(6),
		solvable: Some(false),
		solved: Some(true),
	};
	newer.storage = tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE;
	assert!(newer.complete());
	let mut older = newer.clone();
	older.put = [1; 16];
	older.storage = tg::object::storage::Set::NODE;
	older.metadata.subtree.size = Some(7);
	assert!(older.complete());
	for arg in [older, newer.clone()] {
		let writes = vec![tangram_index::Write::PutObject(Box::new(arg))];
		index
			.write(tangram_index::write::Arg { writes })
			.await
			.unwrap()
			.unwrap();
	}
	let objects = index.try_get_objects(&[id]).await.unwrap();
	let object = objects[0].as_ref().unwrap();
	assert_eq!(object.put, newer.put);
	assert_eq!(object.metadata, newer.metadata);
	assert_eq!(object.storage, newer.storage);
}
