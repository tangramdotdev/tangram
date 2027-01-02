use {super::super::Index, std::collections::BTreeSet, tangram_client::prelude::*};

fn object_arg(id: &tg::object::Id) -> tangram_index::object::put::Arg {
	tangram_index::object::put::Arg {
		account: None,
		cached: false,
		checkout: None,
		children: BTreeSet::new(),
		id: id.clone(),
		metadata: tg::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage: tg::object::storage::Set::NODE,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	}
}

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

/// Check that a put of an object, a repeated put of the object, and a separate permission each grant their permission when they are applied in the order.
async fn check_object_put_grants_its_permissions(index: &Index, order: &[usize]) {
	let id = tg::object::Id::new(
		tg::object::Kind::Blob,
		&tg::process::Id::new().to_string().into_bytes().into(),
	);
	let subjects = [
		tg::authorization::Subject::Process(tg::process::Id::new()),
		tg::authorization::Subject::Process(tg::process::Id::new()),
		tg::authorization::Subject::Process(tg::process::Id::new()),
	];
	let mut first = object_arg(&id);
	first.permissions = vec![object_permission(&id, &subjects[0])];
	let mut second = object_arg(&id);
	second.permissions = vec![object_permission(&id, &subjects[1])];
	let writes = [
		tangram_index::Write::PutObject(Box::new(first)),
		tangram_index::Write::PutObject(Box::new(second)),
		tangram_index::Write::PutPermission(Box::new(object_permission(&id, &subjects[2]))),
	];
	for position in order {
		let arg = tangram_index::write::Arg {
			writes: vec![writes[*position].clone()],
		};
		index.write(arg).await.unwrap().unwrap();
	}
	let resource = tg::Id::from(id.clone());
	let granted = crate::run(&index.database, async |txn| {
		Index::get_resource_permission_subjects_with_transaction(txn, &index.subspace, &resource)
			.await
	})
	.await
	.unwrap();
	assert_eq!(
		granted,
		subjects.iter().cloned().collect(),
		"the order {order:?} lost a permission"
	);
}

#[tokio::test]
async fn an_object_put_grants_its_permissions_in_every_order() {
	let Some(options) = super::process::options() else {
		return;
	};
	super::run(&options, async |index| {
		for order in permutations(3) {
			check_object_put_grants_its_permissions(index, &order).await;
		}
	})
	.await;
}

#[tokio::test]
async fn an_older_complete_put_preserves_the_newer_storage_and_metadata() {
	let Some(options) = super::process::options() else {
		return;
	};
	super::run(&options, async |index| {
		let id: tg::object::Id = tg::blob::Id::new(b"object").into();
		let mut newer = object_arg(&id);
		newer.cached = true;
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
		for arg in [newer.clone(), older] {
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
	})
	.await;
}
