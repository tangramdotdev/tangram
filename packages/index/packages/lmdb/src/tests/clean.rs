use {
	super::super::{Index, Kind, clean::NodeKind},
	num_traits::ToPrimitive as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
};

fn count_clean_keys(index: &Index) -> usize {
	let transaction = index.env.read_txn().unwrap();
	let prefix = Index::pack(&index.subspace, &(Kind::Clean.to_i32().unwrap(),));
	index
		.db
		.prefix_iter(&transaction, &prefix)
		.unwrap()
		.map(Result::unwrap)
		.count()
}

fn count_subject_permissions(index: &Index, subject: &tg::authorization::Subject) -> usize {
	let transaction = index.env.read_txn().unwrap();
	let prefix = Index::pack(
		&index.subspace,
		&(
			Kind::SubjectPermission.to_i32().unwrap(),
			subject.to_string(),
		),
	);
	index
		.db
		.prefix_iter(&transaction, &prefix)
		.unwrap()
		.map(Result::unwrap)
		.count()
}

#[tokio::test]
async fn object_output_includes_the_deleted_put_and_touched_at() {
	for touched_at in [i64::MIN, 7, i64::MAX] {
		let (_dir, index) = super::new_index();
		let id = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
		let object = tangram_index::object::put::Arg {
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
			touched_at,
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutObject(Box::new(object))],
		};
		index.write(arg).await.unwrap().unwrap();
		let arg = tangram_index::clean::Arg {
			batch_size: 1,
			max_object_touched_at: touched_at,
			max_process_touched_at: i64::MIN,
			max_sandbox_touched_at: i64::MIN,
			now: touched_at,
			partition_end: 1,
			partition_start: 0,
			time_to_touch: std::time::Duration::ZERO,
			usage: None,
		};
		let output = index.clean(arg).await.unwrap();
		assert_eq!(output.objects.len(), 1);
		assert_eq!(output.objects[0].id, id);
		assert_eq!(output.objects[0].put, [1; 16]);
		assert_eq!(output.objects[0].touched_at, touched_at);
	}
}

#[tokio::test]
async fn deleting_a_process_deletes_all_permissions_it_holds() {
	let (_dir, index) = super::new_index();
	let command = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
	let object = tg::object::Id::new(tg::object::Kind::Blob, &vec![1].into());
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let subtree = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let put_object = |id| {
		tangram_index::Write::PutObject(Box::new(tangram_index::object::put::Arg {
			account: None,
			cached: false,
			checkout: None,
			children: BTreeSet::new(),
			id,
			metadata: tg::object::Metadata::default(),
			permissions: Vec::new(),
			put: [1; 16],
			storage: tg::object::storage::Set::NODE,
			time_to_touch: std::time::Duration::ZERO,
			touched_at: 0,
		}))
	};
	index
		.write(tangram_index::write::Arg {
			writes: vec![
				put_object(command.clone()),
				put_object(object.clone()),
				tangram_index::Write::PutProcess(Box::new(tangram_index::process::put::Arg {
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
				})),
				tangram_index::Write::PutPermission(Box::new(
					tangram_index::permission::put::Arg {
						created_at: 0,
						permissions: subtree.into(),
						resource: command.into(),
						source: tangram_index::permission::Source::Direct { expires_at: None },
						subject: subject.clone(),
						time_to_touch: None,
						version: None,
					},
				)),
				tangram_index::Write::PutPermission(Box::new(
					tangram_index::permission::put::Arg {
						created_at: 0,
						permissions: subtree.into(),
						resource: object.into(),
						source: tangram_index::permission::Source::Direct {
							expires_at: Some(10),
						},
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
	assert_eq!(count_subject_permissions(&index, &subject), 2);

	loop {
		let output = index
			.clean(tangram_index::clean::Arg {
				batch_size: 100,
				max_object_touched_at: i64::MAX,
				max_process_touched_at: i64::MAX,
				max_sandbox_touched_at: i64::MAX,
				now: i64::MAX,
				partition_end: 1,
				partition_start: 0,
				time_to_touch: std::time::Duration::ZERO,
				usage: None,
			})
			.await
			.unwrap();
		if output.done {
			break;
		}
	}

	assert_eq!(count_subject_permissions(&index, &subject), 0);
}

#[tokio::test]
async fn account_and_entity_candidates_share_the_clean_batch() {
	let (_dir, index) = super::new_index();
	let object = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
	let account = tangram_index::usage::Account::User(tg::user::Id::new());
	let arg = tangram_index::write::Arg {
		writes: vec![
			tangram_index::Write::PutObject(Box::new(tangram_index::object::put::Arg {
				account: None,
				cached: false,
				checkout: None,
				children: BTreeSet::new(),
				id: object.clone(),
				metadata: tg::object::Metadata::default(),
				permissions: Vec::new(),
				put: [1; 16],
				storage: tg::object::storage::Set::NODE,
				time_to_touch: std::time::Duration::ZERO,
				touched_at: 1,
			})),
			tangram_index::Write::PutAccountObject(Box::new(
				tangram_index::usage::storage::put::ObjectArg {
					account,
					object,
					touched_at: 1,
				},
			)),
		],
	};
	index.write(arg).await.unwrap().unwrap();
	assert_eq!(count_clean_keys(&index), 2);

	let output = index
		.clean(tangram_index::clean::Arg {
			batch_size: 1,
			max_object_touched_at: i64::MAX,
			max_process_touched_at: i64::MAX,
			max_sandbox_touched_at: i64::MAX,
			now: i64::MAX,
			partition_end: 1,
			partition_start: 0,
			time_to_touch: std::time::Duration::ZERO,
			usage: None,
		})
		.await
		.unwrap();
	assert!(!output.done);
	assert_eq!(count_clean_keys(&index), 1);
}

#[tokio::test]
async fn cleaning_does_not_decode_keys_newer_than_their_kind_cutoff() {
	let (_dir, index) = super::new_index();
	// Leave the keys incomplete so decoding them would fail if any scan reaches them.
	let mut transaction = index.env.write_txn().unwrap();
	for (kind, touched_at) in [
		(NodeKind::AccountObject, 8_i64),
		(NodeKind::AccountProcess, 12),
		(NodeKind::Checkout, 8),
		(NodeKind::Object, 8),
		(NodeKind::Process, 12),
		(NodeKind::Sandbox, 14),
	] {
		let key = Index::pack(
			&index.subspace,
			&(
				Kind::Clean.to_i32().unwrap(),
				kind.to_i32().unwrap(),
				touched_at,
			),
		);
		index.db.put(&mut transaction, &key, &[]).unwrap();
	}
	transaction.commit().unwrap();
	let arg = tangram_index::clean::Arg {
		batch_size: 100,
		max_object_touched_at: 7,
		max_process_touched_at: 11,
		max_sandbox_touched_at: 13,
		now: 20,
		partition_end: 1,
		partition_start: 0,
		time_to_touch: std::time::Duration::ZERO,
		usage: None,
	};
	let output = index.clean(arg).await.unwrap();
	assert!(output.done);
	assert_eq!(count_clean_keys(&index), 6);
}

#[tokio::test]
async fn cleaning_respects_each_kind_cutoff() {
	let (_dir, index) = super::new_index();
	let writes = [7, 8, 13, 14]
		.into_iter()
		.map(|touched_at| {
			let id = tg::object::Id::new(
				tg::object::Kind::Blob,
				&vec![u8::try_from(touched_at).unwrap()].into(),
			);
			let arg = tangram_index::object::put::Arg {
				account: None,
				cached: false,
				checkout: None,
				children: BTreeSet::new(),
				id,
				metadata: tg::object::Metadata::default(),
				permissions: Vec::new(),
				put: [1; 16],
				storage: tg::object::storage::Set::NODE,
				time_to_touch: std::time::Duration::ZERO,
				touched_at,
			};
			tangram_index::Write::PutObject(Box::new(arg))
		})
		.collect();
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().unwrap();
	let arg = tangram_index::clean::Arg {
		batch_size: 100,
		max_object_touched_at: 7,
		max_process_touched_at: 11,
		max_sandbox_touched_at: 13,
		now: 20,
		partition_end: 1,
		partition_start: 0,
		time_to_touch: std::time::Duration::ZERO,
		usage: None,
	};
	let output = index.clean(arg.clone()).await.unwrap();
	assert_eq!(output.objects.len(), 1);
	assert_eq!(output.objects[0].touched_at, 7);
	assert_eq!(count_clean_keys(&index), 3);
	let output = index.clean(arg).await.unwrap();
	assert!(output.done);
	assert_eq!(count_clean_keys(&index), 3);
}
