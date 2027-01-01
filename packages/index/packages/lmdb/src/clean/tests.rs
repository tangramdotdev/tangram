use {
	super::{Node, NodeKind},
	crate::{Config, Index},
	num_traits::ToPrimitive as _,
	tangram_client::prelude::*,
};

#[test]
fn candidates_merge_kind_ranges_by_timestamp() {
	let dir = tempfile::TempDir::new().unwrap();
	let config = Config {
		map_size: 1 << 30,
		max_process_depth: None,
		max_readers: 1_000,
		object_permission_time_to_touch: std::time::Duration::ZERO,
		path: dir.path().join("index"),
		posix_sem_prefix: None,
		process_data_fragment_size: 16,
		process_permission_time_to_touch: std::time::Duration::ZERO,
		read_channel_capacity: 256,
		read_request_batch_size: 64,
		read_transaction_concurrency: 4,
		write_batches: tangram_index::write::Batches::uniform(1),
		usage_aggregation_partition_total: 1,
		write_channel_capacity: 256,
	};
	let index = Index::new(&config).unwrap();
	let account = tangram_index::usage::Account::User(tg::user::Id::new());
	let object = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
	let process = tg::process::Id::new();
	let sandbox = tg::sandbox::Id::new();
	let checkout = tg::tag::Id::new().into();
	let keys = [
		(
			7,
			NodeKind::AccountObject,
			crate::clean::Key::AccountObject {
				account: account.clone(),
				object: object.clone(),
				touched_at: 7,
			},
		),
		(
			11,
			NodeKind::AccountProcess,
			crate::clean::Key::AccountProcess {
				account,
				process: process.clone(),
				touched_at: 11,
			},
		),
		(
			7,
			NodeKind::Checkout,
			crate::clean::Key::Checkout {
				id: checkout,
				touched_at: 7,
			},
		),
		(
			2,
			NodeKind::Object,
			crate::clean::Key::Object {
				id: object.clone(),
				touched_at: 2,
			},
		),
		(
			7,
			NodeKind::Object,
			crate::clean::Key::Object {
				id: object,
				touched_at: 7,
			},
		),
		(
			7,
			NodeKind::Process,
			crate::clean::Key::Process {
				id: process.clone(),
				touched_at: 7,
			},
		),
		(
			11,
			NodeKind::Process,
			crate::clean::Key::Process {
				id: process,
				touched_at: 11,
			},
		),
		(
			1,
			NodeKind::Sandbox,
			crate::clean::Key::Sandbox {
				id: sandbox.clone(),
				touched_at: 1,
			},
		),
		(
			13,
			NodeKind::Sandbox,
			crate::clean::Key::Sandbox {
				id: sandbox,
				touched_at: 13,
			},
		),
	];

	// Insert keys from each kind with interleaved timestamps and ties.
	let mut transaction = index.env.write_txn().unwrap();
	let mut keys = keys.map(|(touched_at, kind, key)| {
		let key = Index::pack(&index.subspace, &crate::Key::Clean(key));
		index.db.put(&mut transaction, &key, &[]).unwrap();
		(touched_at, kind.to_i32().unwrap(), key)
	});
	transaction.commit().unwrap();
	keys.sort_by_key(|(touched_at, kind, _)| (*touched_at, *kind));
	let cutoffs = [
		(NodeKind::Checkout, 7),
		(NodeKind::Object, 7),
		(NodeKind::Process, 11),
		(NodeKind::Sandbox, 13),
		(NodeKind::AccountObject, 7),
		(NodeKind::AccountProcess, 11),
	];
	let transaction = index.env.write_txn().unwrap();
	for batch_size in [0, 1, 4, 20] {
		let candidates = Index::clean_candidates(
			&index.db,
			&index.subspace,
			&transaction,
			&cutoffs,
			batch_size,
		)
		.unwrap();
		let actual = candidates
			.into_iter()
			.map(|candidate| {
				let kind = match candidate.node {
					Node::AccountObject { .. } => NodeKind::AccountObject,
					Node::AccountProcess { .. } => NodeKind::AccountProcess,
					Node::Checkout(_) => NodeKind::Checkout,
					Node::Object(_) => NodeKind::Object,
					Node::Process(_) => NodeKind::Process,
					Node::Sandbox(_) => NodeKind::Sandbox,
				};
				(candidate.touched_at, kind.to_i32().unwrap())
			})
			.collect::<Vec<_>>();
		let expected = keys
			.iter()
			.take(batch_size)
			.map(|(touched_at, kind, _)| (*touched_at, *kind))
			.collect::<Vec<_>>();
		assert_eq!(actual, expected);
	}
}
