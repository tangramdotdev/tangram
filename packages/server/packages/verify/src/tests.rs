#[test]
fn exhaustion_preserves_partial_proofs_and_independent_batch_outcomes() {
	use {
		crate::Component,
		tangram_client as tg,
		tangram_server_core::authorization::{Outcome, Output},
	};
	let node = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::NODE,
	);
	let mut requested = node;
	requested.insert(tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	));
	let storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
	let empty_storage = storage.empty_like();
	let partial = Output {
		expires_at: Some(42),
		outcome: Outcome::Unsatisfied,
		permissions: node,
	};
	let complete = Output {
		expires_at: None,
		outcome: Outcome::Satisfied,
		permissions: requested,
	};
	let requirements = [
		(requested, storage),
		(requested, empty_storage),
		(node, empty_storage),
	];
	let outputs = Component::verify_outputs(
		vec![Some(partial), Some(complete), None],
		vec![storage, empty_storage, empty_storage],
		vec![Vec::new(); 3],
		&requirements,
		&[true, true, false],
	);
	assert_eq!(outputs[0].outcome, Outcome::Exhausted);
	assert_eq!(outputs[0].permissions, node);
	assert_eq!(outputs[0].storage, storage);
	assert_eq!(outputs[0].expires_at, Some(42));
	assert_eq!(outputs[1].outcome, Outcome::Satisfied);
	assert_eq!(outputs[2].outcome, Outcome::Unsatisfied);
	assert!(outputs[2].permissions.is_empty());
}

#[test]
fn capture_preserves_partial_proofs_without_hiding_exhaustion() {
	use {
		crate::Component,
		tangram_client as tg,
		tangram_server_core::authorization::{Outcome, Output},
	};
	let node = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::NODE,
	);
	let storage = tg::storage::Set::Object(tg::object::storage::Set::empty());
	let partial = Output {
		expires_at: None,
		outcome: Outcome::Exhausted,
		permissions: node,
	};
	let mut requested = node;
	requested.insert(tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	));
	let requirements = [(requested, storage); 2];
	let outputs = Component::verify_outputs(
		vec![None, Some(partial)],
		vec![storage; 2],
		vec![Vec::new(); 2],
		&requirements,
		&[true; 2],
	);
	assert_eq!(outputs[0].outcome, Outcome::Exhausted);
	assert!(outputs[0].permissions.is_empty());
	assert_eq!(outputs[1].outcome, Outcome::Exhausted);
	assert_eq!(outputs[1].permissions, node);
}

#[test]
fn required_updates_cover_only_what_the_items_are_missing() {
	use {
		crate::{Component, Item},
		std::collections::BTreeSet,
		tangram_client::{self as tg, authorization::permission},
		tangram_server_core::verify::Arg,
	};
	let item = |id, permissions, storage| {
		let arg = Arg {
			permissions,
			principal: tg::Principal::Anonymous,
			resource: tg::Selector::Id(id),
			storage,
			tokens: Vec::new(),
			trusted: None,
		};
		Item::new(arg, None, None).unwrap()
	};
	let object = |permissions, storage| {
		item(
			tg::Id::new_uuidv7(tg::id::Kind::File),
			permission::Set::Object(permissions),
			tg::storage::Set::Object(storage),
		)
	};
	let lmdb =
		tangram_server_core::config::Index::Lmdb(tangram_server_core::config::LmdbIndex::default());
	let fdb =
		tangram_server_core::config::Index::Fdb(tangram_server_core::config::FdbIndex::default());
	let no_permissions = permission::object::Set::empty();
	let no_storage = tg::object::storage::Set::empty();
	let node_storage = tg::object::storage::Set::NODE;
	let subtree_storage = node_storage | tg::object::storage::Set::SUBTREE;

	// A sandbox grant and a node's own storage require only writes.
	let sandbox = item(
		tg::sandbox::Id::new().into(),
		permission::Set::Sandbox(permission::sandbox::Set::PARENT),
		tg::storage::Set::Object(no_storage),
	);
	let parent = item(
		tg::process::Id::new().into(),
		permission::Set::Process(permission::process::Set::PARENT),
		tg::storage::Set::Process(tg::process::storage::Set::NODE),
	);
	let items = [
		sandbox.clone(),
		parent,
		object(no_permissions, no_storage),
		object(no_permissions, node_storage),
	];
	assert!(Component::required_updates(&items, &lmdb, false).is_empty());

	// A missing node cannot gain subtree storage through an update.
	let mut items = [object(no_permissions, subtree_storage)];
	assert!(Component::required_updates(&items, &lmdb, false).is_empty());
	assert!(Component::required_updates(&items, &fdb, false).is_empty());

	// A stored node can gain subtree storage through an update.
	items[0].stored = tg::storage::Set::Object(node_storage);
	let expected = BTreeSet::from([tg::index::Update::StorageAndMetadata]);
	assert_eq!(Component::required_updates(&items, &lmdb, false), expected);

	// Object permissions can depend on an object put in FoundationDB.
	let both = BTreeSet::from([
		tg::index::Update::Permission,
		tg::index::Update::StorageAndMetadata,
	]);
	let expected = BTreeSet::from([tg::index::Update::Permission]);
	let items = [object(permission::object::Set::NODE, no_storage)];
	assert_eq!(Component::required_updates(&items, &lmdb, false), expected);
	assert_eq!(Component::required_updates(&items, &lmdb, true), both);
	assert_eq!(Component::required_updates(&items, &fdb, false), both);

	// Process node and subtree permissions can derive from other processes without object storage.
	for permissions in [
		permission::process::Set::NODE,
		permission::process::Set::SUBTREE,
	] {
		let process = item(
			tg::process::Id::new().into(),
			permission::Set::Process(permissions),
			tg::storage::Set::Process(tg::process::storage::Set::empty()),
		);
		let items = [sandbox.clone(), process];
		assert_eq!(Component::required_updates(&items, &lmdb, false), expected);
		assert_eq!(Component::required_updates(&items, &lmdb, true), both);
		assert_eq!(Component::required_updates(&items, &fdb, false), expected);
	}

	// Process output permissions can depend on the storage update for an object put.
	let process = item(
		tg::process::Id::new().into(),
		permission::Set::Process(permission::process::Set::NODE_OUTPUT_OBJECTS),
		tg::storage::Set::Process(tg::process::storage::Set::empty()),
	);
	let items = [process];
	assert_eq!(Component::required_updates(&items, &lmdb, false), expected);
	assert_eq!(Component::required_updates(&items, &fdb, false), both);
}
