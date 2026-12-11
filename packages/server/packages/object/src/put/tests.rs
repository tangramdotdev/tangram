use {
	super::{mark_object_writes_cached, mark_object_writes_uncached},
	tangram_client::prelude::*,
};

fn object_write(storage: tg::object::storage::Set) -> tangram_index::Write {
	let arg = tangram_index::object::put::Arg {
		account: None,
		cached: false,
		checkout: None,
		children: std::collections::BTreeSet::new(),
		id: tg::blob::Id::new(b"blob").into(),
		metadata: tg::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	};
	tangram_index::Write::PutObject(Box::new(arg))
}

fn object_writes(arg: &tangram_index::write::Arg) -> Vec<(bool, tg::object::storage::Set)> {
	arg.writes
		.iter()
		.filter_map(|write| match write {
			tangram_index::Write::PutObject(arg) => Some((arg.cached, arg.storage)),
			_ => None,
		})
		.collect()
}

#[test]
fn an_uncached_object_write_claims_only_its_node() {
	let subtree = tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE;
	let node = tg::object::storage::Set::NODE;
	let mut arg = tangram_index::write::Arg {
		writes: vec![object_write(subtree), object_write(node)],
	};
	mark_object_writes_uncached(&mut arg);
	assert_eq!(object_writes(&arg), [(false, node), (false, node)]);
}

#[test]
fn a_cached_object_write_keeps_its_storage() {
	let subtree = tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE;
	let mut arg = tangram_index::write::Arg {
		writes: vec![object_write(subtree)],
	};
	mark_object_writes_cached(&mut arg);
	assert_eq!(object_writes(&arg), [(true, subtree)]);
}
