use {
	crate::{Db, Index},
	foundationdb_tuple::Subspace,
	heed as lmdb,
	std::ops::Bound,
	tangram_client::prelude::*,
	tangram_index::list::{Arg, Node, Page},
};

impl Index {
	pub(crate) fn put_node_with_transaction(
		db: &Db,
		subspace: &Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		node: &Node,
	) -> tg::Result<()> {
		let key = crate::Key::Node(crate::node::Key::Node(node.specifier.clone()));
		let key = Self::pack(subspace, &key);
		let value = node.id.to_bytes();
		db.put(transaction, &key, value.as_ref())
			.map_err(|error| tg::error!(!error, "failed to put the node"))?;
		Self::put_child(db, subspace, transaction, node, None)?;
		Ok(())
	}

	pub(crate) fn put_child(
		db: &Db,
		subspace: &Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		node: &Node,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
		let key = node.key(subspace, subject);
		let value = node.serialize()?;
		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, "failed to put the child"))?;
		Ok(())
	}

	pub(crate) fn delete_child(
		db: &Db,
		subspace: &Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		node: &Node,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
		let key = node.key(subspace, subject);
		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete the child"))?;
		Ok(())
	}

	pub(crate) fn list_children_with_transaction(
		db: &Db,
		subspace: &Subspace,
		transaction: &lmdb::RoTxn<'_>,
		args: &[Arg],
		principal: &tg::Principal,
	) -> tg::Result<Vec<Vec<Node>>> {
		let subjects = if args.iter().any(|arg| arg.restricted) {
			Self::get_subjects_for_principal_with_transaction(db, subspace, transaction, principal)?
		} else {
			Vec::new()
		};
		args.iter()
			.map(|arg| {
				if !arg.restricted {
					return Self::list_child_range(db, subspace, transaction, arg, None);
				}
				let pages = subjects
					.iter()
					.map(|subject| {
						Self::list_child_range(db, subspace, transaction, arg, Some(subject))
					})
					.collect::<tg::Result<Vec<_>>>()?;
				Ok(arg.merge(pages))
			})
			.collect()
	}

	fn list_child_range(
		db: &Db,
		subspace: &Subspace,
		transaction: &lmdb::RoTxn<'_>,
		arg: &Arg,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<Vec<Node>> {
		let (start, end) = arg.range(subspace, subject);
		let range = (
			Bound::Included(start.as_slice()),
			Bound::Excluded(end.as_slice()),
		);
		let entries: Box<dyn Iterator<Item = _> + '_> = if arg.reverse {
			Box::new(
				db.rev_range(transaction, &range)
					.map_err(|error| tg::error!(!error, "failed to list the children"))?,
			)
		} else {
			Box::new(
				db.range(transaction, &range)
					.map_err(|error| tg::error!(!error, "failed to list the children"))?,
			)
		};
		let mut page = Page::default();
		for entry in entries {
			let (_, value) =
				entry.map_err(|error| tg::error!(!error, "failed to read the child"))?;
			if !page.push(arg, value)? {
				break;
			}
		}
		Ok(page.finish(arg))
	}
}
