use {
	crate::Index,
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_index::list::{Arg, Node, Page},
};

impl Index {
	pub(crate) fn put_node_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		node: &Node,
	) -> tg::Result<()> {
		let key = crate::Key::Node(crate::node::Key::Node(node.specifier.clone()));
		let key = Self::pack(subspace, &key);
		let value = node.id.to_bytes();
		txn.set(&key, value.as_ref());
		Self::put_child(txn, subspace, node, None)?;
		Ok(())
	}

	pub(crate) fn put_child(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		node: &Node,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
		let key = node.key(subspace, subject);
		let value = node.serialize()?;
		txn.set(&key, &value);
		Ok(())
	}

	pub(crate) fn delete_child(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		node: &Node,
		subject: Option<&tg::authorization::Subject>,
	) {
		let key = node.key(subspace, subject);
		txn.clear(&key);
	}

	pub(crate) async fn list_children_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		arg: &Arg,
	) -> tg::Result<ControlFlow<Vec<Node>, fdb::FdbError>> {
		let (start, end) = arg.range(subspace);
		let mut range = fdb::RangeOption {
			begin: fdb::KeySelector::first_greater_or_equal(start),
			end: fdb::KeySelector::first_greater_or_equal(end),
			limit: Some(arg.limit),
			mode: fdb::options::StreamingMode::WantAll,
			reverse: arg.reverse,
			..Default::default()
		};
		let mut page = Page::default();
		loop {
			let result = txn.get_range(&range, 1, false).await;
			let entries = crate::retry!(result);
			for entry in &entries {
				if !page.push(arg, entry.value())? {
					return Ok(ControlFlow::Break(page.finish(arg)));
				}
			}

			// Continue through a shared prefix when a long key was truncated.
			range.limit = None;
			let Some(next) = range.next_range(&entries) else {
				break;
			};
			range = next;
			range.limit = Some(arg.limit.max(64));
		}

		Ok(ControlFlow::Break(page.finish(arg)))
	}
}
