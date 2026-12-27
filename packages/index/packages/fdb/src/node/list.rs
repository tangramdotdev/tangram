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
		args: &[Arg],
		principal: &tg::Principal,
	) -> tg::Result<ControlFlow<Vec<Vec<Node>>, fdb::FdbError>> {
		// Resolve membership and scan the corresponding ranges at the same read version.
		let subjects = if args.iter().any(|arg| arg.restricted) {
			crate::propagate!(
				Self::get_subjects_for_principal_with_transaction(txn, subspace, principal).await
			)
		} else {
			Vec::new()
		};
		let reads = args.iter().map(|arg| async {
			if !arg.restricted {
				return Self::list_child_range(txn, subspace, arg, None).await;
			}
			let ranges = subjects
				.iter()
				.map(|subject| Self::list_child_range(txn, subspace, arg, Some(subject)));
			let mut pages = Vec::with_capacity(subjects.len());
			for result in futures::future::try_join_all(ranges).await? {
				match result {
					ControlFlow::Break(page) => pages.push(page),
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				}
			}
			Ok(ControlFlow::Break(arg.merge(pages)))
		});
		let mut pages = Vec::with_capacity(args.len());
		for result in futures::future::try_join_all(reads).await? {
			match result {
				ControlFlow::Break(page) => pages.push(page),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}
		Ok(ControlFlow::Break(pages))
	}

	async fn list_child_range(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		arg: &Arg,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<ControlFlow<Vec<Node>, fdb::FdbError>> {
		let (start, end) = arg.range(subspace, subject);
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
