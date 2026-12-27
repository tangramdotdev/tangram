use {
	crate::{Index, Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) async fn put_secrets_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		args: &[tangram_index::secret::put::Arg],
		partition_totals: crate::PartitionTotals,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		for arg in args {
			// Put the groups, which are the secret's ancestors that were created with it, and their permissions.
			crate::propagate!(
				Self::put_groups_with_transaction(txn, subspace, &arg.groups, partition_totals)
					.await
			);

			// Put the secret and its node.
			let key = Key::Secret(crate::secret::Key::Secret(arg.id.clone()));
			let key = Self::pack(subspace, &key);
			let value = tangram_index::secret::Secret {
				parent: arg.parent.clone(),
				specifier: arg.specifier.clone(),
			}
			.serialize()?;
			txn.set(&key, &value);
			let node = tangram_index::list::Node {
				id: arg.id.clone().into(),
				parent: arg.parent.clone(),
				specifier: arg.specifier.clone(),
			};
			Self::put_node_with_transaction(txn, subspace, &node)?;

			// Put the permissions, which put the visibility entries of the secret and its ancestors.
			crate::propagate!(
				Self::put_permissions_with_transaction(
					txn,
					subspace,
					&arg.permissions,
					partition_totals
				)
				.await
			);
		}

		Ok(ControlFlow::Break(()))
	}
}
