use {
	crate::{Db, Index, Key},
	foundationdb_tuple as fdbt, heed as lmdb,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) fn put_secrets_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		args: &[tangram_index::secret::put::Arg],
	) -> tg::Result<()> {
		for arg in args {
			// Put the groups, which are the secret's ancestors that were created with it, and their permissions.
			Self::put_groups_with_transaction(db, subspace, transaction, &arg.groups)?;

			// Put the secret and its node.
			let key = Key::Secret(crate::secret::Key::Secret(arg.id.clone()));
			let key = Self::pack(subspace, &key);
			let value = tangram_index::secret::Secret {
				parent: arg.parent.clone(),
				specifier: arg.specifier.clone(),
			}
			.serialize()?;
			db.put(transaction, &key, &value)
				.map_err(|error| tg::error!(!error, "failed to put the secret"))?;
			let key = Key::Node(crate::node::Key::Node(arg.specifier.clone()));
			let key = Self::pack(subspace, &key);
			let value = tg::Id::from(arg.id.clone()).to_bytes();
			db.put(transaction, &key, value.as_ref())
				.map_err(|error| tg::error!(!error, "failed to put the node"))?;

			// Put the permissions, which put the visibility entries of the secret and its ancestors.
			Self::put_permissions_with_transaction(db, subspace, transaction, &arg.permissions)?;
		}

		Ok(())
	}
}
