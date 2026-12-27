use {
	crate::{Db, Index, Key},
	foundationdb_tuple as fdbt, heed as lmdb,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) fn delete_secrets_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		ids: &[tg::secret::Id],
	) -> tg::Result<()> {
		for id in ids {
			let key = Key::Secret(crate::secret::Key::Secret(id.clone()));
			let key = Self::pack(subspace, &key);
			let secret = db
				.get(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to get the secret"))?
				.map(tangram_index::secret::Secret::deserialize)
				.transpose()?;
			if let Some(secret) = secret {
				let node = tangram_index::list::Node {
					id: id.clone().into(),
					parent: secret.parent.clone(),
					specifier: secret.specifier.clone(),
				};
				Self::delete_node_with_transaction(db, subspace, transaction, &node)?;
			}
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the secret"))?;
		}
		Ok(())
	}
}
