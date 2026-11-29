use {
	crate::{Db, Index, Key},
	foundationdb_tuple as fdbt, heed as lmdb,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) fn try_get_secrets_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		ids: &[tg::secret::Id],
	) -> tg::Result<Vec<Option<tangram_index::secret::Secret>>> {
		ids.iter()
			.map(|id| Self::try_get_secret_with_transaction(db, subspace, transaction, id))
			.collect()
	}

	pub(crate) fn try_get_secret_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		id: &tg::secret::Id,
	) -> tg::Result<Option<tangram_index::secret::Secret>> {
		let key = Key::Secret(crate::secret::Key::Secret(id.clone()));
		let key = Self::pack(subspace, &key);
		let bytes = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, %id, "failed to get the secret"))?;
		let Some(bytes) = bytes else {
			return Ok(None);
		};
		Ok(Some(tangram_index::secret::Secret::deserialize(bytes)?))
	}
}
