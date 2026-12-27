use {
	crate::{Index, Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) async fn delete_secrets_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		ids: &[tg::secret::Id],
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		for id in ids {
			let key = Key::Secret(crate::secret::Key::Secret(id.clone()));
			let key = Self::pack(subspace, &key);
			let result = txn.get(&key, false).await;
			let secret = crate::retry!(result)
				.map(|bytes| tangram_index::secret::Secret::deserialize(&bytes))
				.transpose()?;
			if let Some(secret) = secret {
				let node = tangram_index::list::Node {
					id: id.clone().into(),
					parent: secret.parent.clone(),
					specifier: secret.specifier.clone(),
				};
				crate::propagate!(Self::delete_node_with_transaction(txn, subspace, &node).await);
			}
			txn.clear(&key);
		}
		Ok(ControlFlow::Break(()))
	}
}
