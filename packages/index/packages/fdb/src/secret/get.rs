use {
	crate::{Index, Key},
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) async fn try_get_secrets_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		ids: &[tg::secret::Id],
	) -> tg::Result<ControlFlow<Vec<Option<tangram_index::secret::Secret>>, fdb::FdbError>> {
		let results = futures::future::try_join_all(
			ids.iter()
				.map(|id| Self::try_get_secret_with_transaction(txn, subspace, id)),
		)
		.await?;
		let mut secrets = Vec::with_capacity(results.len());
		for result in results {
			let secret = match result {
				ControlFlow::Break(secret) => secret,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			secrets.push(secret);
		}

		Ok(ControlFlow::Break(secrets))
	}

	pub(crate) async fn try_get_secret_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::secret::Id,
	) -> tg::Result<ControlFlow<Option<tangram_index::secret::Secret>, fdb::FdbError>> {
		let key = Key::Secret(crate::secret::Key::Secret(id.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let bytes = crate::retry!(result);
		let Some(bytes) = bytes else {
			return Ok(ControlFlow::Break(None));
		};
		let secret = Some(tangram_index::secret::Secret::deserialize(&bytes)?);

		Ok(ControlFlow::Break(secret))
	}
}
