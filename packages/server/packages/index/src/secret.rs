use {super::Index, tangram_client::prelude::*, tangram_index as index};

impl Index {
	pub async fn try_get_secrets(
		&self,
		ids: &[tg::secret::Id],
	) -> tg::Result<Vec<Option<index::secret::Secret>>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.try_get_secrets(ids).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.try_get_secrets(ids).await,
		}
	}

	pub async fn put_secrets(&self, args: &[index::secret::put::Arg]) -> tg::Result<()> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.put_secrets(args).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.put_secrets(args).await,
		}
	}

	pub async fn delete_secrets(&self, ids: &[tg::secret::Id]) -> tg::Result<()> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.delete_secrets(ids).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.delete_secrets(ids).await,
		}
	}
}

impl index::secret::Index for Index {
	async fn try_get_secrets(
		&self,
		ids: &[tg::secret::Id],
	) -> tg::Result<Vec<Option<index::secret::Secret>>> {
		self.try_get_secrets(ids).await
	}

	async fn put_secrets(&self, args: &[index::secret::put::Arg]) -> tg::Result<()> {
		self.put_secrets(args).await
	}

	async fn delete_secrets(&self, ids: &[tg::secret::Id]) -> tg::Result<()> {
		self.delete_secrets(ids).await
	}
}
