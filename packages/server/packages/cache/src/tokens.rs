use {crate::Cache, tangram_cache::object::tokens::Key, tangram_client::prelude::*};

impl Cache {
	pub async fn clean_object_tokens(&self, now: i64, limit: usize) -> tg::Result<()> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.clean_object_tokens(now, limit).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.clean_object_tokens(now, limit).await,
			Self::Memory(cache) => cache.clean_object_tokens(now, limit).await,
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.clean_object_tokens(now, limit).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.clean_object_tokens(now, limit).await,
		}
	}

	pub async fn put_object_tokens(&self, key: Key, value: Vec<u8>) -> tg::Result<()> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.put_object_tokens(key, value).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.put_object_tokens(key, value).await,
			Self::Memory(cache) => cache.put_object_tokens(key, value).await,
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.put_object_tokens(key, value).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.put_object_tokens(key, value).await,
		}
	}

	pub async fn try_get_object_tokens(&self, key: Key) -> tg::Result<Option<Vec<u8>>> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.try_get_object_tokens(key).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.try_get_object_tokens(key).await,
			Self::Memory(cache) => cache.try_get_object_tokens(key).await,
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.try_get_object_tokens(key).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.try_get_object_tokens(key).await,
		}
	}
}
