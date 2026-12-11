use tangram_client::prelude::*;

pub use tangram_cache::index::*;

impl super::Cache {
	pub async fn delete_index_queue_item_batch(
		&self,
		arg: tangram_cache::index::queue::delete::batch::Arg,
	) -> tg::Result<()> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.delete_index_queue_item_batch(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.delete_index_queue_item_batch(arg).await,
			Self::Memory(cache) => {
				tangram_cache::index::Cache::delete_index_queue_item_batch(cache, arg).await
			},
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.delete_index_queue_item_batch(arg).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.delete_index_queue_item_batch(arg).await,
		}
	}

	pub async fn delete_index_queue_item_range(
		&self,
		arg: tangram_cache::index::queue::delete::range::Arg,
	) -> tg::Result<()> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.delete_index_queue_item_range(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.delete_index_queue_item_range(arg).await,
			Self::Memory(cache) => {
				tangram_cache::index::Cache::delete_index_queue_item_range(cache, arg).await
			},
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.delete_index_queue_item_range(arg).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.delete_index_queue_item_range(arg).await,
		}
	}

	pub async fn get_index_queue_items(
		&self,
		arg: tangram_cache::index::queue::get::batch::Arg,
	) -> tg::Result<Vec<tangram_cache::index::queue::Item>> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.get_index_queue_items(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.get_index_queue_items(arg).await,
			Self::Memory(cache) => {
				tangram_cache::index::Cache::get_index_queue_items(cache, arg).await
			},
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.get_index_queue_items(arg).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.get_index_queue_items(arg).await,
		}
	}

	pub async fn put_index_queue_item(
		&self,
		arg: tangram_cache::index::queue::put::Arg,
	) -> tg::Result<()> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.put_index_queue_item(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.put_index_queue_item(arg).await,
			Self::Memory(cache) => {
				tangram_cache::index::Cache::put_index_queue_item(cache, arg).await
			},
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.put_index_queue_item(arg).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.put_index_queue_item(arg).await,
		}
	}

	pub async fn try_get_index_queue_item(
		&self,
		arg: tangram_cache::index::queue::get::Arg,
	) -> tg::Result<Option<tangram_cache::index::queue::Item>> {
		match self {
			#[cfg(feature = "fjall")]
			Self::Fjall(cache) => cache.try_get_index_queue_item(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.try_get_index_queue_item(arg).await,
			Self::Memory(cache) => {
				tangram_cache::index::Cache::try_get_index_queue_item(cache, arg).await
			},
			#[cfg(feature = "rocksdb")]
			Self::Rocksdb(cache) => cache.try_get_index_queue_item(arg).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.try_get_index_queue_item(arg).await,
		}
	}
}

impl tangram_cache::index::Cache for super::Cache {
	async fn delete_index_queue_item_batch(
		&self,
		arg: tangram_cache::index::queue::delete::batch::Arg,
	) -> tg::Result<()> {
		self.delete_index_queue_item_batch(arg).await
	}

	async fn delete_index_queue_item_range(
		&self,
		arg: tangram_cache::index::queue::delete::range::Arg,
	) -> tg::Result<()> {
		self.delete_index_queue_item_range(arg).await
	}

	async fn get_index_queue_items(
		&self,
		arg: tangram_cache::index::queue::get::batch::Arg,
	) -> tg::Result<Vec<tangram_cache::index::queue::Item>> {
		self.get_index_queue_items(arg).await
	}

	async fn put_index_queue_item(
		&self,
		arg: tangram_cache::index::queue::put::Arg,
	) -> tg::Result<()> {
		self.put_index_queue_item(arg).await
	}

	async fn try_get_index_queue_item(
		&self,
		arg: tangram_cache::index::queue::get::Arg,
	) -> tg::Result<Option<tangram_cache::index::queue::Item>> {
		self.try_get_index_queue_item(arg).await
	}
}
