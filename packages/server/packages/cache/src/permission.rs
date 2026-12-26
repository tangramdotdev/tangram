use tangram_client::prelude::*;

pub use tangram_cache::permission::{Entry, Key, Sync, Write};

impl super::Cache {
	pub async fn get_permissions_batch(
		&self,
		keys: Vec<Key>,
		now: i64,
	) -> tg::Result<Vec<Vec<Entry>>> {
		match self {
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.get_permissions_batch(keys, now).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.get_permissions_batch(keys, now).await,
			_ => Err(tg::error!("the cache does not support permissions")),
		}
	}

	/// Get the expiration of the record that each sync failed, or `None` if it has no record.
	pub async fn get_failed_syncs_batch(
		&self,
		syncs: Vec<tg::sync::Key>,
		now: i64,
	) -> tg::Result<Vec<Option<i64>>> {
		match self {
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.get_failed_syncs_batch(syncs, now).await,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.get_failed_syncs_batch(syncs, now).await,
			_ => Err(tg::error!("the cache does not support permissions")),
		}
	}

	pub async fn write_permissions_batch(&self, entries: Vec<Write>, now: i64) -> tg::Result<()> {
		match self {
			#[cfg(feature = "lmdb")]
			Self::Lmdb(cache) => cache.write_permissions_batch(entries, now).await?,
			#[cfg(feature = "scylla")]
			Self::Scylla(cache) => cache.write_permissions_batch(entries, now).await?,
			_ => return Err(tg::error!("the cache does not support permissions")),
		}
		Ok(())
	}
}

#[cfg(all(test, any(feature = "lmdb", feature = "scylla")))]
mod tests {
	use {
		super::{Entry, Key, Sync, Write},
		crate::Cache,
		tangram_client::prelude::*,
	};

	#[cfg(feature = "lmdb")]
	#[tokio::test]
	async fn lmdb_permissions() -> tg::Result<()> {
		let temp = tangram_tests_util::Temp::new().unwrap();
		let config = tangram_server_config::LmdbCache {
			map_size: 10_485_760,
			..Default::default()
		};
		let cache = Cache::new_lmdb(temp.path(), &config)?;
		check_permissions(&cache).await?;
		check_failed_syncs(&cache).await?;
		Ok(())
	}

	#[cfg(feature = "scylla")]
	#[tokio::test]
	async fn scylla_permissions() -> tg::Result<()> {
		let Some(instance) =
			tangram_tests_util::Instance::cloud(tangram_tests_util::instance::Arg::default())
				.await?
		else {
			return Ok(());
		};
		let config = instance.config(None)?;
		let cache = &config.value()["cache"];
		let config = tangram_server_config::ScyllaCache {
			addr: cache["addr"].as_str().unwrap().to_owned(),
			keyspace: cache["keyspace"].as_str().unwrap().to_owned(),
			..Default::default()
		};
		let cache = Cache::new_scylla(&config).await?;
		check_permissions(&cache).await?;
		check_failed_syncs(&cache).await?;
		Ok(())
	}

	async fn check_failed_syncs(cache: &Cache) -> tg::Result<()> {
		// Record that a sync failed, and keep a sync with the same nonce and another principal apart.
		let failed = tg::sync::Key {
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
		};
		let other = tg::sync::Key {
			nonce: failed.nonce,
			principal: tg::Principal::Process(tg::process::Id::new()),
		};
		let write = Write::PutFailedSync(failed.clone(), 1000);
		cache.write_permissions_batch(vec![write], 0).await?;
		let syncs = vec![other, failed];
		let output = cache.get_failed_syncs_batch(syncs.clone(), 999).await?;
		assert_eq!(output, vec![None, Some(1000)]);

		// The record expires.
		let output = cache.get_failed_syncs_batch(syncs, 1000).await?;
		assert_eq!(output, vec![None, None]);

		Ok(())
	}

	async fn check_permissions(cache: &Cache) -> tg::Result<()> {
		// Cache direct and sync permissions for the same object.
		let key = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::blob::Id::new(b"result").into(),
		};
		let other = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			..key.clone()
		};
		let direct = Entry {
			expires_at: 1000,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			sync: None,
		};
		let sync = Sync {
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
			root: Some(tg::blob::Id::new(b"root").into()),
			subject: other.principal.to_subject(),
		};
		let delegated = Entry {
			expires_at: 2000,
			sync: Some(sync),
			..direct.clone()
		};
		tokio::try_join!(
			cache.write_permissions_batch(vec![Write::Put(key.clone(), direct.clone())], 0),
			cache.write_permissions_batch(vec![Write::Put(key.clone(), delegated.clone())], 0)
		)?;

		// Refresh the direct permission and add a second sync.
		let direct = Entry {
			expires_at: 1500,
			..direct
		};
		let mut second = delegated.clone();
		second.sync.as_mut().unwrap().nonce = tg::Nonce::new();
		cache
			.write_permissions_batch(
				vec![
					Write::Put(key.clone(), direct.clone()),
					Write::Put(key.clone(), second.clone()),
				],
				1,
			)
			.await?;

		// Check the order, isolation and expiration of the results.
		let mut entries = cache
			.get_permissions_batch(vec![other.clone(), key.clone()], 1)
			.await?;
		entries[1].sort();
		let mut syncs = vec![delegated, second];
		syncs.sort();
		assert_eq!(
			entries,
			vec![
				vec![],
				vec![direct.clone(), syncs[0].clone(), syncs[1].clone()]
			]
		);
		let mut entries = cache.get_permissions_batch(vec![key.clone()], 1500).await?;
		entries[0].sort();
		assert_eq!(entries, vec![syncs]);
		let entries = cache.get_permissions_batch(vec![key.clone()], 2000).await?;
		assert_eq!(entries, vec![Vec::<Entry>::new()]);

		// Delete every resource belonging to the principal and leave the other principal alone.
		let second = Key {
			resource: tg::blob::Id::new(b"second").into(),
			..key.clone()
		};
		cache
			.write_permissions_batch(
				vec![
					Write::Put(second.clone(), direct.clone()),
					Write::Put(other.clone(), direct.clone()),
				],
				2,
			)
			.await?;
		cache
			.write_permissions_batch(vec![Write::DeletePrincipal(key.principal.clone())], 3)
			.await?;
		let entries = cache
			.get_permissions_batch(vec![key, second, other], 3)
			.await?;
		assert_eq!(entries, vec![vec![], vec![], vec![direct]]);

		Ok(())
	}
}
