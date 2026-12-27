use {
	crate::{Cache, Config},
	tangram_cache::permission::{Entry, Key, Write},
	tangram_client::{authorization::permission::object::Permission, prelude::*},
};

#[tokio::test]
async fn expires_permissions_on_unrelated_writes() {
	let (_temp, cache) = cache();
	let key = key(0);
	let other = Write::DeletePrincipal(tg::Principal::Process(tg::process::Id::new()));
	let later = entry(Permission::Subtree, 30);

	// Extend the first permission and add one with a later expiration.
	let writes = vec![
		Write::Put(key.clone(), entry(Permission::Node, 10)),
		Write::Put(key.clone(), entry(Permission::Node, 20)),
		Write::Put(key.clone(), later.clone()),
	];
	cache.write_permissions_batch(writes, 0).await.unwrap();
	assert_eq!(rows(&cache), 2);

	// Read at time zero to verify that the write removed the expired permission.
	cache
		.write_permissions_batch(vec![other.clone()], 20)
		.await
		.unwrap();
	let entries = cache.get_permissions_batch(vec![key], 0).await.unwrap();
	assert_eq!(entries, vec![vec![later]]);
	assert_eq!(rows(&cache), 2);

	// Reclaim the last permission and its expiration.
	cache
		.write_permissions_batch(vec![other], 30)
		.await
		.unwrap();
	assert_eq!(rows(&cache), 0);
}

#[tokio::test]
async fn bounds_cleanup_and_removes_principal_expirations() {
	let (_temp, cache) = cache();
	let writes = (0..65)
		.map(|i| Write::Put(key(i), entry(Permission::Node, 10)))
		.collect();
	cache.write_permissions_batch(writes, 0).await.unwrap();
	let live = key(65);
	let write = Write::Put(live.clone(), entry(Permission::Node, 20));
	cache
		.write_permissions_batch(vec![write], 10)
		.await
		.unwrap();
	assert_eq!(rows(&cache), 4);
	cache
		.write_permissions_batch(vec![Write::DeletePrincipal(live.principal)], 11)
		.await
		.unwrap();
	assert_eq!(rows(&cache), 0);
}

fn cache() -> (tangram_util::fs::Temp, Cache) {
	let temp = tangram_util::fs::Temp::new().unwrap();
	std::fs::create_dir(temp.path()).unwrap();
	let config = Config {
		map_size: 1024 * 1024 * 10,
		max_readers: 1_000,
		path: temp.path().join("test.lmdb"),
		posix_sem_prefix: None,
		read_batch_size: 64,
		read_channel_capacity: 256,
		read_concurrency: 4,
		write_batch_size: 8_000,
		write_channel_capacity: 256,
	};
	let cache = Cache::new(&config).unwrap();
	(temp, cache)
}

fn key(i: u8) -> Key {
	Key {
		principal: tg::Principal::Process(tg::process::Id::new()),
		resource: tg::blob::Id::new(&[i]).into(),
	}
}

fn entry(permission: Permission, expires_at: i64) -> Entry {
	Entry {
		condition: None,
		expires_at,
		permissions: vec![tg::authorization::Permission::Object(permission)],
	}
}

fn rows(cache: &Cache) -> u64 {
	let transaction = cache.env.read_txn().unwrap();
	cache.db.len(&transaction).unwrap()
}
