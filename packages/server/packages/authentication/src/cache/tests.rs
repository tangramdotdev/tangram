use {
	super::Cache,
	std::time::Duration,
	tangram_client as tg,
	tangram_server_core::{
		authentication::{
			Entry,
			cache::{Hash, Invalidation},
		},
		config::AuthenticationCache,
	},
};

fn hash(value: u8) -> Hash {
	format!("blake3:{value:064x}")
}

#[tokio::test]
async fn user_billing_and_runner_entries() {
	let cache = Cache::new(&AuthenticationCache::default());
	cache.set_ready(true);
	let user = tg::Principal::User(tg::user::Id::new());
	let entry = Entry {
		billing_ready: None,
		principal: user.clone(),
	};
	cache.insert(hash(1), entry).await;
	assert!(cache.get(&hash(1)).await.is_none());
	let entry = Entry {
		billing_ready: Some(true),
		principal: user.clone(),
	};
	cache.insert(hash(1), entry).await;
	assert_eq!(cache.get(&hash(1)).await.unwrap().principal, user);
	let runner = tg::Principal::Runner(tg::runner::Id::new());
	let entry = Entry {
		billing_ready: None,
		principal: runner.clone(),
	};
	cache.insert(hash(2), entry).await;
	assert_eq!(cache.get(&hash(2)).await.unwrap().principal, runner);
}

#[tokio::test]
async fn token_and_principal_invalidation() {
	let cache = Cache::new(&AuthenticationCache::default());
	cache.set_ready(true);
	let principal = tg::Principal::Runner(tg::runner::Id::new());
	for value in [1, 2] {
		let entry = Entry {
			billing_ready: None,
			principal: principal.clone(),
		};
		cache.insert(hash(value), entry).await;
	}
	let entry = Entry {
		billing_ready: None,
		principal: tg::Principal::Runner(tg::runner::Id::new()),
	};
	cache.insert(hash(3), entry).await;
	cache
		.invalidate(Invalidation::Token(hash(1)))
		.await
		.unwrap();
	assert!(cache.get(&hash(1)).await.is_none());
	assert!(cache.get(&hash(2)).await.is_some());
	cache
		.invalidate(Invalidation::Principal(principal))
		.await
		.unwrap();
	assert!(cache.get(&hash(2)).await.is_none());
	assert!(cache.get(&hash(3)).await.is_some());
}

#[tokio::test]
async fn fixed_expiry() {
	let config = AuthenticationCache {
		capacity: 10,
		time_to_live: Duration::from_secs(1),
	};
	let cache = Cache::new(&config);
	cache.set_ready(true);
	let entry = Entry {
		billing_ready: None,
		principal: tg::Principal::Runner(tg::runner::Id::new()),
	};
	cache.insert(hash(1), entry).await;
	tokio::time::sleep(Duration::from_millis(600)).await;
	assert!(cache.get(&hash(1)).await.is_some());
	tokio::time::sleep(Duration::from_millis(600)).await;
	assert!(cache.get(&hash(1)).await.is_none());
}

#[tokio::test]
async fn interruption_and_disabled_cache() {
	let cache = Cache::new(&AuthenticationCache::default());
	cache.set_ready(true);
	let entry = Entry {
		billing_ready: None,
		principal: tg::Principal::Runner(tg::runner::Id::new()),
	};
	cache.insert(hash(1), entry.clone()).await;
	cache.set_ready(false);
	assert!(cache.get(&hash(1)).await.is_none());
	cache.insert(hash(2), entry.clone()).await;
	cache.set_ready(true);
	assert!(cache.get(&hash(1)).await.is_none());
	assert!(cache.get(&hash(2)).await.is_none());
	let config = AuthenticationCache {
		capacity: 0,
		..AuthenticationCache::default()
	};
	let cache = Cache::new(&config);
	cache.set_ready(true);
	cache.insert(hash(1), entry).await;
	assert!(cache.get(&hash(1)).await.is_none());
}

#[tokio::test]
async fn capacity() {
	let config = AuthenticationCache {
		capacity: 2,
		..AuthenticationCache::default()
	};
	let cache = Cache::new(&config);
	cache.set_ready(true);
	for index in 0..10 {
		let entry = Entry {
			billing_ready: None,
			principal: tg::Principal::Runner(tg::runner::Id::new()),
		};
		cache.insert(hash(index), entry).await;
	}
	let entries = cache.entries.as_ref().unwrap();
	entries.run_pending_tasks().await;
	assert!(entries.entry_count() <= 2);
}
