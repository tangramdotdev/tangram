pub use tangram_cache::permission::{Entry, Key, Sync};

pub struct Cache {
	entries: moka::future::Cache<Key, Vec<Entry>>,
}

impl Cache {
	#[must_use]
	pub fn new(capacity: u64) -> Self {
		let entries = moka::future::Cache::new(capacity);
		Self { entries }
	}

	pub async fn get(&self, key: &Key, now: i64) -> Vec<Entry> {
		let mut entries = self.entries.get(key).await.unwrap_or_default();
		entries.retain(|entry| entry.expires_at > now);
		entries
	}

	pub async fn insert(&self, key: Key, entry: Entry, now: i64) {
		if entry.expires_at <= now || entry.permissions.is_empty() {
			return;
		}
		self.entries
			.entry(key)
			.and_upsert_with(move |current| async move {
				let mut entries = current.map_or_default(moka::Entry::into_value);
				entries.retain(|entry| entry.expires_at > now);
				entry.merge_into(&mut entries);
				entries
			})
			.await;
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{Cache, Entry, Key, Sync},
		tangram_client::prelude::*,
	};

	#[tokio::test]
	async fn permissions_are_scoped_to_the_reader_and_expire_independently() {
		let cache = Cache::new(10);
		let key = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::blob::Id::new(b"blob").into(),
		};
		let other = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			..key.clone()
		};
		let direct = Entry {
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			sync: None,
		};
		let sync = Sync {
			id: tg::sync::Id::new(),
			root: None,
			subject: other.principal.to_subject(),
		};
		let delegated = Entry {
			expires_at: 20,
			sync: Some(sync),
			..direct.clone()
		};
		tokio::join!(
			cache.insert(key.clone(), direct.clone(), 0),
			cache.insert(key.clone(), delegated.clone(), 0),
		);
		let older = Entry {
			expires_at: 5,
			..direct
		};
		cache.insert(key.clone(), older, 0).await;
		assert_eq!(cache.get(&other, 1).await, Vec::<Entry>::new());
		assert_eq!(cache.get(&key, 9).await.len(), 2);
		assert_eq!(cache.get(&key, 10).await, vec![delegated]);
		assert_eq!(cache.get(&key, 20).await, Vec::<Entry>::new());
	}
}
