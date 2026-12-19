use {
	crate::{Server, Session},
	futures::StreamExt as _,
	std::{collections::BTreeSet, ops::ControlFlow, sync::OnceLock},
	tangram_client::prelude::*,
	tangram_futures::{retry, task::Task},
};

pub use tangram_cache::permission::{Entry, Key, Sync};

pub struct Cache {
	entries: moka::future::Cache<Key, Vec<Entry>>,
	sender: OnceLock<async_channel::Sender<(Key, Entry)>>,
}

impl Cache {
	#[must_use]
	pub fn new(capacity: u64) -> Self {
		let entries = moka::future::Cache::new(capacity);
		Self {
			entries,
			sender: OnceLock::new(),
		}
	}

	pub(crate) fn start(&self, server: &Server) -> Option<Task<()>> {
		if !server.config.advanced.multi_server
			|| !matches!(server.config.cache, crate::config::Cache::Scylla(_))
		{
			return None;
		}
		let (sender, receiver) =
			async_channel::bounded(server.config.authorization.cache.channel_capacity);
		self.sender.set(sender).unwrap();
		let server = server.clone();
		let task = Task::spawn(move |_| async move { Self::write_task(&server, receiver).await });
		Some(task)
	}

	async fn write_task(server: &Server, receiver: async_channel::Receiver<(Key, Entry)>) {
		let config = &server.config.authorization.cache;
		let batches = tokio_stream::StreamExt::chunks_timeout(
			receiver,
			config.batch_size,
			config.batch_timeout,
		);
		tokio::pin!(batches);
		let options = retry::Options {
			max_retries: u64::MAX,
			..Default::default()
		};
		while let Some(mut batch) = batches.next().await {
			batch.sort_unstable();
			batch.dedup();
			let result = retry::retry(&options, || async {
				let now = server.clock.unix_timestamp();
				match server.cache.put_permissions_batch(batch.clone(), now).await {
					Ok(()) => Ok(ControlFlow::Break(())),
					Err(error) => {
						tracing::warn!(error = %error.trace(), "failed to cache the permissions");
						Ok(ControlFlow::Continue(error))
					},
				}
			})
			.await;
			if let Err(error) = result {
				tracing::error!(error = %error.trace(), "failed to drain the permission batch");
			}
		}
	}

	pub(crate) fn close(&self) {
		if let Some(sender) = self.sender.get() {
			sender.close();
		}
	}

	#[must_use]
	pub fn shared(&self) -> bool {
		self.sender.get().is_some()
	}

	pub async fn get(&self, key: &Key, now: i64) -> Vec<Entry> {
		let mut entries = self.entries.get(key).await.unwrap_or_default();
		entries.retain(|entry| entry.expires_at > now);
		entries
	}

	pub async fn get_shared_batch(
		&self,
		server: &Server,
		keys: Vec<Key>,
	) -> tg::Result<Vec<Vec<Entry>>> {
		let entries = server
			.cache
			.get_permissions_batch(keys.clone(), server.clock.unix_timestamp())
			.await?;
		let now = server.clock.unix_timestamp();
		for (key, values) in keys.into_iter().zip(&entries) {
			for entry in values {
				if entry.expires_at > now {
					self.insert_local(key.clone(), entry.clone(), now).await;
				}
			}
		}
		Ok(entries)
	}

	pub async fn insert(&self, key: Key, entry: Entry, now: i64) {
		if entry.expires_at <= now || entry.permissions.is_empty() {
			return;
		}
		if let Some(sender) = self.sender.get() {
			self.insert_local(key.clone(), entry.clone(), now).await;
			sender.send((key, entry)).await.ok();
		} else {
			self.insert_local(key, entry, now).await;
		}
	}

	async fn insert_local(&self, key: Key, entry: Entry, now: i64) {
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

impl Server {
	#[must_use]
	pub fn permission_expiration(&self, resource: &tg::Id) -> i64 {
		let config = &self.config.authorization.cache;
		let time_to_live = match resource.kind() {
			tg::id::Kind::Group
			| tg::id::Kind::Organization
			| tg::id::Kind::Secret
			| tg::id::Kind::Tag
			| tg::id::Kind::User => config.named_time_to_live,
			_ => config.time_to_live,
		};
		self.clock
			.unix_timestamp()
			.saturating_add_unsigned(time_to_live.as_secs())
	}
}

impl Session {
	pub async fn cached_subtrees(&self, resources: BTreeSet<tg::Id>) -> BTreeSet<tg::Id> {
		let cache = &self.server.authorization_cache;
		let now = self.server.clock.unix_timestamp();
		let mut subtrees = BTreeSet::new();
		let mut missing = Vec::new();
		for resource in resources {
			let key = Key {
				principal: self.context.principal.clone(),
				resource,
			};
			let entries = cache.get(&key, now).await;
			if entries
				.iter()
				.any(|entry| grants_subtree(&key.resource, entry))
			{
				subtrees.insert(key.resource);
			} else if cache.shared() {
				missing.push(key);
			}
		}

		if !missing.is_empty() {
			match cache.get_shared_batch(&self.server, missing.clone()).await {
				Ok(values) => {
					let now = self.server.clock.unix_timestamp();
					for (key, entries) in missing.into_iter().zip(values) {
						if entries.iter().any(|entry| {
							entry.expires_at > now && grants_subtree(&key.resource, entry)
						}) {
							subtrees.insert(key.resource);
						}
					}
				},
				Err(error) => {
					tracing::warn!(error = %error.trace(), "failed to read the shared permissions");
				},
			}
		}

		subtrees
	}

	pub async fn cache_permissions(
		&self,
		resource: tg::Id,
		permissions: Vec<tg::authorization::Permission>,
		sync: Option<Sync>,
		expires_at: Option<i64>,
	) {
		self.cache_permissions_for(
			&self.context.principal,
			resource,
			permissions,
			sync,
			expires_at,
		)
		.await;
	}

	pub async fn cache_permissions_for(
		&self,
		principal: &tg::Principal,
		resource: tg::Id,
		permissions: Vec<tg::authorization::Permission>,
		sync: Option<Sync>,
		expires_at: Option<i64>,
	) {
		let key = Key {
			principal: principal.clone(),
			resource,
		};
		let end = self.server.permission_expiration(&key.resource);
		let entry = Entry {
			expires_at: expires_at.map_or(end, |expires_at| end.min(expires_at)),
			permissions,
			sync,
		};
		self.server
			.authorization_cache
			.insert(key, entry, self.server.clock.unix_timestamp())
			.await;
	}
}

#[must_use]
pub fn grants_subtree(resource: &tg::Id, entry: &Entry) -> bool {
	if entry.sync.is_some() {
		return false;
	}
	let permission = if resource.kind().is_object() {
		tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		)
	} else if resource.kind() == tg::id::Kind::Process {
		tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Subtree,
		)
	} else {
		return false;
	};
	entry.permissions.contains(&permission)
}

#[cfg(test)]
mod tests {
	use {
		super::{Cache, Entry, Key, Sync},
		tangram_client::prelude::*,
	};

	#[test]
	fn writes_require_direct_subtree_access_for_the_resource_kind() {
		let object = tg::Id::from(tg::blob::Id::new(b"child"));
		let process = tg::Id::from(tg::process::Id::new());
		let mut entry = Entry {
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			sync: None,
		};
		assert!(super::grants_subtree(&object, &entry));
		assert!(!super::grants_subtree(&process, &entry));
		entry.sync = Some(Sync {
			id: tg::sync::Id::new(),
			root: None,
			subject: tg::authorization::Subject::Process(tg::process::Id::new()),
		});
		assert!(!super::grants_subtree(&object, &entry));
	}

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

	#[tokio::test]
	async fn full_queue_applies_backpressure_after_updating_memory() {
		let cache = Cache::new(10);
		let (sender, receiver) = async_channel::bounded(1);
		cache.sender.set(sender).unwrap();
		let key = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::blob::Id::new(b"first").into(),
		};
		let second = Key {
			resource: tg::blob::Id::new(b"second").into(),
			..key.clone()
		};
		let entry = Entry {
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)],
			sync: None,
		};

		// Fill the queue and suspend the next write.
		cache.insert(key.clone(), entry.clone(), 0).await;
		let write = cache.insert(second.clone(), entry.clone(), 0);
		tokio::pin!(write);
		assert!(futures::poll!(&mut write).is_pending());
		assert_eq!(cache.get(&second, 1).await, vec![entry.clone()]);

		// Free one slot and drain the remaining write after closing the queue.
		assert_eq!(receiver.recv().await.unwrap(), (key, entry.clone()));
		write.await;
		cache.close();
		assert_eq!(receiver.recv().await.unwrap(), (second, entry));
		assert!(receiver.recv().await.is_err());
	}
}
