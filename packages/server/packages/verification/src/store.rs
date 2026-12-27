use {
	futures::StreamExt as _,
	std::{
		collections::{BTreeMap, BTreeSet, HashMap},
		ops::ControlFlow,
		sync::{Mutex, OnceLock},
	},
	tangram_cache::permission::{Entry, Key, Write},
	tangram_client::prelude::*,
	tangram_futures::{retry, task::Task},
	tangram_server_core::Server,
	tokio::sync::oneshot,
};

pub struct Cache {
	entries: Mutex<Entries>,
	failed_syncs: Mutex<FailedSyncs>,
	reader: OnceLock<async_channel::Sender<Read>>,
	sender: OnceLock<async_channel::Sender<Write>>,
}

struct Read {
	key: Key,
	sender: oneshot::Sender<tg::Result<Vec<Entry>>>,
}

struct Entries {
	by_principal: HashMap<tg::Principal, HashMap<tg::Id, Resource>>,
	capacity: u64,
	expirations: BTreeSet<(i64, Key)>,
}

/// The syncs that are known to have failed, with the expirations of their records.
struct FailedSyncs {
	by_sync: BTreeMap<tg::sync::Key, i64>,
	capacity: u64,
	expirations: BTreeSet<(i64, tg::sync::Key)>,
}

#[derive(Default)]
struct Resource {
	entries: Vec<Entry>,
	parent: Option<tg::object::Id>,
}

impl Cache {
	#[must_use]
	pub fn new(capacity: u64) -> Self {
		let entries = Mutex::new(Entries::new(capacity));
		let failed_syncs = Mutex::new(FailedSyncs::new(capacity));
		Self {
			entries,
			failed_syncs,
			reader: OnceLock::new(),
			sender: OnceLock::new(),
		}
	}

	pub(crate) fn start(&self, server: &Server) -> Option<Task<()>> {
		if !server.config.multi_server
			|| !matches!(
				server.config.cache,
				tangram_server_core::config::Cache::Scylla(_)
			) {
			return None;
		}
		let (sender, receiver) = async_channel::bounded(
			server
				.config
				.verification
				.permissions
				.cache
				.channel_capacity,
		);
		self.sender.set(sender).unwrap();
		let (reader, reads) = async_channel::bounded(
			server
				.config
				.verification
				.permissions
				.cache
				.channel_capacity,
		);
		self.reader.set(reader).unwrap();
		let server = server.clone();
		let task = Task::spawn(move |_| async move {
			tokio::join!(
				Self::read_task(
					reads,
					server.config.verification.permissions.cache.batch_size,
					|keys| server
						.cache
						.get_permissions_batch(keys, server.clock.unix_timestamp())
				),
				Self::write_task(&server, receiver)
			);
		});
		Some(task)
	}

	async fn read_task<F: Future<Output = tg::Result<Vec<Vec<Entry>>>>>(
		receiver: async_channel::Receiver<Read>,
		size: usize,
		read: impl Fn(Vec<Key>) -> F,
	) {
		let batches = receiver.ready_chunks(size);
		tokio::pin!(batches);
		while let Some(batch) = batches.next().await {
			let mut pending = BTreeMap::new();
			for Read { key, sender } in batch {
				if !sender.is_closed() {
					pending.entry(key).or_insert_with(Vec::new).push(sender);
				}
			}
			if pending.is_empty() {
				continue;
			}
			let (keys, groups): (Vec<_>, Vec<_>) = pending.into_iter().unzip();
			let result = read(keys).await;
			match result {
				Ok(entries) => {
					for (senders, entries) in groups.into_iter().zip(entries) {
						for sender in senders {
							sender.send(Ok(entries.clone())).ok();
						}
					}
				},
				Err(error) => {
					for sender in groups.into_iter().flatten() {
						sender.send(Err(error.clone())).ok();
					}
				},
			}
		}
	}

	async fn write_task(server: &Server, receiver: async_channel::Receiver<Write>) {
		let config = &server.config.verification.permissions.cache;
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
		while let Some(batch) = batches.next().await {
			// Keep puts and deletions in queue order while batching adjacent writes of the same kind.
			let result = retry::retry(&options, || async {
				let now = server.clock.unix_timestamp();
				for writes in batch.chunk_by(|left, right| {
					std::mem::discriminant(left) == std::mem::discriminant(right)
				}) {
					let mut writes = writes.to_vec();
					writes.sort_unstable();
					writes.dedup();
					if let Err(error) = server.cache.write_permissions_batch(writes, now).await {
						tracing::warn!(error = %error.trace(), "failed to write the permissions");
						return Ok(ControlFlow::Continue(error));
					}
				}
				Ok(ControlFlow::Break(()))
			})
			.await;
			if let Err(error) = result {
				tracing::error!(error = %error.trace(), "failed to drain the permission batch");
			}
		}
	}

	pub(crate) fn close(&self) {
		if let Some(reader) = self.reader.get() {
			reader.close();
		}
		if let Some(sender) = self.sender.get() {
			sender.close();
		}
	}

	#[must_use]
	pub fn shared(&self) -> bool {
		self.sender.get().is_some()
	}

	pub fn get(&self, key: &Key, now: i64) -> Vec<Entry> {
		let mut entries = self.entries.lock().unwrap();
		entries.expire(now);
		entries
			.by_principal
			.get(&key.principal)
			.and_then(|resources| resources.get(&key.resource))
			.map_or_else(Vec::new, |resource| resource.entries.clone())
	}

	pub fn object_ancestors(
		&self,
		principal: &tg::Principal,
		id: &tg::object::Id,
		limit: usize,
		now: i64,
	) -> Vec<tg::object::Id> {
		let mut entries = self.entries.lock().unwrap();
		entries.expire(now);
		let Some(resources) = entries.by_principal.get(principal) else {
			return Vec::new();
		};

		// Follow the first parent recorded for each object, starting at the missing object.
		let mut ancestors = Vec::new();
		let mut current = id;
		while ancestors.len() < limit {
			let Some(parent) = resources
				.get(&tg::Id::from(current.clone()))
				.and_then(|resource| resource.parent.as_ref())
			else {
				break;
			};
			ancestors.push(parent.clone());
			current = parent;
		}
		ancestors.reverse();

		ancestors
	}

	pub async fn evict_principal(&self, principal: tg::Principal) {
		self.entries.lock().unwrap().remove_principal(&principal);
		if let Some(sender) = self.sender.get() {
			sender.send(Write::DeletePrincipal(principal)).await.ok();
		}
	}

	pub async fn get_shared_batch(
		&self,
		server: &Server,
		keys: Vec<Key>,
	) -> tg::Result<Vec<Vec<Entry>>> {
		let reader = self
			.reader
			.get()
			.ok_or_else(|| tg::error!("the permission reader has not started"))?;
		let mut receivers = Vec::with_capacity(keys.len());
		for key in &keys {
			let (sender, receiver) = oneshot::channel();
			let read = Read {
				key: key.clone(),
				sender,
			};
			reader
				.send(read)
				.await
				.map_err(|_| tg::error!("the permission reader stopped"))?;
			receivers.push(receiver);
		}
		let mut entries = Vec::with_capacity(keys.len());
		for receiver in receivers {
			entries.push(
				receiver
					.await
					.map_err(|error| tg::error!(!error, "failed to receive the permissions"))??,
			);
		}
		let now = server.clock.unix_timestamp();
		for (key, values) in keys.into_iter().zip(&entries) {
			for entry in values {
				if entry.expires_at > now {
					self.entries
						.lock()
						.unwrap()
						.insert(&key, entry.clone(), None, now);
				}
			}
		}
		Ok(entries)
	}

	/// Record that a sync failed, and return once the other servers can read the record.
	pub async fn insert_failed_sync(&self, server: &Server, sync: tg::sync::Key) {
		// Keep the record for twice the ttl of an entry, because an entry that depends on the sync can be cached shortly after the sync failed.
		let config = &server.config.verification.permissions.cache;
		let time_to_live = config.named_time_to_live.max(config.time_to_live);
		let now = server.clock.unix_timestamp();
		let expires_at = now.saturating_add_unsigned(time_to_live.as_secs().saturating_mul(2));
		self.failed_syncs
			.lock()
			.unwrap()
			.insert(sync.clone(), expires_at, now);
		if !self.shared() {
			return;
		}
		let result = retry::retry(&retry::Options::default(), || async {
			let writes = vec![Write::PutFailedSync(sync.clone(), expires_at)];
			match server.cache.write_permissions_batch(writes, now).await {
				Ok(()) => Ok(ControlFlow::Break(())),
				Err(error) => Ok(ControlFlow::Continue(error)),
			}
		})
		.await;
		if let Err(error) = result {
			tracing::error!(error = %error.trace(), %sync, "failed to record the failed sync");
		}
	}

	/// Check whether this server knows that a sync failed.
	pub fn is_failed_sync(&self, sync: &tg::sync::Key, now: i64) -> bool {
		self.failed_syncs.lock().unwrap().contains(sync, now)
	}

	/// Get the syncs that failed, reading the shared cache for those that this server does not know.
	pub async fn get_failed_syncs(
		&self,
		server: &Server,
		syncs: BTreeSet<tg::sync::Key>,
	) -> BTreeSet<tg::sync::Key> {
		let now = server.clock.unix_timestamp();
		let (mut failed, unknown): (BTreeSet<_>, Vec<_>) = {
			let mut known = self.failed_syncs.lock().unwrap();
			let (failed, unknown): (Vec<_>, Vec<_>) = syncs
				.into_iter()
				.partition(|sync| known.contains(sync, now));
			(failed.into_iter().collect(), unknown)
		};
		if unknown.is_empty() || !self.shared() {
			return failed;
		}
		let result = server
			.cache
			.get_failed_syncs_batch(unknown.clone(), now)
			.await;
		let expirations = match result {
			Ok(expirations) => expirations,
			Err(error) => {
				tracing::warn!(error = %error.trace(), "failed to read the failed syncs");
				return failed;
			},
		};
		let mut known = self.failed_syncs.lock().unwrap();
		for (sync, expires_at) in unknown.into_iter().zip(expirations) {
			if let Some(expires_at) = expires_at {
				known.insert(sync.clone(), expires_at, now);
				failed.insert(sync);
			}
		}

		failed
	}

	pub fn insert_dependencies(
		&self,
		principal: &tg::Principal,
		dependencies: &[tg::artifact::Id],
		expires_at: i64,
		now: i64,
	) {
		debug_assert!(!self.shared());
		if expires_at <= now {
			return;
		}

		// Limit the time a large checkout holds the cache lock.
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		for batch in dependencies.chunks(64) {
			let mut entries = self.entries.lock().unwrap();
			let mut resources = entries.by_principal.get(principal);
			for dependency in batch {
				let resource: &tg::Id = dependency;
				let covered = resources
					.and_then(|resources| resources.get(resource))
					.is_some_and(|resource| {
						resource.entries.iter().any(|entry| {
							entry.sync.is_none()
								&& entry.expires_at >= expires_at
								&& entry.permissions == [subtree]
						})
					});
				if covered {
					continue;
				}
				let key = Key {
					principal: principal.clone(),
					resource: resource.clone(),
				};
				let entry = Entry {
					expires_at,
					permissions: vec![subtree],
					sync: None,
				};
				entries.insert(&key, entry, None, now);
				resources = entries.by_principal.get(principal);
			}
		}
	}

	pub async fn insert(&self, key: Key, entry: Entry, parent: Option<tg::object::Id>, now: i64) {
		if entry.expires_at <= now || entry.permissions.is_empty() {
			return;
		}
		if let Some(sender) = self.sender.get() {
			self.entries
				.lock()
				.unwrap()
				.insert(&key, entry.clone(), parent, now);
			sender.send(Write::Put(key, entry)).await.ok();
		} else {
			self.entries
				.lock()
				.unwrap()
				.insert(&key, entry, parent, now);
		}
	}
}

impl FailedSyncs {
	fn new(capacity: u64) -> Self {
		Self {
			by_sync: BTreeMap::new(),
			capacity,
			expirations: BTreeSet::new(),
		}
	}

	fn contains(&mut self, sync: &tg::sync::Key, now: i64) -> bool {
		self.expire(now);
		self.by_sync.contains_key(sync)
	}

	fn insert(&mut self, sync: tg::sync::Key, expires_at: i64, now: i64) {
		self.expire(now);
		if let Some(previous) = self.by_sync.insert(sync.clone(), expires_at) {
			self.expirations.remove(&(previous, sync.clone()));
		}
		self.expirations.insert((expires_at, sync));

		// Remove the records that expire first when there are too many.
		while self.by_sync.len() as u64 > self.capacity {
			let Some((_, sync)) = self.expirations.pop_first() else {
				break;
			};
			self.by_sync.remove(&sync);
		}
	}

	fn expire(&mut self, now: i64) {
		while let Some((expires_at, _)) = self.expirations.first()
			&& *expires_at <= now
		{
			let (_, sync) = self.expirations.pop_first().unwrap();
			self.by_sync.remove(&sync);
		}
	}
}

impl Entries {
	fn new(capacity: u64) -> Self {
		Self {
			by_principal: HashMap::new(),
			capacity,
			expirations: BTreeSet::new(),
		}
	}

	fn expire(&mut self, now: i64) {
		while let Some((expires_at, key)) = self.expirations.first() {
			if *expires_at > now {
				break;
			}
			self.update(&key.clone(), |resource| {
				resource.entries.retain(|entry| entry.expires_at > now);
			});
		}
	}

	fn insert(&mut self, key: &Key, entry: Entry, parent: Option<tg::object::Id>, now: i64) {
		self.expire(now);
		self.update(key, |resource| {
			entry.merge_into(&mut resource.entries);
			if resource.parent.is_none() {
				resource.parent = parent;
			}
		});
		if self.expirations.len() as u64 > self.capacity
			&& let Some((_, key)) = self.expirations.first()
		{
			self.update(&key.clone(), |resource| resource.entries.clear());
		}
	}

	fn remove_principal(&mut self, principal: &tg::Principal) {
		if let Some(resources) = self.by_principal.remove(principal) {
			for (resource, Resource { entries, .. }) in resources {
				let key = Key {
					principal: principal.clone(),
					resource,
				};
				let expires_at = entries.iter().map(|entry| entry.expires_at).min().unwrap();
				self.expirations.remove(&(expires_at, key));
			}
		}
	}

	// Track only the next expiration for each resource, even when several entries share it.
	fn update(&mut self, key: &Key, change: impl FnOnce(&mut Resource)) {
		let resources = self.by_principal.entry(key.principal.clone()).or_default();
		let resource = resources.entry(key.resource.clone()).or_default();
		let before = resource.entries.iter().map(|entry| entry.expires_at).min();
		change(resource);
		let after = resource.entries.iter().map(|entry| entry.expires_at).min();
		if before != after {
			if let Some(time) = before {
				self.expirations.remove(&(time, key.clone()));
			}
			if let Some(time) = after {
				self.expirations.insert((time, key.clone()));
			}
		}
		if resource.entries.is_empty() {
			resources.remove(&key.resource);
			if resources.is_empty() {
				self.by_principal.remove(&key.principal);
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{Cache, Entry, Key, Read, Write},
		tangram_cache::permission::Sync,
		tangram_client::prelude::*,
	};

	#[test]
	fn repeated_dependency_batches_preserve_the_longest_expiration() {
		let cache = Cache::new(100);
		let principal = tg::Principal::Sandbox(tg::sandbox::Id::new());
		let dependencies = (0u8..100)
			.map(|index| tg::artifact::Id::from(tg::file::Id::new(&[index])))
			.collect::<Vec<_>>();
		let key = Key {
			principal: principal.clone(),
			resource: dependencies.last().unwrap().clone().into(),
		};
		cache.insert_dependencies(&principal, &dependencies, 10, 0);
		cache.insert_dependencies(&principal, &dependencies, 5, 1);
		cache.insert_dependencies(&principal, &dependencies, 10, 2);
		assert_eq!(cache.get(&key, 6).len(), 1);
		cache.insert_dependencies(&principal, &dependencies, 20, 7);
		assert_eq!(cache.get(&key, 10)[0].expires_at, 20);
		assert_eq!(cache.get(&key, 20), Vec::<Entry>::new());
		cache.insert_dependencies(&principal, &dependencies, 20, 20);
		assert_eq!(cache.get(&key, 20), Vec::<Entry>::new());
	}

	#[test]
	fn dependency_permissions_are_restored_after_eviction() {
		let cache = Cache::new(1);
		let principal = tg::Principal::Sandbox(tg::sandbox::Id::new());
		let first = tg::artifact::Id::from(tg::file::Id::new(b"first"));
		let second = tg::artifact::Id::from(tg::file::Id::new(b"second"));
		let key = Key {
			principal: principal.clone(),
			resource: first.clone().into(),
		};
		cache.insert_dependencies(&principal, std::slice::from_ref(&first), 10, 0);
		cache.insert_dependencies(&principal, &[second], 20, 0);
		assert_eq!(cache.get(&key, 1), Vec::<Entry>::new());
		cache.insert_dependencies(&principal, &[first], 30, 1);
		assert_eq!(cache.get(&key, 1)[0].expires_at, 30);
	}

	#[tokio::test]
	async fn ancestors_follow_the_first_parent_for_each_principal() {
		let cache = Cache::new(10);
		let principal = tg::Principal::Process(tg::process::Id::new());
		let root = tg::object::Id::from(tg::blob::Id::new(b"root"));
		let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
		let child = tg::object::Id::from(tg::blob::Id::new(b"child"));
		let entry = Entry {
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			sync: None,
		};
		for (resource, ancestor) in [(&parent, &root), (&child, &parent), (&child, &root)] {
			let key = Key {
				principal: principal.clone(),
				resource: resource.clone().into(),
			};
			cache
				.insert(key, entry.clone(), Some(ancestor.clone()), 0)
				.await;
		}
		assert_eq!(
			cache.object_ancestors(&principal, &child, 2, 0),
			[root, parent.clone()]
		);
		assert_eq!(cache.object_ancestors(&principal, &child, 1, 0), [parent]);
		assert_eq!(
			cache.object_ancestors(&tg::Principal::Anonymous, &child, 2, 0),
			Vec::<tg::object::Id>::new()
		);
		assert_eq!(
			cache.object_ancestors(&principal, &child, 2, 10),
			Vec::<tg::object::Id>::new()
		);
	}

	#[tokio::test]
	async fn shared_reads_coalesce_keys_and_ignore_canceled_requests() {
		let (sender, receiver) = async_channel::bounded(4);
		let key = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::blob::Id::new(b"blob").into(),
		};
		let other = Key {
			principal: tg::Principal::User(tg::user::Id::new()),
			..key.clone()
		};
		let canceled = Key {
			principal: tg::Principal::Anonymous,
			..key.clone()
		};
		let mut replies = Vec::new();
		for key in [key.clone(), other.clone(), key.clone(), canceled] {
			let (reply, response) = tokio::sync::oneshot::channel();
			let request = Read { key, sender: reply };
			sender.send(request).await.unwrap();
			replies.push(response);
		}
		replies.pop();
		sender.close();

		Cache::read_task(receiver, 4, |keys| async {
			assert_eq!(keys.len(), 2);
			assert!(keys.contains(&key) && keys.contains(&other));
			let entries = keys
				.into_iter()
				.map(|k| {
					vec![Entry {
						expires_at: if k == key { 10 } else { 20 },
						permissions: vec![tg::authorization::Permission::Object(
							tg::authorization::permission::object::Permission::Node,
						)],
						sync: None,
					}]
				})
				.collect();
			Ok(entries)
		})
		.await;

		for (reply, expires_at) in replies.into_iter().zip([10, 20, 10]) {
			assert_eq!(reply.await.unwrap().unwrap()[0].expires_at, expires_at);
		}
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
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
			root: None,
			subject: other.principal.to_subject(),
		};
		let delegated = Entry {
			expires_at: 20,
			sync: Some(sync),
			..direct.clone()
		};
		tokio::join!(
			cache.insert(key.clone(), direct.clone(), None, 0),
			cache.insert(key.clone(), delegated.clone(), None, 0),
		);
		let older = Entry {
			expires_at: 5,
			..direct
		};
		cache.insert(key.clone(), older, None, 0).await;
		assert_eq!(cache.get(&other, 1), Vec::<Entry>::new());
		assert_eq!(cache.get(&key, 9).len(), 2);
		assert_eq!(cache.get(&key, 10), vec![delegated]);
		assert_eq!(cache.get(&key, 20), Vec::<Entry>::new());
	}

	#[tokio::test]
	async fn eviction_is_local_before_the_writer_runs() {
		let cache = Cache::new(10);
		let (sender, receiver) = async_channel::bounded(8);
		cache.sender.set(sender).unwrap();
		let key = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::blob::Id::new(b"first").into(),
		};
		let second = Key {
			resource: tg::blob::Id::new(b"second").into(),
			..key.clone()
		};
		let other = Key {
			principal: tg::Principal::Sandbox(tg::sandbox::Id::new()),
			..key.clone()
		};
		let entry = Entry {
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)],
			sync: None,
		};
		let mut delegated = entry.clone();
		delegated.sync = Some(Sync {
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
			root: None,
			subject: other.principal.to_subject(),
		});
		for (key, entry) in [
			(&key, &entry),
			(&second, &entry),
			(&other, &entry),
			(&key, &delegated),
		] {
			cache.insert(key.clone(), entry.clone(), None, 0).await;
			assert_eq!(
				receiver.try_recv().unwrap(),
				Write::Put(key.clone(), entry.clone())
			);
		}
		cache.evict_principal(key.principal.clone()).await;
		assert_eq!(cache.get(&key, 1), Vec::<Entry>::new());
		assert_eq!(cache.get(&second, 1), Vec::<Entry>::new());
		assert_eq!(cache.get(&other, 1), vec![entry]);
		assert_eq!(cache.entries.lock().unwrap().expirations.len(), 1);
		assert_eq!(
			receiver.try_recv().unwrap(),
			Write::DeletePrincipal(key.principal)
		);
	}

	#[tokio::test]
	async fn capacity_is_shared_across_principals() {
		let cache = Cache::new(2);
		let mut keys = Vec::new();
		for index in 0..3 {
			let key = Key {
				principal: tg::Principal::Process(tg::process::Id::new()),
				resource: tg::blob::Id::new(b"shared").into(),
			};
			let entry = Entry {
				expires_at: 10 + index,
				permissions: vec![tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Node,
				)],
				sync: None,
			};
			cache.insert(key.clone(), entry, None, 0).await;
			keys.push(key);
		}
		assert_eq!(
			keys.iter()
				.filter(|key| !cache.get(key, 0).is_empty())
				.count(),
			2
		);
		for key in &keys {
			assert_eq!(cache.get(key, 12), Vec::<Entry>::new());
		}
		let entries = cache.entries.lock().unwrap();
		assert!(entries.by_principal.is_empty());
		assert!(entries.expirations.is_empty());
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
		cache.insert(key.clone(), entry.clone(), None, 0).await;
		let write = cache.insert(second.clone(), entry.clone(), None, 0);
		tokio::pin!(write);
		assert!(futures::poll!(&mut write).is_pending());
		assert_eq!(cache.get(&second, 1), vec![entry.clone()]);

		// Free one slot and drain the remaining write after closing the queue.
		assert_eq!(
			receiver.recv().await.unwrap(),
			Write::Put(key, entry.clone())
		);
		write.await;
		cache.close();
		assert_eq!(receiver.recv().await.unwrap(), Write::Put(second, entry));
		assert!(receiver.recv().await.is_err());
	}
}
