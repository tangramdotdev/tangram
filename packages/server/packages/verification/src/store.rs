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

pub struct PermissionCache {
	near_cache: Mutex<NearCache>,
	reader: OnceLock<async_channel::Sender<Read>>,
	sender: OnceLock<async_channel::Sender<Write>>,
}

struct Read {
	key: Key,
	sender: oneshot::Sender<tg::Result<Vec<Entry>>>,
}

struct NearCache {
	by_principal: HashMap<tg::Principal, HashMap<tg::Id, Resource>>,
	capacity: u64,
	count: usize,
	expirations: BTreeSet<(i64, Key)>,
}

#[derive(Default)]
struct Resource {
	entries: Vec<Entry>,
	parent: Option<tg::object::Id>,
}

impl PermissionCache {
	#[must_use]
	pub fn new(capacity: u64) -> Self {
		let near_cache = Mutex::new(NearCache::new(capacity));
		Self {
			near_cache,
			reader: OnceLock::new(),
			sender: OnceLock::new(),
		}
	}

	pub(crate) fn start(&self, server: &Server) -> Option<Task<()>> {
		if !server.config.permission_cache_enabled() {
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
	pub fn enabled(&self) -> bool {
		self.sender.get().is_some()
	}

	pub fn get(&self, key: &Key, now: i64) -> Vec<Entry> {
		let mut near_cache = self.near_cache.lock().unwrap();
		near_cache.expire(now);
		near_cache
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
		let mut near_cache = self.near_cache.lock().unwrap();
		near_cache.expire(now);
		let Some(resources) = near_cache.by_principal.get(principal) else {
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
		self.near_cache.lock().unwrap().remove_principal(&principal);
		if let Some(sender) = self.sender.get() {
			sender.send(Write::DeletePrincipal(principal)).await.ok();
		}
	}

	pub async fn get_backend_batch(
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
					self.near_cache
						.lock()
						.unwrap()
						.insert(&key, entry.clone(), None, now);
				}
			}
		}
		Ok(entries)
	}

	pub async fn cache_permissions(
		&self,
		key: Key,
		entry: Entry,
		parent: Option<tg::object::Id>,
		now: i64,
	) {
		if !entry.is_valid(now) {
			return;
		}
		let inserted = self
			.near_cache
			.lock()
			.unwrap()
			.insert(&key, entry.clone(), parent, now);
		if inserted && let Some(sender) = self.sender.get() {
			sender.send(Write::Put(key, entry)).await.ok();
		}
	}

	pub fn near_cache_permissions(
		&self,
		principal: &tg::Principal,
		resources: &[tg::Id],
		entry: &Entry,
		parent: Option<&tg::object::Id>,
		now: i64,
	) {
		if !entry.is_valid(now) {
			return;
		}

		// Limit the time a large batch holds the near cache lock.
		for batch in resources.chunks(64) {
			let mut near_cache = self.near_cache.lock().unwrap();
			let mut cached = near_cache.by_principal.get(principal);
			for resource in batch {
				let covered = cached
					.and_then(|resources| resources.get(resource))
					.is_some_and(|resource| {
						(parent.is_none() || resource.parent.is_some())
							&& resource.entries.iter().any(|existing| {
								existing.condition == entry.condition
									&& existing.expires_at >= entry.expires_at
									&& existing.permissions == entry.permissions
							})
					});
				if covered {
					continue;
				}
				let key = Key {
					principal: principal.clone(),
					resource: resource.clone(),
				};
				near_cache.insert(&key, entry.clone(), parent.cloned(), now);
				cached = near_cache.by_principal.get(principal);
			}
		}
	}
}

impl Resource {
	/// Insert an entry and return whether it was inserted. Keep one conditional entry, preferring broader permissions, and then a sync, which can also supply the bytes.
	fn insert(&mut self, entry: Entry) -> bool {
		let refresh = self.entries.iter().any(|existing| {
			existing.condition == entry.condition && existing.permissions == entry.permissions
		});
		if entry.condition.is_some() && !refresh {
			let covered = self.entries.iter().any(|existing| {
				let preferred = entry.covers(existing) && entry.has_sync() && !existing.has_sync();
				existing.condition.is_some() && existing.covers(&entry) && !preferred
			});
			if covered {
				return false;
			}
			self.entries
				.retain(|existing| existing.condition.is_none() || !entry.covers(existing));
		}
		entry.merge_into(&mut self.entries);

		true
	}
}

impl NearCache {
	fn new(capacity: u64) -> Self {
		Self {
			by_principal: HashMap::new(),
			capacity,
			count: 0,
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

	/// Insert an entry and return whether it was needed.
	fn insert(
		&mut self,
		key: &Key,
		entry: Entry,
		parent: Option<tg::object::Id>,
		now: i64,
	) -> bool {
		self.expire(now);
		let mut inserted = false;
		self.update(key, |resource| {
			inserted = resource.insert(entry);
			if resource.parent.is_none() {
				resource.parent = parent;
			}
		});
		if self.count as u64 > self.capacity {
			let (expires_at, key) = self.expirations.first().cloned().unwrap();
			self.update(&key, |resource| {
				let index = resource
					.entries
					.iter()
					.position(|entry| entry.expires_at == expires_at)
					.unwrap();
				resource.entries.remove(index);
			});
		}

		inserted
	}

	fn remove_principal(&mut self, principal: &tg::Principal) {
		if let Some(resources) = self.by_principal.remove(principal) {
			for (resource, Resource { entries, .. }) in resources {
				self.count -= entries.len();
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
		self.count -= resource.entries.len();
		change(resource);
		self.count += resource.entries.len();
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
		super::{Entry, Key, PermissionCache, Read, Write},
		tangram_cache::permission::Condition,
		tangram_client::prelude::*,
	};

	#[test]
	fn repeated_near_cache_batches_preserve_the_longest_expiration() {
		let cache = PermissionCache::new(100);
		let (sender, receiver) = async_channel::bounded(1);
		cache.sender.set(sender).unwrap();
		let principal = tg::Principal::Sandbox(tg::sandbox::Id::new());
		let resources = (0u8..100)
			.map(|index| tg::Id::from(tg::file::Id::new(&[index])))
			.collect::<Vec<_>>();
		let key = Key {
			principal: principal.clone(),
			resource: resources.last().unwrap().clone(),
		};
		cache.near_cache_permissions(&principal, &resources, &subtree_entry(10), None, 0);
		cache.near_cache_permissions(&principal, &resources, &subtree_entry(5), None, 1);
		cache.near_cache_permissions(&principal, &resources, &subtree_entry(10), None, 2);
		assert_eq!(cache.get(&key, 6).len(), 1);
		cache.near_cache_permissions(&principal, &resources, &subtree_entry(20), None, 7);
		assert_eq!(cache.get(&key, 10)[0].expires_at, 20);
		assert_eq!(cache.get(&key, 20), Vec::<Entry>::new());
		cache.near_cache_permissions(&principal, &resources, &subtree_entry(20), None, 20);
		assert!(receiver.is_empty());
		assert_eq!(cache.get(&key, 20), Vec::<Entry>::new());
	}

	#[test]
	fn near_cache_entries_are_restored_after_eviction() {
		let cache = PermissionCache::new(1);
		let principal = tg::Principal::Sandbox(tg::sandbox::Id::new());
		let first = tg::Id::from(tg::file::Id::new(b"first"));
		let second = tg::Id::from(tg::file::Id::new(b"second"));
		let key = Key {
			principal: principal.clone(),
			resource: first.clone(),
		};
		cache.near_cache_permissions(
			&principal,
			std::slice::from_ref(&first),
			&subtree_entry(10),
			None,
			0,
		);
		cache.near_cache_permissions(&principal, &[second], &subtree_entry(20), None, 0);
		assert_eq!(cache.get(&key, 1), Vec::<Entry>::new());
		cache.near_cache_permissions(&principal, &[first], &subtree_entry(30), None, 1);
		assert_eq!(cache.get(&key, 1)[0].expires_at, 30);
	}

	#[tokio::test]
	async fn a_resource_keeps_one_conditional_entry() {
		let cache = PermissionCache::new(100);
		let (sender, receiver) = async_channel::bounded(16);
		cache.sender.set(sender).unwrap();
		let key = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::file::Id::new(b"file").into(),
		};
		let conditional = |permission, expires_at| Entry {
			condition: Some(Condition {
				root: None,
				subject: tg::authorization::Subject::Process(tg::process::Id::new()),
				sync: None,
			}),
			expires_at,
			permissions: vec![tg::authorization::Permission::Object(permission)],
		};
		let node = tg::authorization::permission::object::Permission::Node;
		let subtree = tg::authorization::permission::object::Permission::Subtree;

		// Replace a narrower conditional entry with a broader one.
		let narrow = conditional(node, 10);
		let broad = conditional(subtree, 10);
		for entry in [&narrow, &broad] {
			cache
				.cache_permissions(key.clone(), entry.clone(), None, 0)
				.await;
			assert_eq!(cache.get(&key, 0), std::slice::from_ref(entry));
			assert_eq!(
				receiver.try_recv().unwrap(),
				Write::Put(key.clone(), entry.clone())
			);
		}

		// Skip the conditional entries that the first one covers without writing them to the backend.
		for permission in [node, subtree] {
			cache
				.cache_permissions(key.clone(), conditional(permission, 20), None, 0)
				.await;
			assert_eq!(cache.get(&key, 0), std::slice::from_ref(&broad));
			assert!(receiver.is_empty());
		}

		// Replace the conditional entry with one that a sync can prove, and then skip an entry without a sync.
		let mut synced = conditional(subtree, 10);
		synced.condition.as_mut().unwrap().sync = Some(tg::sync::Key {
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
		});
		for entry in [synced.clone(), conditional(subtree, 20)] {
			cache.cache_permissions(key.clone(), entry, None, 0).await;
			assert_eq!(cache.get(&key, 0), std::slice::from_ref(&synced));
		}
		assert_eq!(
			receiver.try_recv().unwrap(),
			Write::Put(key.clone(), synced.clone())
		);
		assert!(receiver.is_empty());

		// Keep an unconditional entry beside the conditional one.
		let direct = subtree_entry(10);
		cache
			.cache_permissions(key.clone(), direct.clone(), None, 0)
			.await;
		assert_eq!(cache.get(&key, 0), [synced, direct]);
		receiver.try_recv().unwrap();

		// Insert a conditional entry after the first one expires.
		let later = conditional(subtree, 20);
		cache
			.cache_permissions(key.clone(), later.clone(), None, 10)
			.await;
		assert_eq!(cache.get(&key, 10), std::slice::from_ref(&later));
		assert_eq!(receiver.try_recv().unwrap(), Write::Put(key, later));
	}

	#[tokio::test]
	async fn ancestors_follow_the_first_parent_for_each_principal() {
		let cache = PermissionCache::new(10);
		let principal = tg::Principal::Process(tg::process::Id::new());
		let root = tg::object::Id::from(tg::blob::Id::new(b"root"));
		let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
		let child = tg::object::Id::from(tg::blob::Id::new(b"child"));
		let entry = Entry {
			condition: None,
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
		};
		// Record the child before learning its parent.
		cache.near_cache_permissions(&principal, &[child.clone().into()], &entry, None, 0);
		for (resource, ancestor) in [(&parent, &root), (&child, &parent), (&child, &root)] {
			let key = Key {
				principal: principal.clone(),
				resource: resource.clone().into(),
			};
			cache
				.cache_permissions(key, entry.clone(), Some(ancestor.clone()), 0)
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
	async fn backend_reads_coalesce_keys_and_ignore_canceled_requests() {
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

		PermissionCache::read_task(receiver, 4, |keys| async {
			assert_eq!(keys.len(), 2);
			assert!(keys.contains(&key) && keys.contains(&other));
			let entries = keys
				.into_iter()
				.map(|k| {
					vec![Entry {
						condition: None,
						expires_at: if k == key { 10 } else { 20 },
						permissions: vec![tg::authorization::Permission::Object(
							tg::authorization::permission::object::Permission::Node,
						)],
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
		let cache = PermissionCache::new(10);
		let key = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::blob::Id::new(b"blob").into(),
		};
		let other = Key {
			principal: tg::Principal::Process(tg::process::Id::new()),
			..key.clone()
		};
		let direct = Entry {
			condition: None,
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
		};
		let condition = Condition {
			root: None,
			subject: other.principal.to_subject(),
			sync: Some(tg::sync::Key {
				nonce: tg::Nonce::new(),
				principal: tg::Principal::Root,
			}),
		};
		let delegated = Entry {
			condition: Some(condition),
			expires_at: 20,
			..direct.clone()
		};
		tokio::join!(
			cache.cache_permissions(key.clone(), direct.clone(), None, 0),
			cache.cache_permissions(key.clone(), delegated.clone(), None, 0),
		);
		let older = Entry {
			expires_at: 5,
			..direct
		};
		cache.cache_permissions(key.clone(), older, None, 0).await;
		assert_eq!(cache.get(&other, 1), Vec::<Entry>::new());
		assert_eq!(cache.get(&key, 9).len(), 2);
		assert_eq!(cache.get(&key, 10), vec![delegated]);
		assert_eq!(cache.get(&key, 20), Vec::<Entry>::new());
	}

	#[tokio::test]
	async fn eviction_is_local_before_the_writer_runs() {
		let cache = PermissionCache::new(10);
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
			condition: None,
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)],
		};
		let mut delegated = entry.clone();
		delegated.condition = Some(Condition {
			root: None,
			subject: other.principal.to_subject(),
			sync: Some(tg::sync::Key {
				nonce: tg::Nonce::new(),
				principal: tg::Principal::Root,
			}),
		});
		for (key, entry) in [
			(&key, &entry),
			(&second, &entry),
			(&other, &entry),
			(&key, &delegated),
		] {
			cache
				.cache_permissions(key.clone(), entry.clone(), None, 0)
				.await;
			assert_eq!(
				receiver.try_recv().unwrap(),
				Write::Put(key.clone(), entry.clone())
			);
		}
		cache.evict_principal(key.principal.clone()).await;
		assert_eq!(cache.get(&key, 1), Vec::<Entry>::new());
		assert_eq!(cache.get(&second, 1), Vec::<Entry>::new());
		assert_eq!(cache.get(&other, 1), vec![entry]);
		assert_eq!(cache.near_cache.lock().unwrap().count, 1);
		assert_eq!(cache.near_cache.lock().unwrap().expirations.len(), 1);
		assert_eq!(
			receiver.try_recv().unwrap(),
			Write::DeletePrincipal(key.principal)
		);
	}

	#[tokio::test]
	async fn near_cache_capacity_counts_entries_for_the_same_resource() {
		let cache = PermissionCache::new(1);
		let key = Key {
			principal: tg::Principal::Sandbox(tg::sandbox::Id::new()),
			resource: tg::blob::Id::new(b"object").into(),
		};
		let node = Entry {
			condition: None,
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)],
		};
		let subtree = Entry {
			condition: None,
			expires_at: 20,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
		};
		cache
			.cache_permissions(key.clone(), node.clone(), None, 0)
			.await;
		cache
			.cache_permissions(key.clone(), node.clone(), None, 0)
			.await;
		assert_eq!(cache.get(&key, 0), vec![node]);
		cache
			.cache_permissions(key.clone(), subtree.clone(), None, 0)
			.await;
		assert_eq!(cache.get(&key, 0), vec![subtree]);
		assert_eq!(cache.get(&key, 20), Vec::<Entry>::new());
	}

	#[tokio::test]
	async fn zero_near_cache_capacity_preserves_permission_cache_writes() {
		let cache = PermissionCache::new(0);
		let (sender, receiver) = async_channel::bounded(1);
		cache.sender.set(sender).unwrap();
		let key = Key {
			principal: tg::Principal::Sandbox(tg::sandbox::Id::new()),
			resource: tg::blob::Id::new(b"object").into(),
		};
		let entry = Entry {
			condition: None,
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)],
		};
		cache
			.cache_permissions(key.clone(), entry.clone(), None, 0)
			.await;
		assert_eq!(cache.get(&key, 0), Vec::<Entry>::new());
		assert_eq!(receiver.try_recv().unwrap(), Write::Put(key, entry));
	}

	#[tokio::test]
	async fn near_cache_capacity_is_shared_across_principals() {
		let cache = PermissionCache::new(2);
		let mut keys = Vec::new();
		for index in 0..3 {
			let key = Key {
				principal: tg::Principal::Process(tg::process::Id::new()),
				resource: tg::blob::Id::new(b"shared").into(),
			};
			let entry = Entry {
				condition: None,
				expires_at: 10 + index,
				permissions: vec![tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Node,
				)],
			};
			cache.cache_permissions(key.clone(), entry, None, 0).await;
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
		let near_cache = cache.near_cache.lock().unwrap();
		assert_eq!(near_cache.count, 0);
		assert!(near_cache.by_principal.is_empty());
		assert!(near_cache.expirations.is_empty());
	}

	#[tokio::test]
	async fn expired_and_empty_entries_are_neither_cached_nor_enqueued() {
		let cache = PermissionCache::new(10);
		let (sender, receiver) = async_channel::bounded(2);
		cache.sender.set(sender).unwrap();
		let key = Key {
			principal: tg::Principal::Sandbox(tg::sandbox::Id::new()),
			resource: tg::blob::Id::new(b"object").into(),
		};
		let mut empty = subtree_entry(20);
		empty.permissions.clear();
		for entry in [subtree_entry(10), empty] {
			cache.cache_permissions(key.clone(), entry, None, 10).await;
		}
		assert_eq!(cache.get(&key, 10), Vec::<Entry>::new());
		assert!(receiver.is_empty());
	}

	#[tokio::test]
	async fn full_queue_applies_backpressure_after_updating_the_near_cache() {
		let cache = PermissionCache::new(10);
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
			condition: None,
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)],
		};

		// Fill the queue even when the near cache already covers the entry.
		cache.near_cache_permissions(
			&key.principal,
			std::slice::from_ref(&key.resource),
			&entry,
			None,
			0,
		);
		cache
			.cache_permissions(key.clone(), entry.clone(), None, 0)
			.await;
		let write = cache.cache_permissions(second.clone(), entry.clone(), None, 0);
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

	fn subtree_entry(expires_at: i64) -> Entry {
		Entry {
			condition: None,
			expires_at,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
		}
	}
}
