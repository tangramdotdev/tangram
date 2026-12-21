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
	reader: OnceLock<async_channel::Sender<Read>>,
	sender: OnceLock<async_channel::Sender<Write>>,
}

struct Read {
	key: Key,
	sender: oneshot::Sender<tg::Result<Vec<Entry>>>,
}

struct Entries {
	by_principal: HashMap<tg::Principal, HashMap<tg::Id, Vec<Entry>>>,
	capacity: u64,
	expirations: BTreeSet<(i64, Key)>,
}

impl Cache {
	#[must_use]
	pub fn new(capacity: u64) -> Self {
		let entries = Mutex::new(Entries::new(capacity));
		Self {
			entries,
			reader: OnceLock::new(),
			sender: OnceLock::new(),
		}
	}

	pub(crate) fn start(&self, server: &Server) -> Option<Task<()>> {
		if !server.config.advanced.multi_server
			|| !matches!(
				server.config.cache,
				tangram_server_core::config::Cache::Scylla(_)
			) {
			return None;
		}
		let (sender, receiver) =
			async_channel::bounded(server.config.authorization.cache.channel_capacity);
		self.sender.set(sender).unwrap();
		let (reader, reads) =
			async_channel::bounded(server.config.authorization.cache.channel_capacity);
		self.reader.set(reader).unwrap();
		let server = server.clone();
		let task = Task::spawn(move |_| async move {
			tokio::join!(
				Self::read_task(
					reads,
					server.config.authorization.cache.batch_size,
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
			.cloned()
			.unwrap_or_default()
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
						.insert(&key, entry.clone(), now);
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
			self.entries
				.lock()
				.unwrap()
				.insert(&key, entry.clone(), now);
			sender.send(Write::Put(key, entry)).await.ok();
		} else {
			self.entries.lock().unwrap().insert(&key, entry, now);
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
			self.update(&key.clone(), |entries| {
				entries.retain(|entry| entry.expires_at > now);
			});
		}
	}

	fn insert(&mut self, key: &Key, entry: Entry, now: i64) {
		self.expire(now);
		self.update(key, |entries| entry.merge_into(entries));
		if self.expirations.len() as u64 > self.capacity
			&& let Some((_, key)) = self.expirations.first()
		{
			self.update(&key.clone(), Vec::clear);
		}
	}

	fn remove_principal(&mut self, principal: &tg::Principal) {
		if let Some(resources) = self.by_principal.remove(principal) {
			for (resource, entries) in resources {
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
	fn update(&mut self, key: &Key, change: impl FnOnce(&mut Vec<Entry>)) {
		let resources = self.by_principal.entry(key.principal.clone()).or_default();
		let entries = resources.entry(key.resource.clone()).or_default();
		let before = entries.iter().map(|entry| entry.expires_at).min();
		change(entries);
		let after = entries.iter().map(|entry| entry.expires_at).min();
		if before != after {
			if let Some(time) = before {
				self.expirations.remove(&(time, key.clone()));
			}
			if let Some(time) = after {
				self.expirations.insert((time, key.clone()));
			}
		}
		if entries.is_empty() {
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
			cache.insert(key.clone(), direct.clone(), 0),
			cache.insert(key.clone(), delegated.clone(), 0),
		);
		let older = Entry {
			expires_at: 5,
			..direct
		};
		cache.insert(key.clone(), older, 0).await;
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
			cache.insert(key.clone(), entry.clone(), 0).await;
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
			cache.insert(key.clone(), entry, 0).await;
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
		cache.insert(key.clone(), entry.clone(), 0).await;
		let write = cache.insert(second.clone(), entry.clone(), 0);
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
