use {
	super::{Component, Entry, Item},
	futures::{
		FutureExt as _, StreamExt as _,
		future::{AbortHandle, BoxFuture, Shared, abortable},
		stream::FuturesUnordered,
	},
	std::{
		collections::{BTreeMap, BTreeSet},
		sync::{Arc, Mutex},
		time::Duration,
	},
	tangram_client::{
		authorization::{
			Permission, Subject,
			permission::{Set, object::Permission as Object, process::Permission as Process},
		},
		prelude::*,
	},
	tangram_index::prelude::*,
	tangram_server_core::{Session, clock::Clock, verify::Sync},
};

type Answer<'a> = (
	&'a Delegation,
	tg::Result<Option<tangram_server_core::sync::service::Output>>,
);

pub(super) struct Delegation {
	expires_at: i64,
	limit: Set,
	permissions: Set,
	pub(super) position: usize,
	principal: tg::Principal,
	resource: tg::Id,
	root: Option<tg::object::Id>,
	subject: Subject,
	sync: tg::sync::Key,
	target: tg::Id,
}

/// The syncs of a batch of requests that failed, which are read once for the batch if a sync does not acknowledge its request.
#[derive(Clone)]
struct FailedSyncs<'a> {
	cache: &'a crate::store::Cache,
	read: Shared<BoxFuture<'a, Arc<BTreeSet<tg::sync::Key>>>>,
	silent: Arc<Mutex<BTreeSet<tg::sync::Key>>>,
}

struct SyncVerification<'a> {
	cancel: Vec<Vec<AbortHandle>>,
	items: Vec<Item>,
	requests: FuturesUnordered<BoxFuture<'a, Option<Answer<'a>>>>,
}

pub(super) async fn verify(
	lookup: &crate::cache::Lookup<'_>,
	items: &mut [Item],
	delegations: &[Delegation],
	search: bool,
	subject: Option<&Subject>,
	start: tokio::time::Instant,
) -> tg::Result<()> {
	let session = lookup.session;
	let component = lookup.component;

	// Resolve the caller's and the sync subjects' direct permissions in one batch.
	let all = delegations.iter().collect::<Vec<_>>();
	let mut error = direct(session, items, subject, &all).await.err();
	let remaining = all
		.into_iter()
		.filter(|d| !items[d.position].proven())
		.collect::<Vec<_>>();
	if items.iter().all(Item::proven) {
		return Ok(());
	}

	// Exclude the current sync only from live requests. Its subjects can still prove permissions through the index.
	let candidates = remaining
		.iter()
		.copied()
		.filter(|d| {
			Some(&d.sync) != lookup.current_sync
				&& !lookup.pending.contains(&(&d.sync, &d.subject, &d.target))
		})
		.collect::<Vec<_>>();
	let ack = tokio::sync::Notify::new();
	let clock = &session.server.clock;
	let mut verification =
		SyncVerification::new(session, &component.cache, items, &candidates, &ack);
	let wait = search || !verification.requests.is_empty();

	// Ask live syncs while polling the shared cache before searching any item in the batch.
	let delay = session.server.config.verification.search_delay;
	if search && component.cache.shared() {
		verification.wait_for_search(clock, start + delay).await;
		verification.merge(items);
		if items.iter().all(Item::proven) {
			return Ok(());
		}
	}

	if candidates.is_empty() {
		component
			.verify_index(lookup, items, subject, search, &remaining)
			.await?;
		if let Some(error) = error
			&& !items.iter().all(Item::proven)
		{
			return Err(error);
		}
		return Ok(());
	}

	// Keep the index search from waiting on the same live requests that it races.
	let lookup = &crate::cache::Lookup {
		pending: candidates
			.iter()
			.map(|d| (&d.sync, &d.subject, &d.target))
			.collect(),
		..*lookup
	};

	// Search immediately for items without a live request while the sync answers the others.
	let (immediate, mut delayed): (Vec<_>, Vec<_>) = Component::unproven(items)
		.into_iter()
		.partition(|&position| verification.cancel[position].is_empty());

	if !immediate.is_empty() {
		let initial = async {
			let group = remaining
				.iter()
				.copied()
				.filter(|d| immediate.binary_search(&d.position).is_ok())
				.collect::<Vec<_>>();
			if search {
				Component::verify_initial(lookup, items, subject, &immediate, &group).await?;
			}
			Ok(())
		};
		if let Err(source) = verification.race(clock, initial).await {
			error = Some(source);
		}
		verification.merge(items);
	}

	// Give the outstanding syncs time to prove availability before searching.
	if !verification.requests.is_empty() {
		let remaining = delay.saturating_sub(start.elapsed());
		if !remaining.is_zero() {
			let _ = tokio::time::timeout(remaining, verification.resolve(clock)).await;
		}
		verification.merge(items);
	}
	delayed.retain(|&position| !items[position].proven());
	if search && !delayed.is_empty() {
		let group = remaining
			.iter()
			.copied()
			.filter(|d| delayed.binary_search(&d.position).is_ok())
			.collect::<Vec<_>>();
		let initial = Component::verify_initial(lookup, items, subject, &delayed, &group);
		if let Err(source) = verification.race(clock, initial).await {
			error = Some(source);
		}
		verification.merge(items);
	}
	if items.iter().all(Item::proven) {
		return Ok(());
	}
	if !wait {
		return error.map_or(Ok(()), Err);
	}

	// Wait for indexing only after the initial search leaves an item unproven.
	loop {
		ack.notified().now_or_never();
		let result = verification
			.retry(session, items, subject, &remaining)
			.await;
		if let Err(source) = result {
			error = Some(source);
		}
		if items.iter().all(Item::proven) {
			return Ok(());
		}
		if search {
			let final_ = component.verify_final(lookup, items, subject, &remaining);
			if let Err(source) = verification.race(clock, final_).await {
				error = Some(source);
			}
			verification.merge(items);
			if items.iter().all(Item::proven) {
				return Ok(());
			}
		}
		if verification.requests.is_empty() && ack.notified().now_or_never().is_none() {
			break;
		}

		// Retry when a reconnect replaces the graph after the last index wait started.
		tokio::select! {
			() = verification.resolve(clock) => {},
			() = ack.notified() => {},
		}
		verification.merge(items);
		if items.iter().all(Item::proven) {
			return Ok(());
		}
	}

	if let Some(error) = error {
		return Err(error);
	}
	Ok(())
}

impl<'a> FailedSyncs<'a> {
	fn new(session: &'a Session, cache: &'a crate::store::Cache) -> Self {
		let silent = Arc::new(Mutex::new(BTreeSet::new()));
		let read = {
			let silent = silent.clone();
			async move {
				tokio::time::sleep(session.server.config.verification.search_delay).await;
				let syncs = silent.lock().unwrap().clone();
				let failed = cache.get_failed_syncs(&session.server, syncs).await;
				Arc::new(failed)
			}
			.boxed()
			.shared()
		};
		Self {
			cache,
			read,
			silent,
		}
	}

	/// Ask a sync to verify a node, returning `None` if the sync failed.
	async fn request(
		self,
		session: &Session,
		sync: &tg::sync::Key,
		arg: tangram_server_core::sync::service::VerifyArg,
		ack: &tokio::sync::Notify,
	) -> tg::Result<Option<tangram_server_core::sync::service::Output>> {
		// Do not ask a sync that this server knows failed.
		let now = session.server.clock.unix_timestamp();
		if self.cache.is_failed_sync(sync, now) {
			return Ok(None);
		}

		// Wait for the response, and check whether the sync failed if it does not acknowledge the request within a short delay.
		let acknowledged = tokio::sync::Notify::new();
		let request =
			session
				.server
				.components
				.sync
				.request_sync_verification(sync, arg, &acknowledged);
		let mut read = self.read.clone();
		let mut silent = true;
		tokio::pin!(request);
		self.silent.lock().unwrap().insert(sync.clone());
		let response = loop {
			tokio::select! {
				biased;
				response = &mut request => break response,
				() = acknowledged.notified() => {
					silent = false;
					self.silent.lock().unwrap().remove(sync);
					ack.notify_one();
				},
				failed = &mut read, if silent => {
					if failed.contains(sync) {
						return Ok(None);
					}
					silent = false;
				},
			}
		};
		self.silent.lock().unwrap().remove(sync);

		// Ignore the error of a sync that failed, because it says nothing about the caller's other permissions.
		if response.is_err() {
			let syncs = [sync.clone()].into();
			let failed = self.cache.get_failed_syncs(&session.server, syncs).await;
			if failed.contains(sync) {
				return Ok(None);
			}
		}

		response
	}
}

impl<'a> SyncVerification<'a> {
	fn new(
		session: &'a Session,
		cache: &'a crate::store::Cache,
		items: &[Item],
		group: &[&'a Delegation],
		ack: &'a tokio::sync::Notify,
	) -> Self {
		let mut cancel = vec![Vec::new(); items.len()];
		let failed_syncs = FailedSyncs::new(session, cache);
		let requests = FuturesUnordered::new();
		for &d in group {
			let Some(arg) = d.request(&items[d.position]) else {
				continue;
			};
			let failed_syncs = failed_syncs.clone();
			let (request, handle) = abortable(async move {
				let clock = &session.server.clock;
				let seconds = d
					.expires_at
					.saturating_sub(clock.unix_timestamp())
					.saturating_add(1);
				let duration = Duration::from_secs(u64::try_from(seconds).unwrap_or_default());
				let request = failed_syncs.request(session, &d.sync, arg, ack);
				let response = clock.timeout(duration, request).await.unwrap_or(Ok(None));

				// A sync may have finished between the index wait and the service request.
				if !matches!(response, Ok(Some(_))) {
					ack.notify_one();
				}

				(d, response)
			});
			cancel[d.position].push(handle);
			requests.push(request.map(Result::ok).boxed());
		}

		// Keep only new sync proofs in the live batch while the index borrows the original items.
		let mut items = items.to_vec();
		for item in &mut items {
			item.entries.clear();
			item.syncs.clear();
		}
		Self {
			cancel,
			items,
			requests,
		}
	}

	async fn retry(
		&mut self,
		session: &Session,
		items: &mut [Item],
		subject: Option<&Subject>,
		group: &[&Delegation],
	) -> tg::Result<()> {
		let clock = &session.server.clock;
		let index = &session.server.config.index;
		let cutoff = tokio::sync::OnceCell::new();
		let pending = !self.requests.is_empty();
		let waited = self
			.wait_for_index(
				clock,
				items,
				async |items| Component::await_writes(session, items, subject, group).await,
				|position, item| {
					// The delegations are collected in item order.
					let start = group.partition_point(|d| d.position < position);
					let root_storage = group[start..]
						.iter()
						.take_while(|d| d.position == position)
						.any(|d| d.needs_storage_update(item, clock.unix_timestamp()));
					Component::required_updates(std::slice::from_ref(item), index, root_storage)
				},
				|updates| async {
					// Keep the original transaction cutoff when a sync reply removes a queue from the wait.
					let transaction_id = if pending && (updates.len() > 1 || cutoff.initialized()) {
						Some(
							*cutoff
								.get_or_try_init(|| session.server.index.get_transaction_id())
								.await?,
						)
					} else {
						None
					};
					session
						.server
						.components
						.indexer
						.wait_for_updates(transaction_id, updates)
						.await
				},
			)
			.await?;
		if waited {
			let read = Component::read_index(session, items, subject, group);
			let result = self.race(clock, read).await;
			self.merge(items);
			result?;
		}

		Ok(())
	}

	async fn wait_for_index<F: Future<Output = tg::Result<()>>>(
		&mut self,
		clock: &Clock,
		items: &mut [Item],
		writes: impl AsyncFnOnce(&mut [Item]) -> tg::Result<()>,
		required: impl Fn(usize, &Item) -> BTreeSet<tg::index::Update>,
		wait: impl Fn(BTreeSet<tg::index::Update>) -> F,
	) -> tg::Result<bool> {
		// Combine sync replies with the writes before deciding which updates can still prove the items.
		let result = self.race(clock, writes(items)).await;
		self.merge(items);
		result?;
		if items.iter().all(Item::proven) {
			return Ok(false);
		}

		// Track the items that still need each queue so that a reply only requires rechecking its own item.
		let mut needs = BTreeMap::<_, BTreeSet<usize>>::new();
		for (position, item) in items.iter().enumerate() {
			for kind in required(position, item) {
				needs.entry(kind).or_default().insert(position);
			}
		}
		while !needs.is_empty() {
			let waiting = wait(needs.keys().copied().collect());
			tokio::pin!(waiting);
			loop {
				tokio::select! {
					biased;
					Some(response) = self.requests.next(), if !self.requests.is_empty() => {
						let Some(answer) = response else { continue; };
						let position = answer.0.position;
						self.apply(clock, answer);
						let remaining = required(position, &self.items[position]);
						let count = needs.len();
						needs.retain(|kind, positions| {
							if !remaining.contains(kind) {
								positions.remove(&position);
							}
							!positions.is_empty()
						});
						if needs.len() != count {
							break;
						}
					},
					result = &mut waiting => {
						self.merge(items);
						result?;
						return Ok(true);
					},
				}
			}
		}
		self.merge(items);

		Ok(false)
	}

	async fn wait_for_search(&mut self, clock: &Clock, deadline: tokio::time::Instant) {
		let delay = tokio::time::sleep_until(deadline);
		tokio::pin!(delay);
		tokio::select! {
			() = self.resolve(clock) => {
				if !self.items.iter().all(Item::proven) {
					delay.await;
				}
			},
			() = &mut delay => {},
		}
	}

	async fn race(
		&mut self,
		clock: &Clock,
		index: impl Future<Output = tg::Result<()>>,
	) -> tg::Result<()> {
		tokio::pin!(index);
		tokio::select! {
			biased;
			() = self.resolve(clock) => {
				if self.items.iter().all(Item::proven) {
					return Ok(());
				}
				index.await
			},
			result = &mut index => result,
		}
	}

	async fn resolve(&mut self, clock: &Clock) {
		while let Some(response) = self.requests.next().await {
			if let Some(answer) = response {
				self.apply(clock, answer);
			}
		}
	}

	fn apply(&mut self, clock: &Clock, (d, result): Answer<'_>) {
		let item = &mut self.items[d.position];
		let now = clock.unix_timestamp();
		if d.expires_at >= now {
			match result {
				Ok(Some(output)) => {
					if let Err(error) = d.apply_live(item, &output, now) {
						item.error = Some(error);
					}
				},
				Ok(None) => {},
				Err(error) => item.error = Some(error),
			}
		}
		if item.proven() {
			for handle in self.cancel[d.position].drain(..) {
				handle.abort();
			}
		}
	}

	fn merge(&mut self, items: &mut [Item]) {
		for (position, (item, live)) in items.iter_mut().zip(&mut self.items).enumerate() {
			item.stored.insert(live.stored);
			for entry in live.entries.drain(..) {
				item.insert_entry(&entry);
				if !item.entries.contains(&entry) {
					item.entries.push(entry);
				}
			}
			if let Some(error) = live.error.take() {
				item.error = Some(error);
			}
			for sync in live.syncs.drain(..) {
				item.insert_sync(sync);
			}
			if item.proven() {
				for handle in self.cancel[position].drain(..) {
					handle.abort();
				}
			}
			live.proofs.clone_from(&item.proofs);
			live.stored = item.stored;
		}
	}
}

impl Delegation {
	pub(super) fn from_entry(
		position: usize,
		item: &Item,
		resource: tg::Id,
		entry: Entry,
	) -> Option<Self> {
		let tg::Selector::Id(target) = &item.resource else {
			return None;
		};
		if item.proven() || !matches!(item.requested, Set::Object(_) | Set::Process(_)) {
			return None;
		}

		let limit = filter(item.requested, |permission| {
			if !permission.is_read_like() {
				return false;
			}
			if resource == *target {
				return entry.authorizes(permission);
			}
			match permission {
				Permission::Object(_) => {
					entry.authorizes(Permission::Object(Object::Subtree))
						|| [
							Process::NodeCommandObjects,
							Process::NodeErrorObjects,
							Process::NodeLogObjects,
							Process::NodeOutputObjects,
						]
						.into_iter()
						.any(|p| entry.authorizes(Permission::Process(p)))
				},
				Permission::Process(p) => entry.authorizes(Permission::Process(p.to_subtree())),
				_ => false,
			}
		});
		if limit.is_empty() && item.stored.contains(item.storage) {
			return None;
		}
		let Entry {
			expires_at,
			permissions,
			sync,
		} = entry;
		let sync = sync?;
		let key = sync.key();
		let subject = sync.subject;
		let root = sync.root;
		let principal = if subject.is_public() {
			tg::Principal::Anonymous
		} else {
			subject.try_to_principal().ok()?
		};
		let mut permissions = permissions.into_iter().map(Set::from_permission);
		let mut signed = permissions.next()?;
		for permission in permissions {
			signed.insert(permission);
		}
		Some(Self {
			expires_at,
			limit,
			permissions: signed,
			position,
			principal,
			resource,
			root,
			subject,
			sync: key,
			target: target.clone(),
		})
	}

	pub(super) fn needs_storage_update(&self, item: &Item, now: i64) -> bool {
		if !self.principal.is_root() || self.expires_at < now {
			return false;
		}
		let missing = filter(item.missing_permissions(), |permission| {
			self.limit.contains(Set::from_permission(permission))
		});
		if missing.is_empty() {
			return false;
		}
		if self.resource != self.target {
			return true;
		}
		match missing {
			Set::Object(set) => {
				let node = tg::storage::Set::Object(tg::object::storage::Set::NODE);
				item.stored.contains(node)
					&& !tg::authorization::permission::object::Set::NODE.contains(set)
			},
			Set::Process(set) => !tg::authorization::permission::process::Set::NODE.contains(set),
			_ => false,
		}
	}

	fn apply(&self, item: &mut Item, proven: &[Permission], expires_at: Option<i64>, now: i64) {
		let expires_at = expires_at.map_or(self.expires_at, |end| end.min(self.expires_at));
		if expires_at < now {
			return;
		}
		let permissions = self
			.limit
			.iter()
			.filter(|needed| proven.iter().any(|p| p.implies(*needed)))
			.collect::<Vec<_>>();
		if permissions.is_empty() {
			return;
		}
		let entry = Entry {
			expires_at,
			permissions,
			sync: None,
		};
		item.insert_entry(&entry);
		if !item.entries.contains(&entry) {
			item.entries.push(entry);
		}

		// Preserve the root when caching permissions for the object's children.
		if self.resource != self.target
			|| !self
				.permissions
				.contains(Set::from_permission(Permission::Object(Object::Subtree)))
		{
			return;
		}
		let Ok(object) = tg::object::Id::try_from(self.resource.clone()) else {
			return;
		};
		let root = self.root.clone().unwrap_or(object);
		let sync = Sync {
			expires_at,
			permissions: self.permissions,
			root: Some(root),
			subject: self.subject.clone(),
			sync: self.sync.clone(),
		};
		item.insert_sync(sync);
	}

	fn apply_live(
		&self,
		item: &mut Item,
		output: &tangram_server_core::sync::service::Output,
		now: i64,
	) -> tg::Result<()> {
		let storage = match output {
			tangram_server_core::sync::service::Output::Object(object) => {
				tg::storage::Set::Object(object.storage)
			},
			tangram_server_core::sync::service::Output::Process(process) => {
				tg::storage::Set::Process(process.storage)
			},
		};
		for (resource, entry) in output.entries() {
			if resource != &self.target || entry.sync.is_some() {
				return Err(tg::error!(
					"received an unexpected authorization entry from a sync"
				));
			}
			entry.validate_at(resource, now).map_err(|error| {
				tg::error!(
					!error,
					"received an invalid authorization entry from a sync"
				)
			})?;
		}
		item.stored.insert(storage);
		for (_, entry) in output.entries() {
			self.apply(item, &entry.permissions, Some(entry.expires_at), now);
		}
		Ok(())
	}

	fn request(&self, item: &Item) -> Option<tangram_server_core::sync::service::VerifyArg> {
		let permissions = filter(item.missing_permissions(), |p| {
			self.limit.contains(Set::from_permission(p))
		});
		let storage = if item.stored.contains(item.storage) {
			item.storage.empty_like()
		} else {
			item.storage
		};
		if permissions.is_empty() && storage.is_empty() {
			return None;
		}
		let (root, root_permissions) = if self.resource == self.target {
			(self.root.clone().map(Into::into), None)
		} else {
			(Some(self.resource.clone()), Some(self.permissions))
		};
		Some(tangram_server_core::sync::service::VerifyArg {
			node: self.target.clone(),
			permissions,
			principal: Some(self.principal.clone()),
			root,
			root_permissions,
			storage,
		})
	}
}

fn filter(set: Set, include: impl Fn(Permission) -> bool) -> Set {
	let mut result = set.empty_like();
	for p in set.iter().filter(|p| include(*p)) {
		result.insert(Set::from_permission(p));
	}
	result
}

pub(super) async fn direct(
	session: &Session,
	items: &mut [Item],
	subject: Option<&Subject>,
	group: &[&Delegation],
) -> tg::Result<()> {
	// Check the caller once per item alongside the subjects of its delegations.
	let mut positions = Vec::new();
	let mut args = Vec::new();
	for (position, item) in items.iter().enumerate() {
		for arg in item.permission_args(subject) {
			positions.push(position);
			args.push(arg);
		}
	}

	// Only an exact cache entry can name a root for the target.
	let mut lookups = Vec::new();
	let mut roots = Vec::new();
	for &d in group {
		if d.resource != d.target
			|| items[d.position].proven()
			|| d.expires_at < session.server.clock.unix_timestamp()
		{
			continue;
		}
		if d.principal.is_root() {
			roots.push(d);
			continue;
		}
		lookups.push((d, d.target.clone()));
		if let Some(root) = &d.root {
			lookups.push((d, root.clone().into()));
		}
	}
	args.extend(
		lookups
			.iter()
			.map(|(d, resource)| tangram_index::permission::get::Arg {
				resource: resource.clone(),
				subject: d.subject.clone(),
			}),
	);
	if !args.is_empty() {
		let mut results = session
			.server
			.index
			.get_permissions(&args)
			.await?
			.into_iter();
		for (position, output) in positions.into_iter().zip(&mut results) {
			items[position].insert_permissions(&output.permissions, output.expires_at);
		}
		let now = session.server.clock.unix_timestamp();
		for ((d, resource), output) in lookups.into_iter().zip(results) {
			let permissions = output.permissions;
			if resource != d.target && !permissions.contains(&Permission::Object(Object::Subtree)) {
				continue;
			}
			d.apply(&mut items[d.position], &permissions, output.expires_at, now);
		}
	}

	// Root can read exactly what the index records as stored.
	for (d, storage) in read_roots(session, &roots).await? {
		let item = &mut items[d.position];
		item.stored.insert(storage);
		d.apply(
			item,
			&stored_permissions(storage),
			None,
			session.server.clock.unix_timestamp(),
		);
	}
	Ok(())
}

async fn read_roots<'a>(
	session: &Session,
	group: &[&'a Delegation],
) -> tg::Result<Vec<(&'a Delegation, tg::storage::Set)>> {
	let mut results = Vec::new();
	let (objects, ids): (Vec<_>, Vec<_>) = group
		.iter()
		.filter_map(|&d| Some((d, tg::object::Id::try_from(d.resource.clone()).ok()?)))
		.unzip();
	if !ids.is_empty() {
		let entries = session.server.index.try_get_objects(&ids).await?;
		results.extend(
			objects
				.into_iter()
				.zip(entries)
				.filter_map(|(d, entry)| Some((d, tg::storage::Set::Object(entry?.storage)))),
		);
	}
	let (processes, ids): (Vec<_>, Vec<_>) = group
		.iter()
		.filter_map(|&d| Some((d, tg::process::Id::try_from(d.resource.clone()).ok()?)))
		.unzip();
	if !ids.is_empty() {
		let entries = session.server.index.try_get_processes(&ids).await?;
		results.extend(
			processes
				.into_iter()
				.zip(entries)
				.filter_map(|(d, entry)| Some((d, tg::storage::Set::Process(entry?.storage)))),
		);
	}
	Ok(results)
}

fn stored_permissions(storage: tg::storage::Set) -> Vec<Permission> {
	use tg::process::Storage;
	match storage {
		tg::storage::Set::Object(set) => set
			.iter()
			.map(|flag| {
				Permission::Object(match flag {
					tg::object::Storage::Node => Object::Node,
					tg::object::Storage::Subtree => Object::Subtree,
				})
			})
			.collect(),
		tg::storage::Set::Process(set) => set
			.iter()
			.map(|flag| {
				Permission::Process(match flag {
					Storage::Node => Process::Node,
					Storage::NodeCommandObjects => Process::NodeCommandObjects,
					Storage::NodeErrorObjects => Process::NodeErrorObjects,
					Storage::NodeLogObjects => Process::NodeLogObjects,
					Storage::NodeOutputObjects => Process::NodeOutputObjects,
					Storage::Subtree => Process::Subtree,
					Storage::SubtreeCommandObjects => Process::SubtreeCommandObjects,
					Storage::SubtreeErrorObjects => Process::SubtreeErrorObjects,
					Storage::SubtreeLogObjects => Process::SubtreeLogObjects,
					Storage::SubtreeOutputObjects => Process::SubtreeOutputObjects,
				})
			})
			.collect(),
	}
}

pub(super) async fn search_index(
	lookup: &crate::cache::Lookup<'_>,
	items: &mut [Item],
	group: &[&Delegation],
	config: tangram_index::verify::Config,
) -> tg::Result<()> {
	let session = lookup.session;

	// Prove the subject's permissions on the signed resource independently of the caller.
	let mut roots = Vec::new();
	let mut searches = Vec::new();
	for &d in group {
		if items[d.position].missing_permissions().is_empty()
			|| d.expires_at < session.server.clock.unix_timestamp()
		{
			continue;
		}
		if d.principal.is_root() {
			if d.resource != d.target {
				roots.push(d);
			}
			continue;
		}
		let requested = if d.resource == d.target {
			d.limit
		} else {
			d.permissions
		};
		let arg = crate::Arg {
			entries: Vec::new(),
			requested,
			required: requested.empty_like(),
			resource: tg::Selector::Id(d.resource.clone()),
			subject: Some(d.subject.clone()),
		};
		searches.push((d, arg));
	}
	let mut sources = Vec::new();
	if !searches.is_empty() {
		let (delegations, args): (Vec<_>, Vec<_>) = searches.into_iter().unzip();
		let args = args
			.into_iter()
			.map(|arg| (tg::Principal::Anonymous, arg))
			.collect();
		let outputs = crate::batch::search(lookup, args, config).await?;
		let now = session.server.clock.unix_timestamp();
		for (d, output) in delegations.into_iter().zip(outputs) {
			let permissions = output.permissions.iter().collect::<Vec<_>>();
			if d.resource == d.target {
				d.apply(&mut items[d.position], &permissions, output.expires_at, now);
			} else {
				sources.push((d, permissions, output.expires_at));
			}
		}
	}
	for (d, storage) in read_roots(session, &roots).await? {
		sources.push((d, stored_permissions(storage), None));
	}

	// Search for a path from the proven resource using only the signed subset.
	let mut args = Vec::new();
	let mut paths = Vec::new();
	for (d, proven, expiry) in sources {
		let expires_at = expiry.map_or(d.expires_at, |end| end.min(d.expires_at));
		let permissions = d
			.permissions
			.iter()
			.filter(|p| proven.iter().any(|q| q.implies(*p)))
			.collect::<Vec<_>>();
		if permissions.is_empty()
			|| expires_at < session.server.clock.unix_timestamp()
			|| items[d.position].proven()
		{
			continue;
		}
		let entry = Entry {
			expires_at,
			permissions,
			sync: None,
		};
		let arg = crate::Arg {
			entries: vec![(d.resource.clone(), entry)],
			requested: d.limit,
			required: d.limit.empty_like(),
			resource: items[d.position].resource.clone(),
			subject: None,
		};
		args.push(arg);
		paths.push((d, expires_at));
	}
	if !args.is_empty() {
		let args = args
			.into_iter()
			.map(|arg| (tg::Principal::Anonymous, arg))
			.collect();
		let outputs = crate::batch::search(lookup, args, config).await?;
		let now = session.server.clock.unix_timestamp();
		for ((d, end), output) in paths.into_iter().zip(outputs) {
			let expiry = output.expires_at.map_or(end, |expiry| expiry.min(end));
			let permissions = output.permissions.iter().collect::<Vec<_>>();
			d.apply(&mut items[d.position], &permissions, Some(expiry), now);
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn live_syncs_run_during_the_shared_cache_delay() {
		let clock = Clock::new(None, None);
		for available in [true, false] {
			let (mut item, mut delegation) = example(true);
			delegation.expires_at = i64::MAX;
			item.insert_permissions(&[Permission::Object(Object::Subtree)], None);
			item.storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
			let mut verification = SyncVerification {
				cancel: vec![Vec::new()],
				items: vec![item],
				requests: FuturesUnordered::new(),
			};

			// Answer the live request before the search deadline.
			let (sender, receiver) = tokio::sync::oneshot::channel();
			verification.requests.push(
				async {
					sender.send(()).unwrap();
					let output = tangram_server_core::sync::service::ObjectOutput {
						entries: Vec::new(),
						permissions: tg::authorization::permission::object::Set::empty(),
						storage: tg::object::storage::Set::NODE,
					};
					let output = available
						.then_some(tangram_server_core::sync::service::Output::Object(output));
					Some((&delegation, Ok(output)))
				}
				.boxed(),
			);

			// Only a successful answer can finish the wait early.
			let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
			let wait = verification.wait_for_search(&clock, deadline);
			tokio::pin!(wait);
			assert_eq!(futures::poll!(&mut wait).is_ready(), available);
			assert_eq!(receiver.now_or_never(), Some(Ok(())));
		}
	}

	#[tokio::test]
	async fn sync_reply_removes_only_the_storage_wait() {
		use tg::index::Update;

		// Two objects need subtree storage and the third needs permissions.
		let storage = tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE;
		let mut delegations = Vec::new();
		let mut items = Vec::new();
		for position in 0..2 {
			let (mut item, mut delegation) = example(true);
			delegation.position = position;
			delegation.expires_at = i64::MAX;
			item.insert_permissions(&[Permission::Object(Object::Subtree)], None);
			item.storage = tg::storage::Set::Object(storage);
			item.stored = tg::storage::Set::Object(tg::object::storage::Set::NODE);
			delegations.push(delegation);
			items.push(item);
		}
		items.push(example(true).0);
		let mut verification = SyncVerification {
			cancel: vec![Vec::new(); items.len()],
			items: items.clone(),
			requests: FuturesUnordered::new(),
		};

		// Answer each storage request after verification starts waiting for both queues.
		let mut senders = Vec::new();
		for delegation in &delegations {
			let (sender, receiver) = tokio::sync::oneshot::channel();
			senders.push(sender);
			verification.requests.push(
				async move {
					receiver.await.unwrap();
					let output = tangram_server_core::sync::service::ObjectOutput {
						entries: Vec::new(),
						permissions: tg::authorization::permission::object::Set::empty(),
						storage,
					};
					Some((
						delegation,
						Ok(Some(tangram_server_core::sync::service::Output::Object(
							output,
						))),
					))
				}
				.boxed(),
			);
		}

		// Keep waiting for storage until both objects are available.
		let clock = Clock::new(None, None);
		let index = tangram_server_core::config::Index::Lmdb(
			tangram_server_core::config::LmdbIndex::default(),
		);
		let waits = std::cell::RefCell::new(Vec::new());
		let wait = verification.wait_for_index(
			&clock,
			&mut items,
			async |_| Ok(()),
			|_, item| Component::required_updates(std::slice::from_ref(item), &index, false),
			|queues| {
				let storage = queues.contains(&Update::StorageAndMetadata);
				waits.borrow_mut().push(queues);
				async move {
					if storage {
						futures::future::pending::<()>().await;
					}
					Ok(())
				}
			},
		);
		tokio::pin!(wait);
		assert!(futures::poll!(&mut wait).is_pending());
		senders.pop().unwrap().send(()).unwrap();
		assert!(futures::poll!(&mut wait).is_pending());
		senders.pop().unwrap().send(()).unwrap();
		assert!(wait.now_or_never().unwrap().unwrap());
		assert_eq!(
			*waits.borrow(),
			[
				BTreeSet::from([Update::Permission, Update::StorageAndMetadata]),
				BTreeSet::from([Update::Permission]),
			]
		);
	}

	#[tokio::test]
	async fn mixed_proofs_skip_updates_and_cancel_the_remaining_requests() {
		let (first, _) = example(true);
		let (second, mut delegation) = example(true);
		delegation.position = 1;
		delegation.expires_at = i64::MAX;
		let mut items = vec![first, second];
		let (pending, handle) = abortable(futures::future::pending::<Answer<'_>>());
		let mut verification = SyncVerification {
			cancel: vec![vec![handle], Vec::new()],
			items: items.clone(),
			requests: FuturesUnordered::new(),
		};
		verification.requests.push(pending.map(Result::ok).boxed());
		let subtree = Permission::Object(Object::Subtree);

		// Answer the second item through the sync while the first still has a pending request.
		let entry = Entry {
			expires_at: delegation.expires_at,
			permissions: vec![subtree],
			sync: None,
		};
		let output = tangram_server_core::sync::service::ObjectOutput {
			entries: vec![(delegation.target.clone(), entry)],
			permissions: tg::authorization::permission::object::Set::SUBTREE,
			storage: tg::object::storage::Set::empty(),
		};
		let answer = Some((
			&delegation,
			Ok(Some(tangram_server_core::sync::service::Output::Object(
				output,
			))),
		));
		verification
			.requests
			.push(futures::future::ready(answer).boxed());

		// Prove the first item with the write and finish without waiting for any derived updates.
		let clock = Clock::new(None, None);
		verification
			.wait_for_index(
				&clock,
				&mut items,
				async |items| {
					items[0].insert_permissions(&[subtree], None);
					Ok(())
				},
				|_, _| panic!("the combined proofs already satisfy both items"),
				|_| async { panic!("unexpected update wait") },
			)
			.await
			.unwrap();
		assert!(items.iter().all(Item::proven));
		assert!(verification.items.iter().all(Item::proven));
		assert!(
			verification
				.requests
				.next()
				.now_or_never()
				.unwrap()
				.unwrap()
				.is_none()
		);
		assert!(items[0].syncs.is_empty());
		assert_eq!(items[1].syncs[0].sync, delegation.sync);
	}

	#[test]
	fn live_entries_require_the_requested_resource_and_unconditional_permissions() {
		use tangram_server_core::sync::service::{ObjectOutput, Output};
		let (mut item, delegation) = example(true);
		let target = delegation.target.clone();
		let entry = Entry {
			expires_at: 10,
			permissions: vec![Permission::Object(Object::Node)],
			sync: None,
		};
		let mut contingent = entry.clone();
		let sync = tangram_cache::permission::Sync {
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
			root: None,
			subject: tg::authorization::Subject::Root,
		};
		contingent.sync = Some(sync);
		let mut expired = entry.clone();
		expired.expires_at = 1;
		let mut invalid = entry.clone();
		invalid.permissions = vec![Permission::Process(Process::Node)];
		for pair in [
			(tg::Id::new_uuidv7(tg::id::Kind::File), entry),
			(target.clone(), contingent),
			(target.clone(), expired),
			(target, invalid),
		] {
			let output = ObjectOutput {
				entries: vec![pair],
				permissions: tg::authorization::permission::object::Set::NODE,
				storage: tg::object::storage::Set::NODE,
			};
			assert!(
				delegation
					.apply_live(&mut item, &Output::Object(output), 2)
					.is_err()
			);
			assert!(item.permissions().is_empty());
			assert!(item.stored.is_empty());
		}
	}

	#[test]
	fn root_subtree_proof_requires_a_stored_node() {
		let (mut item, mut delegation) = example(true);
		delegation.principal = tg::Principal::Root;
		assert!(!delegation.needs_storage_update(&item, 0));
		item.stored = tg::storage::Set::Object(tg::object::storage::Set::NODE);
		assert!(delegation.needs_storage_update(&item, 0));
	}

	#[test]
	fn child_permissions_keep_the_original_root_and_the_shorter_expiration() {
		let (mut item, delegation) = example(true);
		let node = Permission::Object(Object::Node);
		delegation.apply(&mut item, &[node], None, 11);
		assert!(item.permissions().is_empty());
		assert!(item.syncs.is_empty());
		delegation.apply(&mut item, &[node], Some(5), 0);
		assert_eq!(item.permissions(), Set::from_permission(node));
		assert_eq!(item.syncs[0].expires_at, 5);
		assert_eq!(item.syncs[0].root.as_ref(), delegation.root.as_ref());
		delegation.apply(&mut item, &[node], Some(20), 0);
		assert_eq!(item.syncs.len(), 1);
		assert_eq!(item.syncs[0].expires_at, 10);
	}

	#[test]
	fn a_node_permission_cannot_delegate_a_subtree() {
		let (mut item, delegation) = example(false);
		let node = Set::from_permission(Permission::Object(Object::Node));
		delegation.apply(&mut item, &[Permission::Object(Object::Subtree)], None, 0);
		assert_eq!(item.permissions(), node);
		assert!(item.syncs.is_empty());
	}
	fn example(subtree: bool) -> (Item, Delegation) {
		let target = tg::Id::new_uuidv7(tg::id::Kind::File);
		let root = tg::object::Id::try_from(tg::Id::new_uuidv7(tg::id::Kind::Directory)).unwrap();
		let principal = tg::Principal::Process(tg::process::Id::new());
		let requested = Set::Object(vec![Object::Node, Object::Subtree].into());
		let permissions = if subtree {
			requested
		} else {
			Set::from_permission(Permission::Object(Object::Node))
		};
		let arg = tangram_server_core::verify::Arg::new(target.clone()).required(requested);
		let item = Item::new(arg, tg::Principal::Anonymous).unwrap();
		let delegation = Delegation {
			expires_at: 10,
			limit: permissions,
			permissions,
			position: 0,
			principal: principal.clone(),
			resource: target.clone(),
			root: Some(root),
			subject: principal.to_subject(),
			sync: tg::sync::Key {
				nonce: tg::Nonce::new(),
				principal: tg::Principal::Root,
			},
			target,
		};
		(item, delegation)
	}
}
