use {
	super::{Authorization, Component, Item, delegation},
	futures::FutureExt as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		time::Duration,
	},
	tangram_cache::permission::{Entry, Key},
	tangram_client::{authorization::Subject, prelude::*},
	tangram_server_core::Session,
	tokio::time::Instant,
};

pub(super) struct Lookup<'a> {
	pub component: &'a Component,
	pub current_sync: Option<&'a tg::sync::Key>,
	pub pending: BTreeSet<(&'a tg::sync::Key, &'a Subject, &'a tg::Id)>,
	pub searches: &'a tangram_server_core::config::PermissionSearchPhases,
	pub session: &'a Session,
	pub(super) syncs: bool,
}

impl Lookup<'_> {
	pub fn read<'a>(
		&'a self,
		principal: &'a tg::Principal,
		nodes: &'a [&'a crate::batch::search::Key],
	) -> futures::future::BoxFuture<'a, tg::Result<Vec<Option<i64>>>> {
		self.read_inner(principal, nodes).boxed()
	}

	async fn read_inner(
		&self,
		principal: &tg::Principal,
		nodes: &[&crate::batch::search::Key],
	) -> tg::Result<Vec<Option<i64>>> {
		let requests = nodes.iter().map(|(resource, permission, subject)| {
			(resource, std::iter::once(*permission), subject.as_ref())
		});
		let entries = self.read_entries(principal, requests).await;
		let server = &self.session.server;

		// Group contingent permissions by the subject whose authority the node tests.
		let now = server.clock.unix_timestamp();
		let mut results = Vec::with_capacity(nodes.len());
		let mut groups = BTreeMap::new();
		for (position, ((_, permission, subject), entries)) in
			nodes.iter().copied().zip(entries).enumerate()
		{
			let expires_at = cached_expiration(&entries, *permission, now);
			results.push(expires_at);
			if expires_at.is_none()
				&& self.syncs
				&& entries
					.iter()
					.any(|entry| entry.sync.is_some() && entry.expires_at > now)
			{
				groups
					.entry(subject.as_ref())
					.or_insert_with(Vec::new)
					.push((position, entries));
			}
		}

		// Validate the syncs without recursively starting another graph search.
		for (subject, group) in groups {
			let mut items = Vec::new();
			let mut positions = Vec::new();
			let mut delegations = Vec::new();
			for (position, entries) in group {
				let (resource, permission, _) = nodes[position];
				let arg = tangram_server_core::verify::Arg::new(resource.clone()).required(
					tg::authorization::permission::Set::from_permission(*permission),
				);
				let mut item = Item::new(arg, principal.clone())?;
				let start = delegations.len();
				for entry in entries {
					if entry.sync.is_some() && entry.expires_at > now {
						item.apply_entry(items.len(), entry, &mut delegations, true);
					}
				}
				if delegations.len() != start {
					items.push(item);
					positions.push(position);
				}
			}
			if items.is_empty() {
				continue;
			}
			delegation::verify(
				self,
				&mut items,
				&delegations,
				false,
				subject,
				Instant::now(),
			)
			.await?;
			let now = server.clock.unix_timestamp();
			for (position, item) in positions.into_iter().zip(items) {
				results[position] = item
					.entries
					.iter()
					.filter(|entry| entry.authorizes(nodes[position].1) && entry.expires_at > now)
					.map(|entry| entry.expires_at)
					.max();
			}
		}

		Ok(results)
	}

	pub(super) async fn read_entries<'a, I: Iterator<Item = tg::authorization::Permission>>(
		&self,
		principal: &tg::Principal,
		nodes: impl ExactSizeIterator<Item = (&'a tg::Id, I, Option<&'a Subject>)>,
	) -> Vec<Vec<Entry>> {
		// Check memory for every node before requesting the missing permissions together.
		let cache = &self.component.cache;
		let server = &self.session.server;
		let now = server.clock.unix_timestamp();
		let mut entries = vec![Vec::new(); nodes.len()];
		let mut missing = Vec::new();
		for (position, (resource, mut permissions, subject)) in nodes.enumerate() {
			let Some(key) = cache_key(principal, resource, subject) else {
				continue;
			};
			entries[position] = cache.get(&key, now);
			if cache.shared()
				&& permissions.any(|permission| {
					cached_expiration(&entries[position], permission, now).is_none()
				}) {
				missing.push((position, key));
			}
		}
		if !missing.is_empty() {
			let keys = missing.iter().map(|(_, key)| key.clone()).collect();
			match cache.get_shared_batch(server, keys).await {
				Ok(values) => {
					for ((position, _), values) in missing.into_iter().zip(values) {
						for entry in values {
							entry.merge_into(&mut entries[position]);
						}
					}
				},
				Err(error) => {
					tracing::warn!(error = %error.trace(), "failed to read the shared permissions");
				},
			}
		}

		entries
	}
}

impl Component {
	pub(super) async fn verify_cached(
		&self,
		session: &Session,
		items: &mut [Item],
		subject: Option<&Subject>,
		current_sync: Option<&tg::sync::Key>,
		search: bool,
		syncs: bool,
	) -> tg::Result<()> {
		// Apply the cached permissions before looking up permissions in the index.
		let lookup = Lookup {
			component: self,
			current_sync,
			pending: BTreeSet::new(),
			// verify_batch groups requests by search policy before checking the cache.
			searches: session
				.server
				.config
				.verification
				.permissions
				.searches
				.for_kind(items[0].requested.kind()),
			session,
			syncs,
		};
		let cache = &self.cache;
		let mut delegations = Vec::new();
		let mut seen = BTreeSet::new();
		for (position, item) in items.iter_mut().enumerate() {
			if syncs && item.proven() && item.permissions().contains(item.requested) {
				continue;
			}
			let Some(key) = item.cache_key(subject) else {
				continue;
			};
			for entry in cache.get(&key, session.server.clock.unix_timestamp()) {
				if cache.shared() {
					seen.insert((position, entry.clone()));
				}
				item.apply_entry(position, entry, &mut delegations, syncs);
			}
			if let tg::Principal::Process(process) = &key.principal
				&& let tangram_server_core::context::Origin::Sandbox(index) = session.context.origin
				&& !item.permissions().contains(item.requested)
				&& let Ok(artifact) = tg::artifact::Id::try_from(key.resource)
			{
				self.verify_sandbox_artifact(session, item, index, process, &artifact);
			}
		}
		// Check the hinted paths even when ordinary search is disabled.
		lookup
			.verify_ancestors(items, subject, &mut delegations)
			.await?;

		let start = Instant::now();
		let delay = session.server.config.verification.search_delay;
		let mut backoff = Duration::from_millis(1);
		loop {
			let keys = items
				.iter()
				.enumerate()
				.filter(|(_, item)| {
					cache.shared()
						&& (!item.proven() || !item.permissions().contains(item.requested))
				})
				.filter_map(|(position, item)| Some((position, item.cache_key(subject)?)))
				.collect::<Vec<_>>();
			delegations.sort_by_key(|d| d.position);
			if delegations.is_empty() || !syncs {
				delegation::direct(session, items, subject, &[]).await?;
			}
			let items_ready = items.iter().all(Item::proven);
			if items_ready && keys.is_empty() {
				return Ok(());
			}

			// Give shared writes and live syncs the same head start over the graph search.
			let entries = {
				let verify = async {
					if !syncs || delegations.is_empty() {
						if !items_ready && !keys.is_empty() && search {
							tokio::time::sleep_until(start + delay).await;
						}
						self.verify_index(&lookup, items, subject, search, &[])
							.await
					} else {
						delegation::verify(&lookup, items, &delegations, search, subject, start)
							.await
					}
				};
				if keys.is_empty() {
					return verify.await;
				}

				// Continue polling during the search. Reconsider only new permissions.
				let read = async {
					loop {
						let batch = keys.iter().map(|(_, key)| key.clone()).collect();
						let values = match cache.get_shared_batch(&session.server, batch).await {
							Ok(values) => values,
							Err(error) => {
								tracing::warn!(error = %error.trace(), "failed to read the shared permissions");
								return Vec::new();
							},
						};
						let now = session.server.clock.unix_timestamp();
						let mut entries = Vec::new();
						for ((position, _), values) in keys.iter().zip(values) {
							for entry in values {
								if entry.expires_at > now && seen.insert((*position, entry.clone()))
								{
									entries.push((*position, entry));
								}
							}
						}
						if !entries.is_empty() || !search || items_ready {
							return entries;
						}
						tokio::time::sleep(backoff).await;
						backoff = (backoff * 2).min(delay.max(Duration::from_millis(1)));
					}
				};
				if search && !items_ready {
					tokio::pin!(verify);
					tokio::select! {
						result = &mut verify => return result,
						entries = read => {
							if entries.is_empty() {
								return verify.await;
							}
							entries
						},
					}
				} else {
					let entries = read.await;
					if entries.is_empty() {
						return verify.await;
					}
					entries
				}
			};
			for (position, entry) in entries {
				items[position].apply_entry(position, entry, &mut delegations, syncs);
			}
		}
	}

	fn verify_sandbox_artifact(
		&self,
		session: &Session,
		item: &mut Item,
		index: u64,
		process: &tg::process::Id,
		artifact: &tg::artifact::Id,
	) {
		// Only share the originating sandbox's store with its own processes.
		let state = session.server.components.runner.state();
		let Some((sandbox, provider)) = state
			.sandboxes()
			.get(index)
			.filter(|sandbox| sandbox.processes.get(process).is_some())
			.map(|sandbox| (sandbox.id.clone(), sandbox.vfs.clone()))
		else {
			return;
		};

		// Use only established permissions without starting a search or waiting for a sync.
		let key = Key {
			principal: tg::Principal::Sandbox(sandbox),
			resource: artifact.clone().into(),
		};
		for entry in self.cache.get(&key, session.server.clock.unix_timestamp()) {
			if entry.sync.is_none() {
				item.insert_entry(&entry);
			}
		}
		if !item.permissions().contains(item.requested)
			&& let Some(expires_at) =
				provider.and_then(|provider| provider.try_authorize_subtree(artifact))
		{
			let output = Authorization {
				expires_at: Some(expires_at),
				permissions: tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::SUBTREE,
				),
			};
			item.proofs.insert(item.requested, output);
		}
	}
}

impl Item {
	fn cache_key(&self, subject: Option<&Subject>) -> Option<Key> {
		let tg::Selector::Id(resource) = &self.resource else {
			return None;
		};
		cache_key(&self.principal, resource, subject)
	}

	pub(super) fn apply_entry(
		&mut self,
		position: usize,
		entry: Entry,
		delegations: &mut Vec<delegation::Delegation>,
		syncs: bool,
	) {
		let tg::Selector::Id(resource) = &self.resource else {
			return;
		};
		if !syncs && let Some(sync) = &entry.sync {
			let mut permissions = self.requested.empty_like();
			for permission in self.requested.iter() {
				if permission.is_read_like()
					&& entry.permissions.iter().any(|p| p.implies(permission))
				{
					permissions.insert(permission.into());
				}
			}
			if !permissions.is_empty() {
				let sync = tangram_server_core::verify::Sync {
					expires_at: entry.expires_at,
					permissions,
					root: sync.root.clone(),
					subject: sync.subject.clone(),
					sync: sync.key(),
				};
				self.insert_sync(sync);
			}
			return;
		}
		if entry.sync.is_some() {
			if let Some(delegation) =
				delegation::Delegation::from_entry(position, self, resource.clone(), entry)
			{
				delegations.push(delegation);
			}
		} else {
			self.insert_entry(&entry);
		}
	}

	pub(super) async fn cache_indexed(&self, session: &Session, subject: Option<&Subject>) {
		let Some(output) = self.indexed.output(self.requested) else {
			return;
		};
		let Some(key) = self.cache_key(subject) else {
			return;
		};
		let arg = tangram_server_core::authorization::cache::Arg::new(
			key.resource,
			output.permissions.iter(),
		)
		.expires_at(output.expires_at);
		session.server.cache_permissions(&key.principal, arg).await;
	}
}

fn cache_key(
	principal: &tg::Principal,
	resource: &tg::Id,
	subject: Option<&Subject>,
) -> Option<Key> {
	let principal = match subject {
		Some(subject) => subject.try_to_principal().ok()?,
		None => principal.clone(),
	};
	Some(Key {
		principal,
		resource: resource.clone(),
	})
}

pub(super) fn cached_expiration(
	entries: &[Entry],
	permission: tg::authorization::Permission,
	now: i64,
) -> Option<i64> {
	entries
		.iter()
		.filter(|entry| {
			entry.sync.is_none()
				&& entry.expires_at > now
				&& entry
					.permissions
					.iter()
					.any(|granted| granted.implies(permission))
		})
		.map(|entry| entry.expires_at)
		.max()
}

#[cfg(test)]
mod tests {
	use {
		super::{Entry, Item},
		tangram_client::{authorization::permission, prelude::*},
		tangram_server_core::{authorization::cache::Sync, verify::Arg},
	};

	#[test]
	fn cached_permissions_require_a_live_unconditional_proof() {
		let node = tg::authorization::Permission::Object(permission::object::Permission::Node);
		let subtree =
			tg::authorization::Permission::Object(permission::object::Permission::Subtree);
		let mut entry = Entry {
			expires_at: 42,
			permissions: vec![subtree],
			sync: None,
		};
		assert_eq!(
			super::cached_expiration(std::slice::from_ref(&entry), node, 41),
			Some(42)
		);
		assert_eq!(
			super::cached_expiration(std::slice::from_ref(&entry), node, 42),
			None
		);
		entry.permissions = vec![node];
		assert_eq!(
			super::cached_expiration(std::slice::from_ref(&entry), subtree, 41),
			None
		);
		entry.sync = Some(Sync {
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
			root: None,
			subject: tg::authorization::Subject::Root,
		});
		assert_eq!(super::cached_expiration(&[entry], node, 41), None);
	}

	#[test]
	fn explicit_subject_never_uses_the_callers_cache() {
		let item = object();
		let process = tg::Principal::Process(tg::process::Id::new());
		assert_eq!(item.cache_key(None).unwrap().principal, item.principal);
		assert_eq!(
			item.cache_key(Some(&process.to_subject()))
				.unwrap()
				.principal,
			process
		);
		assert!(
			item.cache_key(Some(&tg::authorization::Subject::Public))
				.is_none()
		);
	}

	#[test]
	fn sync_permissions_require_verification_and_hits_are_not_reissued() {
		let mut item = object();
		let mut delegations = Vec::new();
		let sync = Sync {
			nonce: tg::Nonce::new(),
			principal: tg::Principal::Root,
			root: None,
			subject: tg::authorization::Subject::Process(tg::process::Id::new()),
		};
		let mut entry = Entry {
			expires_at: 42,
			permissions: vec![tg::authorization::Permission::Object(
				permission::object::Permission::Subtree,
			)],
			sync: Some(sync.clone()),
		};
		let mut deferred = object();
		deferred.apply_entry(0, entry.clone(), &mut delegations, false);
		assert!(delegations.is_empty());
		assert!(!deferred.proven());
		assert!(deferred.permissions().is_empty());
		let [pending] = deferred.syncs.as_slice() else {
			panic!()
		};
		assert_eq!(pending.permissions, deferred.requested);
		assert_eq!(pending.expires_at, 42);
		assert_eq!(pending.to_cache(), sync);
		item.apply_entry(0, entry.clone(), &mut delegations, true);
		assert_eq!(delegations.len(), 1);
		assert!(!item.proven());
		entry.sync = None;
		item.apply_entry(0, entry, &mut delegations, true);
		assert!(item.proven());
		assert_eq!(
			item.proofs.output(item.requested).unwrap().expires_at,
			Some(42)
		);
		assert!(item.indexed.output(item.requested).is_none());
	}

	fn object() -> Item {
		let arg = Arg::new(tg::Id::from(tg::blob::Id::new(b"test")))
			.required(permission::Set::Object(permission::object::Set::NODE));
		Item::new(arg, tg::Principal::Process(tg::process::Id::new())).unwrap()
	}
}
