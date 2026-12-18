use {
	super::{Authorization, Component, Item, delegation},
	std::{collections::BTreeSet, time::Duration},
	tangram_cache::permission::{Entry, Key},
	tangram_client::{authorization::Subject, prelude::*},
	tangram_server_core::Session,
	tokio::time::Instant,
};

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
		let cache = &self.cache;
		let mut delegations = Vec::new();
		let mut seen = BTreeSet::new();
		for (position, item) in items.iter_mut().enumerate() {
			let Some(key) = item.cache_key(subject) else {
				continue;
			};
			for entry in cache.get(&key, session.server.clock.unix_timestamp()).await {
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
				self.verify_sandbox_artifact(session, item, index, process, &artifact)
					.await;
			}
		}
		let start = Instant::now();
		let delay = session.server.config.verification.permissions.delay;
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
			if !keys.is_empty() || delegations.is_empty() || !syncs {
				let group = delegations.iter().filter(|_| syncs).collect::<Vec<_>>();
				delegation::direct(session, items, subject, &group).await?;
			}
			let items_ready = items.iter().all(Item::proven);
			if items_ready && keys.is_empty() {
				return Ok(());
			}

			// Give shared writes and live syncs the same head start over the graph search.
			let entries = {
				let verify = async {
					if !items_ready && !keys.is_empty() && search {
						tokio::time::sleep_until(start + delay).await;
					}
					if !syncs || delegations.is_empty() {
						self.verify_index(session, items, subject, search, &[])
							.await
					} else {
						delegation::verify(
							self,
							session,
							items,
							&delegations,
							current_sync,
							search,
							subject,
							start,
						)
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

	async fn verify_sandbox_artifact(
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
		for entry in self
			.cache
			.get(&key, session.server.clock.unix_timestamp())
			.await
		{
			if entry.sync.is_none() {
				item.insert_grant(&entry.into_grant(key.resource.clone()));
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
		let principal = match subject {
			Some(subject) => subject.try_to_principal().ok()?,
			None => self.principal.clone(),
		};
		Some(Key {
			principal,
			resource: resource.clone(),
		})
	}

	fn apply_entry(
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
		let grant = entry.into_grant(resource.clone());
		if grant.has_subject() {
			if let Some(delegation) = delegation::Delegation::from_grant(position, self, grant) {
				delegations.push(delegation);
			}
		} else {
			self.insert_grant(&grant);
		}
	}

	pub(super) async fn cache_indexed(
		&self,
		cache: &super::store::Cache,
		session: &Session,
		subject: Option<&Subject>,
	) {
		let Some(output) = self.indexed.output(self.requested) else {
			return;
		};
		let Some(key) = self.cache_key(subject) else {
			return;
		};
		let server = &session.server;
		let expires_at = server.permission_expiration(&key.resource);
		let entry = Entry {
			expires_at: output
				.expires_at
				.map_or(expires_at, |end| end.min(expires_at)),
			permissions: output.permissions.iter().collect(),
			sync: None,
		};
		cache
			.insert(key, entry, server.clock.unix_timestamp())
			.await;
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{Entry, Item},
		tangram_client::{authorization::permission, prelude::*},
		tangram_server_core::{authorization::cache::Sync, verify::Arg},
	};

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
