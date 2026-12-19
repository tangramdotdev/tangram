use {
	super::{Component, Item, delegation},
	std::{collections::BTreeSet, time::Duration},
	tangram_client::{authorization::Subject, prelude::*},
	tangram_server_core::{
		Session,
		authorization::cache::{Entry, Key},
	},
	tokio::time::Instant,
};

impl Component {
	pub(super) async fn verify_cached(
		&self,
		session: &Session,
		items: &mut [Item],
		subject: Option<&Subject>,
		current_sync: Option<&tg::sync::Id>,
		search: bool,
		defer_sync_errors: bool,
	) -> tg::Result<()> {
		// Apply the cached permissions before looking up permissions in the index.
		let cache = &session.server.authorization_cache;
		let mut delegations = delegation::collect(session, items);
		let mut seen = BTreeSet::new();
		for (position, item) in items.iter_mut().enumerate() {
			let Some(key) = item.cache_key(subject) else {
				continue;
			};
			for entry in cache.get(&key, session.server.clock.unix_timestamp()).await {
				if cache.shared() {
					seen.insert((position, entry.clone()));
				}
				item.apply_entry(position, entry, &mut delegations);
			}
		}
		let start = Instant::now();
		let delay = session.server.config.verification.permissions.delay;
		let mut backoff = Duration::from_millis(1);
		loop {
			let keys = items
				.iter()
				.enumerate()
				.filter(|(_, item)| cache.shared() && !item.proven())
				.filter_map(|(position, item)| Some((position, item.cache_key(subject)?)))
				.collect::<Vec<_>>();
			delegations.sort_by_key(|d| d.position);
			if !keys.is_empty() || delegations.is_empty() || (!search && defer_sync_errors) {
				let group = delegations.iter().collect::<Vec<_>>();
				delegation::direct(session, items, subject, &group).await?;
			}
			if items.iter().all(Item::proven) {
				return Ok(());
			}

			// Give shared writes and live syncs the same head start over the graph search.
			let entries = {
				let verify = async {
					if !keys.is_empty() && search {
						tokio::time::sleep_until(start + delay).await;
					}
					if !search && defer_sync_errors {
						Ok(())
					} else if delegations.is_empty() {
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
						if !entries.is_empty() || !search {
							return entries;
						}
						tokio::time::sleep(backoff).await;
						backoff = (backoff * 2).min(delay.max(Duration::from_millis(1)));
					}
				};
				if search {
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
				items[position].apply_entry(position, entry, &mut delegations);
			}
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
	) {
		let tg::Selector::Id(resource) = &self.resource else {
			return;
		};
		let body = tg::authorization::Body {
			expires_at: entry.expires_at,
			permissions: entry.permissions,
			resource: resource.clone(),
			root: entry.sync.as_ref().and_then(|sync| sync.root.clone()),
			subject: entry.sync.as_ref().map(|sync| sync.subject.clone()),
			sync: entry.sync.map(|sync| sync.id),
		};
		if body.has_subject() {
			if let Some(delegation) = delegation::Delegation::from_body(position, self, body) {
				delegations.push(delegation);
			}
		} else {
			self.insert_body(&body);
		}
	}

	pub(super) async fn cache_indexed(&self, session: &Session, subject: Option<&Subject>) {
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
		server
			.authorization_cache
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
	fn conditional_permissions_require_verification_and_hits_are_not_reissued() {
		let mut item = object();
		let mut delegations = Vec::new();
		let sync = Sync {
			id: tg::sync::Id::new(),
			root: None,
			subject: tg::authorization::Subject::Process(tg::process::Id::new()),
		};
		let mut entry = Entry {
			expires_at: 42,
			permissions: vec![tg::authorization::Permission::Object(
				permission::object::Permission::Subtree,
			)],
			sync: Some(sync),
		};
		item.apply_entry(0, entry.clone(), &mut delegations);
		assert_eq!(delegations.len(), 1);
		assert!(!item.proven());
		entry.sync = None;
		item.apply_entry(0, entry, &mut delegations);
		assert!(item.proven());
		assert_eq!(
			item.proofs.output(item.requested).unwrap().expires_at,
			Some(42)
		);
		assert!(item.indexed.output(item.requested).is_none());
	}

	fn object() -> Item {
		let arg = Arg {
			permissions: permission::Set::Object(permission::object::Set::NODE),
			principal: tg::Principal::Process(tg::process::Id::new()),
			resource: tg::Selector::Id(tg::blob::Id::new(b"test").into()),
			storage: tg::storage::Set::Object(tg::object::storage::Set::empty()),
			tokens: Vec::new(),
			trusted: None,
		};
		Item::new(arg, None, None).unwrap()
	}
}
