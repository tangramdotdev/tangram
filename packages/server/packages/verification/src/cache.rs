use {
	super::{Authorization, Component, Item, delegation},
	futures::FutureExt as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		time::Duration,
	},
	tangram_cache::permission::{Condition, Entry, Key},
	tangram_client::{authorization::Subject, prelude::*},
	tangram_server_core::Session,
	tokio::time::Instant,
};

pub(super) struct Lookup<'a> {
	pub component: &'a Component,
	pub current_sync: Option<&'a tg::sync::Key>,
	pub pending: BTreeSet<(&'a tg::sync::Key, &'a Subject, &'a tg::Id)>,
	pub search_overrides: Option<&'a tangram_server_core::config::PermissionSearchPhases>,
	pub searches: Option<&'a tangram_server_core::config::PermissionSearchPhases>,
	pub session: &'a Session,
	pub(super) resolve_principals: bool,
	pub(super) resolve_syncs: bool,
}

/// The entries that a principal has for a resource, and the permissions that they were read for.
#[derive(Default)]
struct Read {
	entries: Vec<Entry>,
	permissions: BTreeSet<tg::authorization::Permission>,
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
		let mut entries = self.read_entries(principal, requests).await;
		let server = &self.session.server;

		// Resolve the conditions only for the nodes that the unconditional entries do not prove.
		let now = server.clock.unix_timestamp();
		let mut unproven = std::iter::zip(nodes, &mut entries)
			.filter(|((_, permission, _), entries)| {
				cached_expiration(entries, *permission, now).is_none()
			})
			.map(|((resource, _, _), entries)| (resource, entries))
			.collect::<Vec<_>>();
		self.resolve_conditions(&mut unproven).await;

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
				&& (self.resolve_principals || self.resolve_syncs)
				&& entries
					.iter()
					.any(|entry| entry.condition.is_some() && entry.expires_at > now)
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
					if entry.condition.is_some() && entry.expires_at > now {
						item.apply_entry(
							items.len(),
							entry,
							&mut delegations,
							self.resolve_principals,
							self.resolve_syncs,
						);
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

	/// Resolve the conditions that depend on another principal's permissions, adding the entries that the principal's cached permissions support, and put the unconditional entries first.
	pub(super) async fn resolve_conditions(&self, nodes: &mut [(&tg::Id, &mut Vec<Entry>)]) {
		if !self.resolve_principals {
			return;
		}
		let now = self.session.server.clock.unix_timestamp();
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let mut cached = BTreeMap::<tg::Principal, BTreeMap<tg::Id, Read>>::new();
		let mut visited = BTreeSet::new();
		let mut pending = nodes
			.iter()
			.enumerate()
			.flat_map(|(position, (_, entries))| {
				entries.iter().cloned().map(move |entry| (position, entry))
			})
			.collect::<Vec<_>>();
		while !pending.is_empty() {
			// Collect the principals to ask, each once for each node.
			let mut questions = Vec::new();
			for (position, entry) in std::mem::take(&mut pending) {
				let Some(Condition {
					root,
					subject,
					sync: None,
				}) = &entry.condition
				else {
					continue;
				};
				let Ok(principal) = subject.try_to_principal() else {
					continue;
				};
				let resource = nodes[position].0;
				let root = root
					.as_ref()
					.map(|root| tg::Id::from(root.clone()))
					.filter(|root| root != resource);
				let question = (
					position,
					principal.clone(),
					root.clone(),
					entry.permissions.clone(),
				);
				if entry.expires_at <= now || !visited.insert(question) {
					continue;
				}
				questions.push((position, principal, root, entry));
			}

			// Read each principal's permissions on the resources and on the roots that contain them together.
			let mut requests = BTreeMap::<_, BTreeMap<_, BTreeSet<_>>>::new();
			for (position, principal, root, entry) in &questions {
				let resources = std::iter::once((nodes[*position].0, entry.permissions.as_slice()))
					.chain(
						root.iter()
							.map(|root| (root, std::slice::from_ref(&subtree))),
					);
				for (resource, permissions) in resources {
					let read = cached
						.get(principal)
						.and_then(|resources| resources.get(resource))
						.is_some_and(|read| {
							permissions.iter().all(|p| read.permissions.contains(p))
						});
					if !read {
						requests
							.entry(principal.clone())
							.or_default()
							.entry(resource.clone())
							.or_default()
							.extend(permissions.iter().copied());
					}
				}
			}
			let reads = requests
				.into_iter()
				.map(|(principal, resources)| async move {
					let nodes = resources
						.iter()
						.map(|(resource, permissions)| {
							(resource, permissions.iter().copied(), None)
						})
						.collect::<Vec<_>>();
					let entries = self.read_entries(&principal, nodes.into_iter()).await;
					(principal, resources, entries)
				});
			for (principal, resources, entries) in futures::future::join_all(reads).await {
				let cached = cached.entry(principal).or_default();
				for ((resource, permissions), entries) in resources.into_iter().zip(entries) {
					let read = cached.entry(resource).or_default();
					read.entries = entries;
					read.permissions.extend(permissions);
				}
			}

			// Limit each entry that supports a condition to the permissions and the expiration of the entry that it resolves.
			for (position, principal, root, entry) in questions {
				let (resource, entries) = &mut nodes[position];
				let resource: &tg::Id = resource;
				let cached = &cached[&principal];
				let on_resource = cached[resource].entries.iter().filter_map(|found| {
					let permissions = intersect(&entry.permissions, &found.permissions);
					(!permissions.is_empty()).then_some((found, permissions, None))
				});
				let entry_permissions = &entry.permissions;
				let on_root = root.iter().flat_map(|root| {
					cached[root]
						.entries
						.iter()
						.filter(|found| found.authorizes(subtree))
						.map(move |found| (found, entry_permissions.clone(), Some(root)))
				});
				for (found, permissions, root) in on_resource.chain(on_root) {
					if found.expires_at <= now {
						continue;
					}
					let condition = found.condition.clone().map(|mut condition| {
						if condition.root.is_none() {
							condition.root =
								root.and_then(|root| tg::object::Id::try_from(root.clone()).ok());
						}
						condition
					});
					let found = Entry {
						condition,
						expires_at: found.expires_at.min(entry.expires_at),
						permissions,
					};
					pending.push((position, found.clone()));
					found.merge_into(entries);
				}
			}
		}
		for (_, entries) in nodes {
			entries.sort_by_key(|entry| entry.condition.is_some());
		}
	}

	pub(super) async fn read_entries<'a, I: Iterator<Item = tg::authorization::Permission>>(
		&self,
		principal: &tg::Principal,
		nodes: impl ExactSizeIterator<Item = (&'a tg::Id, I, Option<&'a Subject>)>,
	) -> Vec<Vec<Entry>> {
		// Check the near cache for every node before requesting the missing permissions together.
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
			if cache.enabled()
				&& permissions.any(|permission| {
					cached_expiration(&entries[position], permission, now).is_none()
				}) {
				missing.push((position, key));
			}
		}
		if !missing.is_empty() {
			let keys = missing.iter().map(|(_, key)| key.clone()).collect();
			match cache.get_backend_batch(server, keys).await {
				Ok(values) => {
					for ((position, _), values) in missing.into_iter().zip(values) {
						for entry in values {
							entry.merge_into(&mut entries[position]);
						}
					}
				},
				Err(error) => {
					tracing::warn!(error = %error.trace(), "failed to read the permission cache");
				},
			}
		}

		entries
	}
}

impl Component {
	pub(super) async fn verify_cached(
		&self,
		lookup: &Lookup<'_>,
		items: &mut [Item],
		subject: Option<&Subject>,
	) -> tg::Result<()> {
		let session = lookup.session;
		let search = lookup.searches.is_some();
		let shallow = !search && !lookup.resolve_principals && !lookup.resolve_syncs;
		if subject.is_none() {
			lookup.cache_tag_ancestors(items).await?;
		}
		let cache = &self.cache;
		let mut delegations = Vec::new();
		let mut seen = BTreeSet::new();
		let mut found = Vec::new();
		for (position, item) in items.iter().enumerate() {
			if lookup.resolve_syncs && item.proven() && item.permissions().contains(item.requested)
			{
				continue;
			}
			let Some(key) = item.cache_key(subject) else {
				continue;
			};
			let entries = cache.get(&key, session.server.clock.unix_timestamp());
			if cache.enabled() {
				seen.extend(entries.iter().map(|entry| (position, entry.clone())));
			}
			found.push((position, key, entries));
		}
		if lookup.resolve_principals {
			let now = session.server.clock.unix_timestamp();
			let mut unproven = found
				.iter_mut()
				.filter(|(position, _, entries)| {
					!items[*position].is_proven_by_unconditional_entries(entries, now)
				})
				.map(|(_, key, entries)| (&key.resource, entries))
				.collect::<Vec<_>>();
			lookup.resolve_conditions(&mut unproven).await;
		}

		// Keep the entries of each item to resolve their conditions again while polling.
		let mut known = BTreeMap::new();
		if cache.enabled() {
			for (position, _, entries) in &found {
				seen.extend(entries.iter().map(|entry| (*position, entry.clone())));
				known.insert(*position, entries.clone());
			}
		}
		for (position, key, entries) in found {
			let item = &mut items[position];
			for entry in entries {
				tangram_server_core::checkpoint!(
					session.server,
					"verification.cache.entry",
					resource = %key.resource,
					shallow,
				)
				.await;
				item.apply_entry(
					position,
					entry,
					&mut delegations,
					lookup.resolve_principals,
					lookup.resolve_syncs,
				);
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
					cache.enabled()
						&& (!item.proven() || !item.permissions().contains(item.requested))
				})
				.filter_map(|(position, item)| {
					Some((position, item.cache_key(subject)?, item.proven()))
				})
				.collect::<Vec<_>>();
			delegations.sort_by_key(|d| d.position);
			if delegations.is_empty() && (!shallow || keys.is_empty()) {
				let group = delegations.iter().collect::<Vec<_>>();
				delegation::direct(session, items, subject, &group).await?;
			}
			let items_ready = items.iter().all(Item::proven);
			if items_ready && keys.is_empty() {
				return Ok(());
			}

			// Give permission cache writes and live syncs the same head start over the graph search.
			let found = {
				let verify = async {
					if delegations.is_empty() {
						if !items_ready && !keys.is_empty() && search {
							tokio::time::sleep_until(start + delay).await;
						}
						let group = delegations.iter().collect::<Vec<_>>();
						self.verify_index(lookup, items, subject, search, &group)
							.await
					} else {
						delegation::verify(lookup, items, &delegations, search, subject, start)
							.await
					}
				};
				if keys.is_empty() {
					return verify.await;
				}

				// Continue polling during the search. Reconsider only new permissions.
				let read = async {
					let mut polling = false;
					loop {
						let batch = keys.iter().map(|(_, key, _)| key.clone()).collect();
						let values = match cache.get_backend_batch(&session.server, batch).await {
							Ok(values) => values,
							Err(error) => {
								tracing::warn!(error = %error.trace(), "failed to read the permission cache");
								return Vec::new();
							},
						};
						let now = session.server.clock.unix_timestamp();

						// Resolve the conditions of the new entries, and resolve every condition of the unproven items again while polling, because the principals that they depend on can gain permissions too.
						let mut unresolved = Vec::new();
						for ((position, key, proven), mut values) in keys.iter().zip(values) {
							values.retain(|entry| {
								entry.expires_at > now
									&& !seen.contains(&(*position, entry.clone()))
							});
							if values.is_empty() && (*proven || !polling) {
								continue;
							}
							seen.extend(values.iter().map(|entry| (*position, entry.clone())));
							let mut entries = known.get(position).cloned().unwrap_or_default();
							for entry in &values {
								entry.clone().merge_into(&mut entries);
							}
							unresolved.push((*position, &key.resource, values, entries));
						}
						let mut nodes = unresolved
							.iter_mut()
							.map(|(_, resource, _, entries)| (*resource, entries))
							.collect::<Vec<_>>();
						lookup.resolve_conditions(&mut nodes).await;

						// Return all of the new entries for each item together so they share one traversal.
						let mut entries = Vec::new();
						for (position, _, mut values, resolved) in unresolved {
							for entry in &resolved {
								if seen.insert((position, entry.clone())) {
									values.push(entry.clone());
								}
							}
							known.insert(position, resolved);
							if !values.is_empty() {
								values.sort_by_key(|entry| entry.condition.is_some());
								entries.push((position, values));
							}
						}
						if !entries.is_empty() || !search || items_ready {
							return entries;
						}
						polling = true;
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
					if entries.is_empty() && !shallow {
						return verify.await;
					}
					entries
				}
			};
			for (position, entries) in found {
				for entry in entries {
					items[position].apply_entry(
						position,
						entry,
						&mut delegations,
						lookup.resolve_principals,
						lookup.resolve_syncs,
					);
				}
			}
			// With no search or resolution, a single permission cache read is enough.
			if shallow {
				return delegation::direct(session, items, subject, &[]).await;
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
			if entry.condition.is_none() {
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

	/// Check whether the unconditional entries prove every requested permission of an item whose storage is proven, so that no condition is needed.
	fn is_proven_by_unconditional_entries(&self, entries: &[Entry], now: i64) -> bool {
		self.stored.contains(self.storage)
			&& self
				.requested
				.iter()
				.all(|permission| cached_expiration(entries, permission, now).is_some())
	}

	pub(super) fn apply_entry(
		&mut self,
		position: usize,
		entry: Entry,
		delegations: &mut Vec<delegation::Delegation>,
		resolve_principals: bool,
		resolve_syncs: bool,
	) {
		let tg::Selector::Id(resource) = self.resource.clone() else {
			return;
		};
		let Some(condition) = &entry.condition else {
			self.insert_entry(&entry);
			return;
		};

		// Return the condition for the object's children unless a sync is about to resolve it.
		if condition.sync.is_none() || !resolve_syncs || self.proven() {
			let mut permissions = self.requested.empty_like();
			for permission in self.requested.iter() {
				if permission.is_read_like()
					&& entry.permissions.iter().any(|p| p.implies(permission))
				{
					permissions.insert(permission.into());
				}
			}
			// Keep a sync even when the permissions are proven, because the sync also supplies the object's bytes.
			let needed = condition.sync.is_some() || !self.permissions().contains(self.requested);
			if !permissions.is_empty() && needed {
				let condition = tangram_server_core::verify::Condition {
					expires_at: entry.expires_at,
					permissions,
					root: condition.root.clone(),
					subject: condition.subject.clone(),
					sync: condition.sync.clone(),
				};
				self.insert_condition(condition);
			}
		}

		let resolve = if condition.sync.is_some() {
			resolve_syncs
		} else {
			resolve_principals
		};
		if resolve
			&& let Some(delegation) =
				delegation::Delegation::from_entry(position, self, resource, entry)
		{
			delegations.push(delegation);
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

/// Get the permissions that both lists prove.
fn intersect(
	left: &[tg::authorization::Permission],
	right: &[tg::authorization::Permission],
) -> Vec<tg::authorization::Permission> {
	let implied = |permission: &tg::authorization::Permission,
	               permissions: &[tg::authorization::Permission]| {
		permissions.iter().any(|other| other.implies(*permission))
	};
	let permissions = left
		.iter()
		.filter(|permission| implied(permission, right))
		.chain(right.iter().filter(|permission| implied(permission, left)))
		.copied()
		.collect::<BTreeSet<_>>();

	permissions.into_iter().collect()
}

pub(super) fn cached_expiration(
	entries: &[Entry],
	permission: tg::authorization::Permission,
	now: i64,
) -> Option<i64> {
	entries
		.iter()
		.filter(|entry| {
			entry.condition.is_none()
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
		tangram_server_core::{authorization::cache::Condition, verify::Arg},
	};

	#[test]
	fn cached_permissions_require_a_live_unconditional_proof() {
		let node = tg::authorization::Permission::Object(permission::object::Permission::Node);
		let subtree =
			tg::authorization::Permission::Object(permission::object::Permission::Subtree);
		let mut entry = Entry {
			condition: None,
			expires_at: 42,
			permissions: vec![subtree],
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
		entry.condition = Some(Condition {
			root: None,
			subject: tg::authorization::Subject::Root,
			sync: Some(tg::sync::Key {
				nonce: tg::Nonce::new(),
				principal: tg::Principal::Root,
			}),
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
	fn unresolved_process_permissions_do_not_start_delegations() {
		let mut item = object();
		let mut delegations = Vec::new();
		let subject = tg::authorization::Subject::Process(tg::process::Id::new());
		let entry = Entry {
			condition: Some(Condition {
				root: None,
				subject: subject.clone(),
				sync: None,
			}),
			expires_at: 42,
			permissions: item.requested.iter().collect(),
		};
		item.apply_entry(0, entry.clone(), &mut delegations, false, true);
		assert!(delegations.is_empty());
		assert!(!item.proven());
		let [condition] = item.conditions.as_slice() else {
			panic!()
		};
		assert_eq!(condition.subject, subject);
		assert_eq!(condition.expires_at, 42);
		item.apply_entry(0, entry, &mut delegations, true, false);
		assert_eq!(delegations.len(), 1);
	}

	#[test]
	fn sync_permissions_require_verification_and_hits_are_not_reissued() {
		let mut item = object();
		let mut delegations = Vec::new();
		let condition = Condition {
			root: None,
			subject: tg::authorization::Subject::Process(tg::process::Id::new()),
			sync: Some(tg::sync::Key {
				nonce: tg::Nonce::new(),
				principal: tg::Principal::Root,
			}),
		};
		let mut entry = Entry {
			condition: Some(condition.clone()),
			expires_at: 42,
			permissions: vec![tg::authorization::Permission::Object(
				permission::object::Permission::Subtree,
			)],
		};
		let mut deferred = object();
		deferred.apply_entry(0, entry.clone(), &mut delegations, true, false);
		assert!(delegations.is_empty());
		assert!(!deferred.proven());
		assert!(deferred.permissions().is_empty());
		let [pending] = deferred.conditions.as_slice() else {
			panic!()
		};
		assert_eq!(pending.permissions, deferred.requested);
		assert_eq!(pending.expires_at, 42);
		assert_eq!(pending.to_cache(), condition);
		item.apply_entry(0, entry.clone(), &mut delegations, false, true);
		assert_eq!(delegations.len(), 1);
		assert!(!item.proven());
		entry.condition = None;
		item.apply_entry(0, entry, &mut delegations, true, true);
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
