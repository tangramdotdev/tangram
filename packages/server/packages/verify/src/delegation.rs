use {
	super::{Component, Item},
	futures::{StreamExt as _, future::try_join_all, stream::FuturesUnordered},
	std::{collections::BTreeSet, time::Duration},
	tangram_client::{
		authorization::{
			Body, Permission, Subject,
			permission::{Set, object::Permission as Object, process::Permission as Process},
		},
		prelude::*,
	},
	tangram_index::prelude::*,
	tangram_server_core::{Session, verify::ProvenSync},
};

struct Delegation {
	expires_at: i64,
	limit: Set,
	permissions: Set,
	position: usize,
	principal: tg::Principal,
	resource: tg::Id,
	root: Option<tg::object::Id>,
	subject: Subject,
	sync: tg::sync::Id,
	target: tg::Id,
}

pub(super) async fn verify(
	session: &Session,
	items: &mut [Item],
	current_sync: Option<&tg::sync::Id>,
	search: bool,
) -> tg::Result<()> {
	// Separate the delegations before any unconditional index search.
	let groups = items
		.iter_mut()
		.enumerate()
		.map(|(position, item)| {
			let mut group = Vec::new();
			for token in std::mem::take(&mut item.tokens) {
				if !token.body.is_scoped() {
					item.tokens.push(token);
				} else if let Some(delegation) = Delegation::new(session, position, item, token) {
					group.push(delegation);
				}
			}
			group
		})
		.collect::<Vec<_>>();
	let all = groups.iter().flatten().collect::<Vec<_>>();
	if all.is_empty() {
		return Ok(());
	}

	// Resolve direct permissions before looking up the syncs.
	direct(session, items, &all).await?;
	let remaining = all
		.into_iter()
		.filter(|d| !items[d.position].proven())
		.collect::<Vec<_>>();
	if remaining.is_empty() {
		return Ok(());
	}
	let ids = remaining
		.iter()
		.map(|d| d.sync.clone())
		.collect::<BTreeSet<_>>()
		.into_iter()
		.collect::<Vec<_>>();
	let finished = session
		.server
		.index
		.try_get_syncs(&ids)
		.await?
		.into_iter()
		.zip(ids)
		.filter_map(|(entry, id)| entry.map(|_| id))
		.collect::<BTreeSet<_>>();
	let (indexed, live): (Vec<_>, Vec<_>) = remaining
		.into_iter()
		.partition(|d| finished.contains(&d.sync));
	if !indexed.is_empty() {
		// A sync may have finished between the two reads.
		direct(session, items, &indexed).await?;
		if search {
			search_index(session, items, &indexed).await?;
		}
	}

	// Race the alternatives for each item and drop the outstanding requests on success.
	if live.is_empty() {
		return Ok(());
	}
	try_join_all(
		items
			.iter_mut()
			.zip(&groups)
			.map(|(item, group)| verify_live(session, item, group, &finished, current_sync)),
	)
	.await?;

	// A root may have been indexed and cleaned before the request arrived.
	let retry = live
		.into_iter()
		.filter(|d| Some(&d.sync) != current_sync && !items[d.position].proven())
		.collect::<Vec<_>>();
	if !retry.is_empty() {
		direct(session, items, &retry).await?;
		if search {
			search_index(session, items, &retry).await?;
		}
	}
	Ok(())
}

impl Delegation {
	fn new(
		session: &Session,
		position: usize,
		item: &Item,
		token: tg::authorization::Token,
	) -> Option<Self> {
		let tg::Selector::Id(target) = &item.resource else {
			return None;
		};
		if item.proven() || !matches!(item.requested, Set::Object(_) | Set::Process(_)) {
			return None;
		}
		let body = &token.body;
		let limit = filter(item.requested, |permission| {
			if !permission.is_read_like() {
				return false;
			}
			if body.resource == *target {
				return body.authorizes(permission);
			}
			match permission {
				Permission::Object(_) => {
					body.authorizes(Permission::Object(Object::Subtree))
						|| [
							Process::NodeCommandObjects,
							Process::NodeErrorObjects,
							Process::NodeLogObjects,
							Process::NodeOutputObjects,
						]
						.into_iter()
						.any(|p| body.authorizes(Permission::Process(p)))
				},
				Permission::Process(p) => body.authorizes(Permission::Process(p.to_subtree())),
				_ => false,
			}
		});
		if limit.is_empty() && item.stored.contains(item.storage) {
			return None;
		}
		if !session
			.server
			.components
			.authorization
			.verify_token(session, &token)
		{
			return None;
		}
		let Body {
			expires_at,
			permissions,
			resource,
			root,
			subject,
			sync,
		} = token.body;
		let subject = subject?;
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
			sync: sync?,
			target: target.clone(),
		})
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
		let body = Body {
			expires_at,
			permissions,
			resource: self.target.clone(),
			root: None,
			subject: None,
			sync: None,
		};
		item.insert_body(&body);
		if !item.bodies.contains(&body) {
			item.bodies.push(body);
		}

		// Preserve the signed root when issuing tokens for the object's children.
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
		if let Some(entry) = item.syncs.iter_mut().find(|entry| {
			entry.root == root && entry.sync == self.sync && entry.subject == self.subject
		}) {
			entry.expires_at = entry.expires_at.max(expires_at);
		} else {
			item.syncs.push(ProvenSync {
				expires_at,
				root,
				subject: self.subject.clone(),
				sync: self.sync.clone(),
			});
		}
	}

	fn request(&self, item: &Item) -> Option<tg::sync::service::VerifyArg> {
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
		Some(tg::sync::service::VerifyArg {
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

async fn verify_live(
	session: &Session,
	item: &mut Item,
	group: &[Delegation],
	finished: &BTreeSet<tg::sync::Id>,
	current_sync: Option<&tg::sync::Id>,
) -> tg::Result<()> {
	if item.proven() {
		return Ok(());
	}
	let mut requests = FuturesUnordered::new();
	for d in group {
		if Some(&d.sync) == current_sync || finished.contains(&d.sync) {
			continue;
		}
		let Some(arg) = d.request(item) else {
			continue;
		};
		requests.push(async move {
			let clock = &session.server.clock;
			let seconds = d
				.expires_at
				.saturating_sub(clock.unix_timestamp())
				.saturating_add(1);
			let duration = Duration::from_secs(u64::try_from(seconds).unwrap_or_default());
			let request = session
				.server
				.components
				.sync
				.request_sync_verification(&d.sync, arg);
			(
				d,
				clock.timeout(duration, request).await.unwrap_or(Ok(None)),
			)
		});
	}
	while let Some((d, result)) = requests.next().await {
		let now = session.server.clock.unix_timestamp();
		if d.expires_at < now {
			continue;
		}
		let output = match result {
			Ok(Some(output)) => output,
			Ok(None) => continue,
			Err(error) => {
				item.error = Some(error);
				continue;
			},
		};
		let storage = match &output {
			tg::sync::service::Output::Object(object) => tg::storage::Set::Object(object.storage),
			tg::sync::service::Output::Process(process) => {
				tg::storage::Set::Process(process.storage)
			},
		};
		item.stored.insert(storage);
		for body in output.tokens() {
			if body.resource != d.target || body.is_scoped() {
				return Err(tg::error!(
					"received an unexpected authorization body from a sync"
				));
			}
			body.validate_at(now).map_err(|error| {
				tg::error!(!error, "received an invalid authorization body from a sync")
			})?;
			d.apply(item, &body.permissions, Some(body.expires_at), now);
		}
		if item.proven() {
			break;
		}
	}
	Ok(())
}

async fn direct(session: &Session, items: &mut [Item], group: &[&Delegation]) -> tg::Result<()> {
	// Only an exact token can name a signed root for the target.
	let mut lookups = Vec::new();
	let mut roots = Vec::new();
	for &d in group {
		if d.resource != d.target {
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
	if !lookups.is_empty() {
		let args = lookups
			.iter()
			.map(|(d, resource)| tangram_index::permission::get::Arg {
				resource: resource.clone(),
				subject: d.subject.clone(),
			})
			.collect::<Vec<_>>();
		let results = session.server.index.get_permissions(&args).await?;
		let now = session.server.clock.unix_timestamp();
		for ((d, resource), permissions) in lookups.into_iter().zip(results) {
			if resource != d.target && !permissions.contains(&Permission::Object(Object::Subtree)) {
				continue;
			}
			d.apply(&mut items[d.position], &permissions, None, now);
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

async fn search_index(
	session: &Session,
	items: &mut [Item],
	group: &[&Delegation],
) -> tg::Result<()> {
	let config = tangram_server_core::config::verification_search_config(
		&session.server.config.verification.permissions.final_,
	);
	// Prove the subject's permissions on the signed resource independently of the caller.
	let mut roots = Vec::new();
	let mut searches = Vec::new();
	for &d in group {
		if items[d.position].proven() {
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
		let arg = tangram_index::verify::Arg {
			requested,
			required: requested.empty_like(),
			resource: tg::Selector::Id(d.resource.clone()),
			subject: Some(d.subject.clone()),
			tokens: Vec::new(),
		};
		searches.push((d, arg));
	}
	let mut sources = Vec::new();
	if !searches.is_empty() {
		let (delegations, args): (Vec<_>, Vec<_>) = searches.into_iter().unzip();
		let outputs = session
			.server
			.index
			.verify_batch(&args, config, &tg::Principal::Anonymous)
			.await?;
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
		let body = Body {
			expires_at,
			permissions,
			resource: d.resource.clone(),
			root: None,
			subject: None,
			sync: None,
		};
		let arg = tangram_index::verify::Arg {
			requested: d.limit,
			required: d.limit.empty_like(),
			resource: items[d.position].resource.clone(),
			subject: None,
			tokens: vec![body],
		};
		args.push(arg);
		paths.push((d, expires_at));
	}
	if !args.is_empty() {
		let outputs = session
			.server
			.index
			.verify_batch(&args, config, &tg::Principal::Anonymous)
			.await?;
		let now = session.server.clock.unix_timestamp();
		for ((d, end), output) in paths.into_iter().zip(outputs) {
			let expiry = output.expires_at.map_or(end, |expiry| expiry.min(end));
			let permissions = output.permissions.iter().collect::<Vec<_>>();
			d.apply(&mut items[d.position], &permissions, Some(expiry), now);
		}
	}
	Component::read_storage(session, items).await?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn child_tokens_keep_the_original_root_and_the_shorter_expiration() {
		let (mut item, delegation) = example(true);
		let node = Permission::Object(Object::Node);
		delegation.apply(&mut item, &[node], None, 11);
		assert!(item.permissions().is_empty());
		assert!(item.syncs.is_empty());
		delegation.apply(&mut item, &[node], Some(5), 0);
		assert_eq!(item.permissions(), Set::from_permission(node));
		assert_eq!(item.syncs[0].expires_at, 5);
		assert_eq!(Some(&item.syncs[0].root), delegation.root.as_ref());
		delegation.apply(&mut item, &[node], Some(20), 0);
		assert_eq!(item.syncs.len(), 1);
		assert_eq!(item.syncs[0].expires_at, 10);
	}

	#[test]
	fn a_node_token_cannot_delegate_a_subtree() {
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
		let arg = tangram_server_core::verify::Arg {
			permissions: requested,
			resource: tg::Selector::Id(target.clone()),
			storage: tg::storage::Set::Object(tg::object::storage::Set::empty()),
			tokens: Vec::new(),
			trusted: None,
		};
		let item = Item::new(arg, None, None).unwrap();
		let delegation = Delegation {
			expires_at: 10,
			limit: permissions,
			permissions,
			position: 0,
			principal: principal.clone(),
			resource: target.clone(),
			root: Some(root),
			subject: principal.to_subject(),
			sync: tg::sync::Id::new(),
			target,
		};
		(item, delegation)
	}
}
