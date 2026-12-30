use {
	crate::{
		Item, batch,
		cache::{Lookup, cached_expiration},
		delegation::Delegation,
	},
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::Range,
	},
	tangram_client::{
		authorization::{
			Permission, Subject,
			permission::{Set, object::Permission as Object},
		},
		id::Kind,
		prelude::*,
	},
	tangram_index::{
		Index as _,
		verify::facts::{Output, Request},
	},
};

#[derive(Default)]
struct Candidates {
	indices: BTreeMap<tg::Id, usize>,
	nodes: Vec<(tg::Id, Set)>,
	proofs: Vec<Candidate>,
}

struct Candidate {
	index: usize,
	indexed: bool,
	permission: Permission,
	position: usize,
	target: Permission,
}

impl Lookup<'_> {
	/// Recover the permissions on each tagged root before checking the remaining path.
	pub(super) async fn cache_tag_ancestors(&self, items: &mut [Item]) -> tg::Result<()> {
		// Group cold roots by principal and tag, counting the tag against the hint limit.
		let server = &self.session.server;
		let limit = server.config.verification.permissions.max_ancestor_hints;
		let now = server.clock.unix_timestamp();
		let mut groups = BTreeMap::<_, BTreeMap<_, BTreeSet<_>>>::new();
		for item in items {
			let (tg::Selector::Id(resource), [tag, path @ ..]) =
				(&item.resource, item.ancestors.as_slice())
			else {
				continue;
			};
			if tag.kind() != Kind::Tag
				|| item.ancestors.len() > limit
				|| item.missing_permissions().is_empty()
			{
				continue;
			}
			let root = path.first().unwrap_or(resource);
			if !root.kind().is_object() && root.kind() != Kind::Process {
				continue;
			}
			let id = tg::tag::Id::try_from(tag.clone())?;
			let key = tangram_cache::permission::Key {
				principal: item.principal.clone(),
				resource: root.clone(),
			};
			let entries = self.component.cache.get(&key, now);
			let warm = if path.is_empty() {
				item.requested
					.iter()
					.all(|permission| cached_expiration(&entries, permission, now).is_some())
			} else {
				root.kind().is_object()
					&& cached_expiration(&entries, Permission::Object(Object::Subtree), now)
						.is_some()
			};
			// A cold tag read can start a search and capture its target.
			if !warm && (self.resolve_principals || self.searches.is_some()) {
				groups
					.entry(item.principal.clone())
					.or_default()
					.entry(id)
					.or_default()
					.insert(root.clone());
			}
			item.ancestors.remove(0);
		}

		// Reuse the tag read's authorization, capture and version checks for matching targets.
		for (principal, roots) in groups {
			let ids = roots.keys().cloned().collect::<Vec<_>>();
			let tags = server.index.try_get_tags(&ids).await?;
			let mut targets = Vec::new();
			for ((id, roots), tag) in roots.into_iter().zip(tags) {
				let Some(tag) = tag else { continue };
				let root = match &tag.target {
					tg::Either::Left(id) => tg::Id::from(id.clone()),
					tg::Either::Right(id) => tg::Id::from(id.clone()),
				};
				if roots.contains(&root) {
					let target = tangram_server_core::tag::Target {
						id,
						value: tag.target,
						version: tag.version,
					};
					targets.push(target);
				}
			}
			let mut session = self.session.clone();
			session.context.principal = principal;
			server
				.components
				.tag
				.read_indexed_tag_targets(&session, &mut targets)
				.await?;
		}

		Ok(())
	}

	pub(super) async fn verify_ancestors(
		&self,
		items: &mut [Item],
		subject: Option<&Subject>,
		delegations: &mut Vec<Delegation>,
	) -> tg::Result<()> {
		// Read the edges of all eligible paths together.
		let server = &self.session.server;
		let limit = server.config.verification.permissions.max_ancestor_hints;
		let mut paths = Vec::new();
		let mut requests = Vec::new();
		for (position, item) in items.iter().enumerate() {
			let start = requests.len();
			if let Some(path) = item.append_ancestor_edges(limit, &mut requests) {
				paths.push((position, path));
			} else {
				requests.truncate(start);
			}
		}
		if requests.is_empty() {
			return Ok(());
		}
		let edges = server.index.read_verification_facts(requests).await?;

		// Walk each path backwards, retaining the target permission proved by each ancestor.
		let mut groups = BTreeMap::new();
		for (position, path) in paths {
			let item = &items[position];
			let group = groups.entry(item.principal.clone()).or_default();
			item.append_candidates(position, &path, &edges, self.resolve_syncs, group);
		}

		// Check the cached grants and live syncs for each principal.
		for (principal, group) in groups {
			let nodes = group
				.nodes
				.iter()
				.map(|(resource, permissions)| (resource, permissions.iter(), subject));
			let mut entries = self.read_entries(&principal, nodes).await;
			let mut unresolved = std::iter::zip(&group.nodes, &mut entries)
				.map(|((resource, _), entries)| (resource, entries))
				.collect::<Vec<_>>();
			self.resolve_conditions(&mut unresolved).await;
			let now = server.clock.unix_timestamp();
			for &Candidate {
				index,
				indexed,
				permission,
				position,
				target,
			} in &group.proofs
			{
				let resource = &group.nodes[index].0;
				let entries = &entries[index];
				let item = &mut items[position];
				if indexed && let Some(expires_at) = cached_expiration(entries, permission, now) {
					item.insert_permissions(&[target], Some(expires_at));
					continue;
				}

				if !matches!(permission, Permission::Object(_)) {
					continue;
				}
				for entry in entries {
					if entry.expires_at <= now || !entry.authorizes(permission) {
						continue;
					}
					let mut entry = entry.clone();
					let Some(condition) = &mut entry.condition else {
						continue;
					};

					// Use the indexed path just as if each intermediate object had been read.
					if indexed {
						let ancestor = tg::object::Id::try_from(resource.clone())?;
						if !self.resolve_principals
							&& condition.sync.is_none()
							&& matches!(item.principal, tg::Principal::Process(_))
						{
							// The process may only have an entry on the supplied ancestor.
							// Keep that lookup possible without copying the next process in the chain.
							condition.subject = item.principal.to_subject();
							condition.root = Some(ancestor);
						} else {
							condition.root.get_or_insert(ancestor);
						}
						item.apply_entry(
							position,
							entry,
							delegations,
							self.resolve_principals,
							self.resolve_syncs,
						);
					} else if condition.sync.is_some()
						&& let Some(delegation) =
							Delegation::from_entry(position, item, resource.clone(), entry)
					{
						// Ask the sync to establish the missing path as well.
						delegations.push(delegation);
					}
				}
			}

			// Verify the remaining indexed paths with the same search policy as the target.
			if self.searches.is_some() {
				self.verify_uncached_ancestors(items, subject, &principal, &group)
					.await?;
			}
		}

		Ok(())
	}

	async fn verify_uncached_ancestors(
		&self,
		items: &mut [Item],
		subject: Option<&Subject>,
		principal: &tg::Principal,
		group: &Candidates,
	) -> tg::Result<()> {
		// Collect only the permissions that can still prove a target.
		let mut checks = BTreeMap::new();
		for proof in &group.proofs {
			if proof.indexed && !items[proof.position].permissions().contains(proof.target) {
				checks
					.entry(proof.index)
					.or_insert_with(|| group.nodes[proof.index].1.empty_like())
					.insert(proof.permission.into());
			}
		}
		if checks.is_empty() {
			return Ok(());
		}

		// Start each check without hints so that verification cannot follow the same path recursively.
		let subject = subject.cloned().unwrap_or_else(|| principal.to_subject());
		let args = checks
			.iter()
			.map(|(&index, &permissions)| {
				let mut arg = tangram_server_core::verify::Arg::new(group.nodes[index].0.clone())
					.required(permissions)
					.current_sync(self.current_sync)
					.resolve_principals(self.resolve_principals)
					.resolve_syncs(self.resolve_syncs)
					.ignore_sync_errors(true);
				arg.searches = self.search_overrides.cloned();
				(subject.clone(), arg)
			})
			.collect();
		let outputs = self
			.session
			.server
			.components
			.verify
			.verify_batch(self.session, args)
			.await?;
		let outputs = checks.into_keys().zip(outputs).collect::<BTreeMap<_, _>>();

		// Apply only the permission proved by each indexed path.
		for proof in &group.proofs {
			if proof.indexed
				&& let Some(output) = outputs.get(&proof.index)
				&& output.permissions.contains(proof.permission)
			{
				items[proof.position].insert_permissions(&[proof.target], output.expires_at);
			}
		}

		Ok(())
	}
}

impl Candidates {
	fn insert(
		&mut self,
		resource: &tg::Id,
		permissions: Set,
		position: usize,
		target: Permission,
		indexed: bool,
	) {
		// Read each ancestor once and retain every proof that depends on it.
		let index = *self.indices.entry(resource.clone()).or_insert_with(|| {
			self.nodes.push((resource.clone(), permissions));
			self.nodes.len() - 1
		});
		self.nodes[index].1.insert(permissions);
		for permission in permissions.iter() {
			self.proofs.push(Candidate {
				index,
				indexed,
				permission,
				position,
				target,
			});
		}
	}
}

impl Item {
	fn append_ancestor_edges(
		&self,
		limit: usize,
		requests: &mut Vec<Request>,
	) -> Option<Vec<Range<usize>>> {
		let tg::Selector::Id(target) = &self.resource else {
			return None;
		};
		if self.ancestors.is_empty()
			|| self.ancestors.len() > limit
			|| self.missing_permissions().is_empty()
			|| tg::authorization::ResourceKind::from_id_kind(target.kind())
				!= Some(self.required.kind())
		{
			return None;
		}
		let mut seen = BTreeSet::from([target]);
		let mut edges = Vec::new();

		let children = self.ancestors.iter().skip(1).chain([target]);
		for (parent, child) in self.ancestors.iter().zip(children) {
			if tg::authorization::ResourceKind::from_id_kind(parent.kind()).is_none()
				|| !seen.insert(parent)
			{
				return None;
			}
			let start = requests.len();
			append_edge(parent, child, requests)?;
			edges.push(start..requests.len());
		}

		Some(edges)
	}

	fn append_candidates(
		&self,
		position: usize,
		path: &[Range<usize>],
		edges: &[Output],
		resolve_syncs: bool,
		candidates: &mut Candidates,
	) {
		let mut missing = self.requested;
		missing.remove(self.permissions());
		// Every object child inherits the subtree permission, even when only a node read is required.
		if matches!(missing, Set::Object(_))
			&& path
				.last()
				.is_some_and(|range| matches!(&edges[range.clone()], [Output::Bool(_)]))
		{
			missing = Permission::Object(Object::Subtree).into();
		}
		for target in missing.iter() {
			let mut permissions = Set::from(target);
			let mut indexed = true;
			for (parent, range) in self.ancestors.iter().zip(path).rev() {
				let facts = &edges[range.clone()];

				// Only a live object sync can establish an unindexed object edge.
				if matches!(facts, [Output::Bool(false)]) && resolve_syncs {
					indexed = false;
					permissions = Permission::Object(Object::Subtree).into();
				} else {
					if !indexed && !matches!(facts, [Output::Bool(true)]) {
						break;
					}
					permissions = parent_permissions(parent, permissions, facts);
				}
				if permissions.is_empty() {
					break;
				}
				candidates.insert(parent, permissions, position, target, indexed);
			}
		}
	}
}

fn append_edge(parent: &tg::Id, child: &tg::Id, requests: &mut Vec<Request>) -> Option<()> {
	let request = match child.kind() {
		Kind::Group => Request::Group {
			group: child.clone().try_into().ok()?,
		},
		Kind::Process => {
			let process = tg::process::Id::try_from(child.clone()).ok()?;
			if let Ok(parent) = tg::process::Id::try_from(parent.clone()) {
				requests.push(Request::ProcessChild {
					parent,
					child: process.clone(),
				});
			}
			Request::Process { process }
		},
		Kind::Sandbox => Request::SandboxPrincipals {
			sandbox: child.clone().try_into().ok()?,
		},
		Kind::Secret => Request::Secret {
			secret: child.clone().try_into().ok()?,
		},
		Kind::Tag => Request::Tag {
			tag: child.clone().try_into().ok()?,
		},
		_ => {
			let object = tg::object::Id::try_from(child.clone()).ok()?;
			if let Ok(process) = tg::process::Id::try_from(parent.clone()) {
				requests.push(Request::ProcessObject {
					object: object.clone(),
					process: process.clone(),
				});
				for permission in [Object::Node, Object::Subtree] {
					requests.push(Request::ProcessObjectPermission {
						object: object.clone(),
						process: process.clone(),
						permission,
					});
				}
				return Some(());
			}
			Request::ObjectChild {
				child: object,
				parent: parent.clone().try_into().ok()?,
			}
		},
	};
	requests.push(request);
	Some(())
}

// Translate the required child permission through an indexed relationship.
fn parent_permissions(parent: &tg::Id, required: Set, facts: &[Output]) -> Set {
	let Some(kind) = tg::authorization::ResourceKind::from_id_kind(parent.kind()) else {
		return required.empty_like();
	};
	let mut permissions = Set::empty_for_kind(kind);
	for permission in required.iter() {
		match (permission, facts) {
			(Permission::Object(_), [Output::Bool(true)]) => {
				permissions.insert(Permission::Object(Object::Subtree).into());
			},
			(
				Permission::Object(required),
				[
					Output::ProcessObjectKinds(kinds),
					Output::Bool(node),
					Output::Bool(subtree),
				],
			) if *subtree || (*node && required == Object::Node) => {
				for kind in kinds {
					permissions.insert(
						Permission::Process(batch::process_object_permission(*kind)).into(),
					);
				}
			},
			(Permission::Process(required), [prefix @ .., Output::Process(process)]) => {
				if matches!(prefix, [Output::Bool(true)]) {
					permissions.insert(Permission::Process(required.to_subtree()).into());
				}
				if let Some(process) = process {
					add_principal(
						parent,
						permission,
						&process.creator,
						&process.owner,
						&mut permissions,
					);
				}
			},
			(Permission::Sandbox(_), [Output::SandboxPrincipals(Some((creator, owner)))]) => {
				add_principal(parent, permission, creator, owner, &mut permissions);
			},
			_ => {
				let actual = match facts {
					[Output::Group(Some(group))] => group.parent.as_ref(),
					[Output::Secret(Some(secret))] => secret.parent.as_ref(),
					[Output::Tag(Some(tag))] => tag.parent.as_ref(),
					_ => None,
				};
				if actual == Some(parent)
					&& let Ok(permission) = batch::permission_for_named_parent(parent, permission)
				{
					permissions.insert(permission.into());
				}
			},
		}
	}
	permissions
}

fn add_principal(
	parent: &tg::Id,
	permission: Permission,
	creator: &tg::Principal,
	owner: &tg::Principal,
	permissions: &mut Set,
) {
	if [creator, owner]
		.iter()
		.any(|principal| principal.to_id().as_ref() == Some(parent))
		&& let Ok(permission) = batch::permission_for_principal(parent, permission)
	{
		permissions.insert(permission.into());
	}
}

#[cfg(test)]
mod tests {
	use {super::*, tangram_server_core::verify::Arg};

	#[test]
	fn process_permissions_share_an_ancestor_lookup() {
		use tangram_client::authorization::permission::process::Permission as Process;

		let parent = tg::Id::from(tg::process::Id::new());
		let node = Permission::Process(Process::Subtree);
		let output = Permission::Process(Process::SubtreeOutputObjects);
		let mut candidates = Candidates::default();
		for (position, permission) in [node, output, node].into_iter().enumerate() {
			candidates.insert(&parent, permission.into(), position, permission, true);
		}

		assert_eq!(candidates.nodes.len(), 1);
		assert!(candidates.nodes[0].1.contains(node));
		assert!(candidates.nodes[0].1.contains(output));
		assert_eq!(candidates.proofs.len(), 3);
		for (position, proof) in candidates.proofs.iter().enumerate() {
			assert_eq!(proof.index, 0);
			assert_eq!(proof.position, position);
		}
	}

	#[test]
	fn hints_are_root_first_and_overlong_paths_are_ignored() {
		let root = tg::object::Id::from(tg::blob::Id::new(b"root"));
		let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
		let target = tg::object::Id::from(tg::blob::Id::new(b"target"));
		let arg = Arg::object_read(tg::Id::from(target.clone()))
			.ancestors(vec![root.clone().into(), parent.clone().into()])
			.search(false);
		let item = Item::new(arg, tg::Principal::Anonymous).unwrap();
		let mut requests = Vec::new();
		assert!(item.append_ancestor_edges(1, &mut requests).is_none());
		assert_eq!(requests, []);
		item.append_ancestor_edges(2, &mut requests).unwrap();
		assert_eq!(
			requests,
			vec![
				Request::ObjectChild {
					child: parent.clone(),
					parent: root
				},
				Request::ObjectChild {
					child: target,
					parent
				}
			]
		);
	}

	#[test]
	fn process_object_paths_require_the_relationship_and_permission() {
		use {
			tangram_client::authorization::permission::process::Permission as Process,
			tangram_index::process::object::Kind,
		};
		let parent = tg::Id::from(tg::process::Id::new());
		let object = tg::Id::from(tg::file::Id::new(b"output"));
		let mut requests = Vec::new();
		append_edge(&parent, &object, &mut requests).unwrap();
		assert!(matches!(
			requests.as_slice(),
			[
				Request::ProcessObject { .. },
				Request::ProcessObjectPermission {
					permission: Object::Node,
					..
				},
				Request::ProcessObjectPermission {
					permission: Object::Subtree,
					..
				}
			]
		));
		let node = Permission::Object(Object::Node).into();
		let subtree = Permission::Object(Object::Subtree).into();
		let mut facts = [
			Output::ProcessObjectKinds(vec![Kind::Output]),
			Output::Bool(false),
			Output::Bool(false),
		];
		assert!(parent_permissions(&parent, node, &facts).is_empty());
		facts[1] = Output::Bool(true);
		assert!(parent_permissions(&parent, subtree, &facts).is_empty());
		let permissions = parent_permissions(&parent, node, &facts);
		assert_eq!(
			permissions,
			Permission::Process(Process::NodeOutputObjects).into()
		);
		facts[2] = Output::Bool(true);
		assert_eq!(parent_permissions(&parent, subtree, &facts), permissions);
		facts[0] = Output::ProcessObjectKinds(Vec::new());
		assert!(parent_permissions(&parent, node, &facts).is_empty());

		let root = tg::Id::from(tg::process::Id::new());
		let facts = [Output::Bool(true), Output::Process(None)];
		assert_eq!(
			parent_permissions(&root, permissions, &facts),
			Permission::Process(Process::SubtreeOutputObjects).into()
		);
	}

	#[test]
	fn sandbox_principals_require_the_corresponding_permission() {
		use tangram_client::authorization::permission::{
			organization::Permission as Organization, sandbox::Permission as Sandbox,
			user::Permission as User,
		};
		let creator = tg::user::Id::new();
		let owner = tg::organization::Id::new();
		let facts = [Output::SandboxPrincipals(Some((
			tg::Principal::User(creator.clone()),
			tg::Principal::Organization(owner.clone()),
		)))];
		let node = Permission::Sandbox(Sandbox::Node).into();
		let parent = Permission::Sandbox(Sandbox::Parent).into();
		let owner = tg::Id::from(owner);
		assert_eq!(
			parent_permissions(&owner, node, &facts),
			Permission::Organization(Organization::Read).into()
		);
		assert_eq!(
			parent_permissions(&owner, parent, &facts),
			Permission::Organization(Organization::Write).into()
		);
		assert_eq!(
			parent_permissions(&creator.into(), node, &facts),
			Permission::User(User::Write).into()
		);
		assert!(parent_permissions(&tg::user::Id::new().into(), node, &facts).is_empty());
	}
}
