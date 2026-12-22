use {
	crate::{
		Item,
		cache::{Lookup, cached_expiration},
		delegation::Delegation,
	},
	std::collections::BTreeMap,
	tangram_client::{
		authorization::{Permission, Subject, permission::object::Permission as Object},
		prelude::*,
	},
	tangram_index::{
		Index as _,
		verify::facts::{Output, Request},
	},
};

impl Lookup<'_> {
	pub(super) async fn verify_ancestors(
		&self,
		items: &mut [Item],
		subject: Option<&Subject>,
		delegations: &mut Vec<Delegation>,
	) -> tg::Result<()> {
		// Read the edges of all eligible paths together.
		let server = &self.session.server;
		let limit = server.config.verification.permissions.max_ancestors;
		let mut paths = Vec::new();
		let mut requests = Vec::new();
		for (position, item) in items.iter().enumerate() {
			let start = requests.len();
			item.append_ancestor_edges(limit, &mut requests);
			if requests.len() > start {
				paths.push((position, start..requests.len()));
			}
		}
		if requests.is_empty() {
			return Ok(());
		}
		let edges = server.index.read_verification_facts(requests).await?;

		// A live sync can establish the path before the index records it.
		let mut groups = BTreeMap::new();
		for (position, range) in paths {
			let mut indexed = true;
			let item = &items[position];
			let group = groups
				.entry(item.principal.clone())
				.or_insert_with(Vec::new);
			for (ancestor, edge) in item.ancestors.iter().zip(&edges[range]).rev() {
				indexed &= matches!(edge, Output::Bool(true));
				if !indexed && !self.syncs {
					break;
				}
				let key = (
					tg::Id::from(ancestor.clone()),
					Permission::Object(Object::Subtree),
					subject.cloned(),
				);
				group.push((position, indexed, key));
			}
		}
		for (principal, group) in groups {
			let nodes = group.iter().map(|(_, _, key)| key).collect::<Vec<_>>();
			let entries = self.read_entries(&principal, &nodes).await;
			let now = server.clock.unix_timestamp();
			for ((position, indexed, (resource, permission, _)), entries) in
				group.into_iter().zip(entries)
			{
				let item = &mut items[position];
				if indexed && let Some(expires_at) = cached_expiration(&entries, permission, now) {
					item.insert_permissions(&[permission], Some(expires_at));
					continue;
				}

				for mut entry in entries {
					if entry.expires_at <= now
						|| !entry.permissions.iter().any(|p| p.implies(permission))
					{
						continue;
					}
					let Some(sync) = &mut entry.sync else {
						continue;
					};

					// Use the indexed path just as if each intermediate object had been read.
					if indexed {
						sync.root
							.get_or_insert(tg::object::Id::try_from(resource.clone())?);
						item.apply_entry(position, entry, delegations, self.syncs);
					} else if let Some(delegation) =
						Delegation::from_grant(position, item, entry.into_grant(resource.clone()))
					{
						// Ask the sync to establish the missing path as well.
						delegations.push(delegation);
					}
				}
			}
		}

		Ok(())
	}
}

impl Item {
	fn append_ancestor_edges(&self, limit: usize, requests: &mut Vec<Request>) {
		if self.ancestors.is_empty()
			|| self.ancestors.len() > limit
			|| self.missing_permissions().is_empty()
			|| !matches!(self.required, tg::authorization::permission::Set::Object(_))
		{
			return;
		}
		let tg::Selector::Id(resource) = &self.resource else {
			return;
		};
		let Ok(target) = tg::object::Id::try_from(resource.clone()) else {
			return;
		};
		if self.ancestors.contains(&target) {
			return;
		}
		let children = self.ancestors.iter().skip(1).chain([&target]);
		for (parent, child) in self.ancestors.iter().zip(children) {
			requests.push(Request::ObjectChild {
				child: child.clone(),
				parent: parent.clone(),
			});
		}
	}
}

#[cfg(test)]
mod tests {
	use {super::*, tangram_server_core::verify::Arg};

	#[test]
	fn hints_are_root_first_and_overlong_paths_are_ignored() {
		let root = tg::object::Id::from(tg::blob::Id::new(b"root"));
		let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
		let target = tg::object::Id::from(tg::blob::Id::new(b"target"));
		let arg = Arg::object_read(tg::Id::from(target.clone()))
			.ancestors(vec![root.clone(), parent.clone()])
			.search(false);
		let item = Item::new(arg, tg::Principal::Anonymous).unwrap();
		let mut requests = Vec::new();
		item.append_ancestor_edges(1, &mut requests);
		assert_eq!(requests, []);
		item.append_ancestor_edges(2, &mut requests);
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
}
