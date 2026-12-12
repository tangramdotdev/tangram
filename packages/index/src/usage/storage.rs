use {
	std::collections::BTreeMap,
	tangram_client::prelude::*,
	tg::authorization::permission::{Set, object, process},
};

pub mod put;

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub struct Entry {
	// Entries written before attribution tracking have no reliable start time.
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	attribution: Option<Attribution>,

	#[tangram_serialize(id = 2)]
	pub permissions: tg::authorization::permission::Set,

	// Cleanup recomputes this count; zero also marks an invalidated cache.
	#[tangram_serialize(id = 0)]
	pub reference_count: u64,

	#[tangram_serialize(id = 1)]
	pub touched_at: i64,
}

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
struct Attribution {
	// Use the first inherited attachment for cleanup until the account touches the entry directly.
	#[tangram_serialize(id = 3)]
	inherited: bool,

	#[tangram_serialize(id = 0)]
	partition: u64,

	// Group the permissions by the first attachment that supplied them.
	#[tangram_serialize(id = 1)]
	permissions: BTreeMap<i64, Set>,

	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	started_at: Option<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Adjustment {
	pub end: i64,
	pub partition: u64,
	pub start: i64,
}

#[must_use]
pub fn child_permissions(
	permissions: tg::authorization::permission::Set,
) -> tg::authorization::permission::Set {
	match permissions {
		Set::Object(permissions) => Set::Object(if permissions.contains(object::Set::SUBTREE) {
			object::Set::SUBTREE
		} else {
			object::Set::empty()
		}),
		Set::Process(permissions) => {
			let mut output = process::Set::empty();
			for permission in permissions.iter() {
				if permission == permission.to_subtree()
					&& permission != process::Permission::Parent
				{
					output.insert(process::Set::from_permission(permission));
				}
			}
			Set::Process(output)
		},
		_ => permissions,
	}
}

#[must_use]
pub fn object_permissions(
	permissions: tg::authorization::permission::Set,
	kind: crate::process::object::Kind,
) -> tg::authorization::permission::Set {
	let required = match kind {
		crate::process::object::Kind::Command => process::Permission::NodeCommandObjects,
		crate::process::object::Kind::Error => process::Permission::NodeErrorObjects,
		crate::process::object::Kind::Log => process::Permission::NodeLogObjects,
		crate::process::object::Kind::Output => process::Permission::NodeOutputObjects,
	};
	let permitted = permissions
		.iter()
		.any(|permission| permission.implies(tg::authorization::Permission::Process(required)));
	Set::Object(if permitted {
		object::Set::SUBTREE
	} else {
		object::Set::empty()
	})
}

#[must_use]
pub fn retained_permissions(stored: Set, retaining: Set) -> Set {
	let mut output = stored.empty_like();
	for stored in stored.iter() {
		for retaining in retaining.iter() {
			// Keep the narrower permission, including permissions implied by a subtree.
			if stored.implies(retaining) {
				output.insert(retaining.into());
			} else if retaining.implies(stored) {
				output.insert(stored.into());
			}
		}
	}
	output
}

impl Entry {
	#[must_use]
	pub fn new(permissions: Set, touched_at: i64, partition: u64, inherited: bool) -> Self {
		let started_at = stores_node(permissions).then_some(touched_at);
		let attribution = Attribution {
			inherited,
			partition,
			permissions: BTreeMap::from([(touched_at, permissions)]),
			started_at,
		};
		Self {
			attribution: Some(attribution),
			permissions,
			reference_count: 0,
			touched_at,
		}
	}

	/// Merge a grant and report whether to propagate it and which earlier hours to charge.
	#[must_use]
	pub fn merge(
		&mut self,
		permissions: Set,
		at: i64,
		partition: u64,
	) -> (bool, Option<Adjustment>) {
		let previous = self.permissions;
		self.permissions.insert(permissions);
		let Some(attribution) = &mut self.attribution else {
			return (previous != self.permissions, None);
		};

		if attribution.inherited {
			self.touched_at = self.touched_at.min(at);
		}

		// Move only the incoming permissions earlier, so a node grant cannot backdate a later subtree grant.
		let mut earlier = permissions;
		for (_, granted) in attribution.permissions.range(..=at) {
			earlier.remove(*granted);
		}
		if earlier.is_empty() {
			return (false, None);
		}
		for granted in attribution.permissions.values_mut() {
			granted.remove(earlier);
		}
		attribution
			.permissions
			.retain(|_, granted| !granted.is_empty());
		attribution
			.permissions
			.entry(at)
			.and_modify(|granted| granted.insert(earlier))
			.or_insert(earlier);

		// Charge the missing interval once, independently of later touches.
		if !stores_node(earlier) {
			return (true, None);
		}
		let Some(end) = attribution.started_at else {
			attribution.started_at = Some(at);
			attribution.partition = partition;
			return (true, None);
		};
		if at >= end {
			return (true, None);
		}
		attribution.started_at = Some(at);
		let adjustment = Adjustment {
			end,
			partition: attribution.partition,
			start: at,
		};
		(
			true,
			(at.div_euclid(3600) != end.div_euclid(3600)).then_some(adjustment),
		)
	}

	/// Restrict propagation to permissions held at the time of the attachment.
	#[must_use]
	pub fn permissions_at(&self, at: i64) -> Set {
		let Some(attribution) = &self.attribution else {
			return self.permissions;
		};
		let mut permissions = self.permissions.empty_like();
		for (_, granted) in attribution.permissions.range(..=at) {
			permissions.insert(*granted);
		}
		permissions
	}

	pub fn retain(&mut self, permissions: Set) {
		self.permissions = permissions;
		if let Some(attribution) = &mut self.attribution {
			if !stores_node(permissions) {
				attribution.started_at = None;
			}
			for granted in attribution.permissions.values_mut() {
				*granted = retained_permissions(*granted, permissions);
			}
			attribution
				.permissions
				.retain(|_, granted| !granted.is_empty());
		}
	}

	#[must_use]
	pub fn stores_node(&self) -> bool {
		stores_node(self.permissions)
	}

	/// Keep the most recent direct touch independent of the order of inherited attachments.
	#[must_use]
	pub fn touch(&mut self, at: i64) -> bool {
		if let Some(attribution) = &mut self.attribution
			&& attribution.inherited
		{
			attribution.inherited = false;
		} else if at <= self.touched_at {
			return false;
		}
		self.touched_at = at;
		true
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the storage entry"))
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the storage entry"))
	}
}

fn stores_node(permissions: Set) -> bool {
	let required = match permissions {
		tg::authorization::permission::Set::Object(_) => tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		),
		tg::authorization::permission::Set::Process(_) => tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		),
		_ => return false,
	};
	permissions
		.iter()
		.any(|permission| permission.implies(required))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn an_earlier_node_grant_does_not_backdate_a_subtree() {
		let node = Set::Object(object::Set::NODE);
		let subtree = Set::Object(object::Set::SUBTREE);
		let mut entry = Entry::new(subtree, 3600, 2, false);
		assert!(entry.touch(7200));
		let adjustment = Adjustment {
			end: 3600,
			partition: 2,
			start: 0,
		};
		assert_eq!(entry.merge(node, 0, 1), (true, Some(adjustment)));
		assert_eq!(entry.touched_at, 7200);
		assert!(child_permissions(entry.permissions_at(0)).is_empty());
		assert_eq!(child_permissions(entry.permissions_at(3600)), subtree);
		let mut entry = Entry::deserialize(&entry.serialize().unwrap()).unwrap();
		assert_eq!(entry.merge(node, 0, 1), (false, None));
		assert_eq!(entry.merge(subtree, 0, 1), (true, None));
		assert_eq!(child_permissions(entry.permissions_at(0)), subtree);
		entry.retain(node);
		assert!(child_permissions(entry.permissions_at(3600)).is_empty());
		assert_eq!(entry.merge(subtree, 7200, 1), (true, None));
		assert!(child_permissions(entry.permissions_at(3600)).is_empty());
	}

	#[test]
	fn legacy_storage_does_not_infer_a_charge_from_a_touch() {
		let permissions = Set::Object(object::Set::SUBTREE);
		let entry = Entry {
			attribution: None,
			permissions,
			reference_count: 0,
			touched_at: 7200,
		};
		let mut entry = Entry::deserialize(&entry.serialize().unwrap()).unwrap();
		assert_eq!(entry.merge(permissions, 0, 1), (false, None));
		assert_eq!(entry.permissions_at(0), permissions);
	}

	#[test]
	fn retained_permissions_preserve_only_shared_access() {
		let objects = [object::Permission::Node, object::Permission::Subtree];
		let processes = process::Set::all().iter().collect::<Vec<_>>();
		let mut cases = objects
			.into_iter()
			.map(|permission| Set::Object(object::Set::from_permission(permission)))
			.collect::<Vec<_>>();
		cases.push(Set::Object(object::Set::empty()));
		cases.extend(
			processes
				.iter()
				.map(|permission| Set::Process(process::Set::from_permission(*permission))),
		);
		cases.push(Set::Process(process::Set::empty()));
		cases.push(Set::Process(process::Set::all()));
		cases.push(Set::Process(
			vec![
				process::Permission::NodeLogObjects,
				process::Permission::SubtreeOutputObjects,
			]
			.into(),
		));
		cases.push(Set::Process(
			vec![
				process::Permission::SubtreeLogObjects,
				process::Permission::NodeOutputObjects,
			]
			.into(),
		));
		let permissions = objects
			.into_iter()
			.map(tg::authorization::Permission::Object)
			.chain(
				processes
					.into_iter()
					.map(tg::authorization::Permission::Process),
			)
			.collect::<Vec<_>>();
		for stored in &cases {
			for retaining in &cases {
				if stored.kind() != retaining.kind() {
					continue;
				}
				let retained = retained_permissions(*stored, *retaining);
				for permission in &permissions {
					let permitted =
						|set: Set| set.iter().any(|granted| granted.implies(*permission));
					assert_eq!(
						permitted(retained),
						permitted(*stored) && permitted(*retaining),
						"stored: {stored:?}, retaining: {retaining:?}, permission: {permission:?}"
					);
				}
			}
		}
	}
}
