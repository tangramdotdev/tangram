use {super::storage::Set, std::collections::BTreeSet, tangram_client::prelude::*};

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	/// The account for which to put a storage entry for the object, after the object is put.
	#[tangram_serialize(default, id = 8, skip_serializing_if = "Option::is_none")]
	pub account: Option<crate::usage::Account>,

	/// Whether the producer guarantees that the object's cache put completed before this write was enqueued or written, so that the indexer can apply the write without checking the cache. False means that the put may still be in flight. The index does not store it.
	#[tangram_serialize(default, id = 10, skip_serializing_if = "std::ops::Not::not")]
	pub cached: bool,

	#[tangram_serialize(id = 0)]
	pub checkout: Option<tg::artifact::Id>,

	#[tangram_serialize(id = 1)]
	pub children: BTreeSet<tg::object::Id>,

	#[tangram_serialize(id = 2)]
	pub id: tg::object::Id,

	#[tangram_serialize(id = 3)]
	pub metadata: tg::object::Metadata,

	/// The permissions on the object that the put grants, which the index puts after the object, even if the object was already indexed, so that the object and its permissions apply together and permissions merge as a union.
	#[tangram_serialize(default, id = 9, skip_serializing_if = "Vec::is_empty")]
	pub permissions: Vec<crate::permission::put::Arg>,

	#[tangram_serialize(id = 7)]
	pub put: [u8; 16],

	#[tangram_serialize(id = 4)]
	pub storage: Set,

	#[tangram_serialize(id = 5)]
	pub time_to_touch: std::time::Duration,

	#[tangram_serialize(id = 6)]
	pub touched_at: i64,
}

/// Move each permission on an object that a put in the slice puts into the first such put, and return the permissions on the other resources.
#[must_use]
pub fn bundle_permissions(
	puts: &mut [Arg],
	permissions: Vec<crate::permission::put::Arg>,
) -> Vec<crate::permission::put::Arg> {
	let positions = puts
		.iter()
		.enumerate()
		.rev()
		.map(|(position, put)| (tg::Id::from(put.id.clone()), position))
		.collect::<std::collections::HashMap<_, _>>();
	let mut others = Vec::new();
	for permission in permissions {
		match positions.get(&permission.resource) {
			Some(position) => puts[*position].permissions.push(permission),
			None => others.push(permission),
		}
	}
	others
}

impl Arg {
	#[must_use]
	pub fn complete(&self) -> bool {
		self.metadata.subtree.complete()
	}

	pub fn validate(&self) -> tg::Result<()> {
		let id = tg::Id::from(self.id.clone());
		if self
			.permissions
			.iter()
			.any(|permission| permission.resource != id)
		{
			return Err(tg::error!(
				object = %self.id,
				"an object put's permissions must be on the object"
			));
		}
		if !self.cached && self.storage.contains(Set::SUBTREE) {
			return Err(tg::error!(
				object = %self.id,
				"an uncached object put must not claim a stored subtree"
			));
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use {super::Arg, std::collections::BTreeSet, tangram_client::prelude::*};

	fn arg(cached: bool) -> Arg {
		arg_with_storage(cached, super::Set::NODE)
	}

	fn arg_with_storage(cached: bool, storage: super::Set) -> Arg {
		Arg {
			account: None,
			cached,
			checkout: None,
			children: BTreeSet::new(),
			id: tg::blob::Id::new(b"blob").into(),
			metadata: tg::object::Metadata::default(),
			permissions: Vec::new(),
			put: [1; 16],
			storage,
			time_to_touch: std::time::Duration::ZERO,
			touched_at: 0,
		}
	}

	#[test]
	fn cached_round_trips_and_defaults_to_false() {
		// A cached write keeps its flag through serialization.
		let bytes = tangram_serialize::to_vec(&arg(true)).unwrap();
		let decoded = tangram_serialize::from_slice::<Arg>(&bytes).unwrap();
		assert!(decoded.cached);

		// A write that does not say that its object is cached omits the field and decodes as not cached.
		let bytes_uncached = tangram_serialize::to_vec(&arg(false)).unwrap();
		assert!(bytes_uncached.len() < bytes.len());
		let decoded = tangram_serialize::from_slice::<Arg>(&bytes_uncached).unwrap();
		assert!(!decoded.cached);
	}

	#[test]
	fn an_uncached_put_may_claim_only_its_node() {
		let subtree = super::Set::NODE | super::Set::SUBTREE;
		assert!(arg_with_storage(false, subtree).validate().is_err());
		assert!(arg_with_storage(false, super::Set::NODE).validate().is_ok());
		assert!(arg_with_storage(true, subtree).validate().is_ok());
	}
}
