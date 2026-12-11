use {super::storage::Set, std::collections::BTreeSet, tangram_client::prelude::*};

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	/// The account for which to put a storage entry for the object, after the object is put.
	#[tangram_serialize(default, id = 8, skip_serializing_if = "Option::is_none")]
	pub account: Option<crate::usage::Account>,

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
		Ok(())
	}
}
