use tangram_client::prelude::*;

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Key {
	#[tangram_serialize(id = 0)]
	pub principal: tg::Principal,

	#[tangram_serialize(id = 1)]
	pub resource: tg::Id,
}

#[derive(
	Clone,
	Debug,
	Eq,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Entry {
	#[tangram_serialize(id = 0)]
	pub condition: Option<Condition>,

	#[tangram_serialize(id = 1)]
	pub expires_at: i64,

	#[tangram_serialize(id = 2)]
	pub permissions: Vec<tg::authorization::Permission>,
}

/// The subject whose permission on the resource, or on the root that contains it, makes an entry hold. A sync proves the subject's permission, or this server does if there is no sync.
#[derive(
	Clone,
	Debug,
	Eq,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Condition {
	#[tangram_serialize(id = 0)]
	pub root: Option<tg::object::Id>,

	#[tangram_serialize(id = 1)]
	pub subject: tg::authorization::Subject,

	#[tangram_serialize(id = 2)]
	pub sync: Option<tg::sync::Key>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Write {
	DeletePrincipal(tg::Principal),
	Put(Key, Entry),
}

impl Entry {
	#[must_use]
	pub fn authorizes(&self, permission: tg::authorization::Permission) -> bool {
		self.permissions
			.iter()
			.any(|granted| granted.implies(permission))
	}

	/// Return whether the entry's permissions imply all of the other entry's permissions.
	#[must_use]
	pub fn covers(&self, other: &Self) -> bool {
		other
			.permissions
			.iter()
			.all(|permission| self.authorizes(*permission))
	}

	/// Return whether the entry is conditional and a sync can prove its condition.
	#[must_use]
	pub fn has_sync(&self) -> bool {
		self.condition
			.as_ref()
			.is_some_and(|condition| condition.sync.is_some())
	}

	/// Return whether the entry has permissions and has not expired.
	#[must_use]
	pub fn is_valid(&self, now: i64) -> bool {
		self.expires_at > now && !self.permissions.is_empty()
	}

	pub fn validate(&self, resource: &tg::Id) -> tg::Result<()> {
		let Some(kind) = tg::authorization::ResourceKind::from_id_kind(resource.kind()) else {
			return Err(tg::error!("invalid resource"));
		};
		if !self
			.permissions
			.iter()
			.all(|permission| permission.kind() == kind)
		{
			return Err(tg::error!("invalid permissions"));
		}
		if let Some(condition) = &self.condition {
			if !condition.subject.is_public() {
				condition.subject.try_to_principal()?;
			}
			if !resource.kind().is_object() {
				if condition.root.is_some() {
					return Err(tg::error!("invalid permission root"));
				}
				if resource.kind() != tg::id::Kind::Process {
					return Err(tg::error!(
						"invalid resource for a permission with a subject"
					));
				}
			}
		}
		Ok(())
	}

	pub fn validate_at(&self, resource: &tg::Id, now: i64) -> tg::Result<()> {
		self.validate(resource)?;
		if now >= self.expires_at {
			return Err(tg::error!("expired permission entry"));
		}
		Ok(())
	}

	/// Keep the longest expiration for identical permissions with the same condition.
	pub fn merge_into(self, entries: &mut Vec<Self>) {
		if let Some(entry) = entries.iter_mut().find(|entry| {
			entry.permissions == self.permissions && entry.condition == self.condition
		}) {
			entry.expires_at = entry.expires_at.max(self.expires_at);
		} else {
			entries.push(self);
		}
	}
}
