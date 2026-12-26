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
	pub expires_at: i64,

	#[tangram_serialize(id = 1)]
	pub permissions: Vec<tg::authorization::Permission>,

	#[tangram_serialize(id = 2)]
	pub sync: Option<Sync>,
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
pub struct Sync {
	#[tangram_serialize(id = 0)]
	pub nonce: tg::Nonce,

	#[tangram_serialize(id = 3)]
	pub principal: tg::Principal,

	#[tangram_serialize(id = 1)]
	pub root: Option<tg::object::Id>,

	#[tangram_serialize(id = 2)]
	pub subject: tg::authorization::Subject,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Write {
	/// Delete the permissions of a principal.
	DeletePrincipal(tg::Principal),

	/// Put an entry with a principal's permissions for a resource.
	Put(Key, Entry),

	/// Record until the expiration that a sync failed, so that no permission that depends on it is used.
	PutFailedSync(tg::sync::Key, i64),
}

impl Entry {
	#[must_use]
	pub fn authorizes(&self, permission: tg::authorization::Permission) -> bool {
		self.permissions
			.iter()
			.any(|granted| granted.implies(permission))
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
		if let Some(sync) = &self.sync {
			if !sync.subject.is_public() {
				sync.subject.try_to_principal()?;
			}
			if !resource.kind().is_object() {
				if sync.root.is_some() {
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
		if now > self.expires_at {
			return Err(tg::error!("expired permission entry"));
		}
		Ok(())
	}

	/// Keep the longest expiration for identical permissions with the same sync.
	pub fn merge_into(self, entries: &mut Vec<Self>) {
		if let Some(entry) = entries
			.iter_mut()
			.find(|entry| entry.permissions == self.permissions && entry.sync == self.sync)
		{
			entry.expires_at = entry.expires_at.max(self.expires_at);
		} else {
			entries.push(self);
		}
	}
}

impl Sync {
	#[must_use]
	pub fn key(&self) -> tg::sync::Key {
		tg::sync::Key {
			nonce: self.nonce,
			principal: self.principal.clone(),
		}
	}
}
