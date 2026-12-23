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
	DeletePrincipal(tg::Principal),
	Put(Key, Entry),
}

impl Entry {
	#[must_use]
	pub fn into_grant(self, resource: tg::Id) -> tg::authorization::Grant {
		tg::authorization::Grant {
			expires_at: self.expires_at,
			permissions: self.permissions,
			resource,
			root: self.sync.as_ref().and_then(|sync| sync.root.clone()),
			subject: self.sync.as_ref().map(|sync| sync.subject.clone()),
			sync: self.sync.map(|sync| sync.key()),
		}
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
