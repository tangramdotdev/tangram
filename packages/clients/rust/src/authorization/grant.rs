use crate::prelude::*;

#[derive(
	Clone,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Grant {
	#[tangram_serialize(id = 0)]
	pub expires_at: i64,

	#[tangram_serialize(id = 1)]
	pub permissions: Vec<tg::authorization::Permission>,

	#[tangram_serialize(id = 2)]
	pub resource: tg::Id,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 5, default, skip_serializing_if = "Option::is_none")]
	pub root: Option<tg::object::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 4, default, skip_serializing_if = "Option::is_none")]
	pub subject: Option<tg::authorization::Subject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(id = 3, default, skip_serializing_if = "Option::is_none")]
	pub sync: Option<tg::sync::Key>,
}

impl Grant {
	pub fn validate(&self) -> tg::Result<()> {
		let Some(kind) = tg::authorization::ResourceKind::from_id_kind(self.resource.kind()) else {
			return Err(tg::error!("invalid resource"));
		};
		if !self
			.permissions
			.iter()
			.all(|permission| permission.kind() == kind)
		{
			return Err(tg::error!("invalid permissions"));
		}
		match (&self.subject, &self.sync, &self.root) {
			(None, None, None) => {},
			(Some(subject), Some(_), root) => {
				if !subject.is_public() {
					subject.try_to_principal()?;
				}
				if !self.resource.kind().is_object() {
					if root.is_some() {
						return Err(tg::error!("invalid grant root"));
					}
					if self.resource.kind() != tg::id::Kind::Process {
						return Err(tg::error!("invalid resource for a grant with a subject"));
					}
				}
			},
			_ => return Err(tg::error!("expected both subject and sync")),
		}
		Ok(())
	}

	pub fn validate_at(&self, now: i64) -> tg::Result<()> {
		self.validate()?;
		if now > self.expires_at {
			return Err(tg::error!("expired grant"));
		}
		Ok(())
	}

	#[must_use]
	pub fn authorizes(&self, permission: tg::authorization::Permission) -> bool {
		self.permissions
			.iter()
			.any(|granted| granted.implies(permission))
	}

	/// Treat a partial combination of subject, sync, and root as conditional even before validation.
	#[must_use]
	pub fn has_subject(&self) -> bool {
		self.subject.is_some() || self.sync.is_some() || self.root.is_some()
	}
}
