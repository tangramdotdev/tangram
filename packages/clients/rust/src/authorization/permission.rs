use crate::prelude::*;

pub mod group;
pub mod object;
pub mod organization;
pub mod process;
pub mod sandbox;
pub mod secret;
pub mod sync;
pub mod tag;
pub mod user;

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	derive_more::Display,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[display(rename_all = "snake_case")]
#[tangram_serialize(display, from_str)]
pub enum Permission {
	#[display("group_{_0}")]
	Group(group::Permission),

	#[display("object_{_0}")]
	Object(object::Permission),

	#[display("organization_{_0}")]
	Organization(organization::Permission),

	#[display("process_{_0}")]
	Process(process::Permission),

	#[display("sandbox_{_0}")]
	Sandbox(sandbox::Permission),

	#[display("secret_{_0}")]
	Secret(secret::Permission),

	#[display("sync_{_0}")]
	Sync(sync::Permission),

	#[display("tag_{_0}")]
	Tag(tag::Permission),

	#[display("user_{_0}")]
	User(user::Permission),
}

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Hash,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Set {
	#[tangram_serialize(id = 0)]
	Group(group::Set),

	#[tangram_serialize(id = 1)]
	Object(object::Set),

	#[tangram_serialize(id = 2)]
	Organization(organization::Set),

	#[tangram_serialize(id = 3)]
	Process(process::Set),

	#[tangram_serialize(id = 4)]
	Sandbox(sandbox::Set),

	#[tangram_serialize(id = 8)]
	Secret(secret::Set),

	#[tangram_serialize(id = 7)]
	Sync(sync::Set),

	#[tangram_serialize(id = 5)]
	Tag(tag::Set),

	#[tangram_serialize(id = 6)]
	User(user::Set),
}

impl Permission {
	pub fn parse_for_kind(kind: tg::authorization::ResourceKind, s: &str) -> tg::Result<Self> {
		match kind {
			tg::authorization::ResourceKind::Group => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Group(permission))
			},
			tg::authorization::ResourceKind::Object => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Object(permission))
			},
			tg::authorization::ResourceKind::Organization => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Organization(permission))
			},
			tg::authorization::ResourceKind::Process => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Process(permission))
			},
			tg::authorization::ResourceKind::Sandbox => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Sandbox(permission))
			},
			tg::authorization::ResourceKind::Secret => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Secret(permission))
			},
			tg::authorization::ResourceKind::Sync => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Sync(permission))
			},
			tg::authorization::ResourceKind::Tag => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::Tag(permission))
			},
			tg::authorization::ResourceKind::User => {
				let permission = s
					.parse()
					.map_err(|_| tg::error!("invalid authorization permission"))?;
				Ok(Self::User(permission))
			},
		}
	}

	#[must_use]
	pub fn kind(self) -> tg::authorization::ResourceKind {
		match self {
			Self::Group(_) => tg::authorization::ResourceKind::Group,
			Self::Object(_) => tg::authorization::ResourceKind::Object,
			Self::Organization(_) => tg::authorization::ResourceKind::Organization,
			Self::Process(_) => tg::authorization::ResourceKind::Process,
			Self::Sandbox(_) => tg::authorization::ResourceKind::Sandbox,
			Self::Secret(_) => tg::authorization::ResourceKind::Secret,
			Self::Sync(_) => tg::authorization::ResourceKind::Sync,
			Self::Tag(_) => tg::authorization::ResourceKind::Tag,
			Self::User(_) => tg::authorization::ResourceKind::User,
		}
	}

	/// Get the permission's ID, which is stable within its resource kind.
	#[must_use]
	pub fn id(self) -> u8 {
		match self {
			Self::Group(permission) => match permission {
				group::Permission::Admin => 0,
				group::Permission::Read => 1,
				group::Permission::Write => 2,
			},
			Self::Object(permission) => match permission {
				object::Permission::Node => 0,
				object::Permission::Subtree => 1,
			},
			Self::Organization(permission) => match permission {
				organization::Permission::Admin => 0,
				organization::Permission::Read => 1,
				organization::Permission::Write => 2,
			},
			Self::Process(permission) => match permission {
				process::Permission::Node => 0,
				process::Permission::NodeCommandObjects => 1,
				process::Permission::NodeErrorObjects => 2,
				process::Permission::NodeLogObjects => 3,
				process::Permission::NodeOutputObjects => 4,
				process::Permission::Parent => 5,
				process::Permission::Subtree => 6,
				process::Permission::SubtreeCommandObjects => 7,
				process::Permission::SubtreeErrorObjects => 8,
				process::Permission::SubtreeLogObjects => 9,
				process::Permission::SubtreeOutputObjects => 10,
			},
			Self::Sandbox(permission) => match permission {
				sandbox::Permission::Node => 0,
				sandbox::Permission::Parent => 1,
			},
			Self::Secret(permission) => match permission {
				secret::Permission::Admin => 0,
				secret::Permission::Read => 1,
				secret::Permission::Write => 2,
			},
			Self::Sync(permission) => match permission {
				sync::Permission::Join => 0,
			},
			Self::Tag(permission) => match permission {
				tag::Permission::Admin => 0,
				tag::Permission::Read => 1,
				tag::Permission::Write => 2,
			},
			Self::User(permission) => match permission {
				user::Permission::Admin => 0,
				user::Permission::Read => 1,
				user::Permission::Write => 2,
			},
		}
	}

	#[must_use]
	pub fn with_kind_and_id(kind: tg::authorization::ResourceKind, id: u8) -> Option<Self> {
		match (kind, id) {
			(tg::authorization::ResourceKind::Group, 0) => {
				Some(Self::Group(group::Permission::Admin))
			},
			(tg::authorization::ResourceKind::Group, 1) => {
				Some(Self::Group(group::Permission::Read))
			},
			(tg::authorization::ResourceKind::Group, 2) => {
				Some(Self::Group(group::Permission::Write))
			},
			(tg::authorization::ResourceKind::Object, 0) => {
				Some(Self::Object(object::Permission::Node))
			},
			(tg::authorization::ResourceKind::Object, 1) => {
				Some(Self::Object(object::Permission::Subtree))
			},
			(tg::authorization::ResourceKind::Organization, 0) => {
				Some(Self::Organization(organization::Permission::Admin))
			},
			(tg::authorization::ResourceKind::Organization, 1) => {
				Some(Self::Organization(organization::Permission::Read))
			},
			(tg::authorization::ResourceKind::Organization, 2) => {
				Some(Self::Organization(organization::Permission::Write))
			},
			(tg::authorization::ResourceKind::Process, 0) => {
				Some(Self::Process(process::Permission::Node))
			},
			(tg::authorization::ResourceKind::Process, 1) => {
				Some(Self::Process(process::Permission::NodeCommandObjects))
			},
			(tg::authorization::ResourceKind::Process, 2) => {
				Some(Self::Process(process::Permission::NodeErrorObjects))
			},
			(tg::authorization::ResourceKind::Process, 3) => {
				Some(Self::Process(process::Permission::NodeLogObjects))
			},
			(tg::authorization::ResourceKind::Process, 4) => {
				Some(Self::Process(process::Permission::NodeOutputObjects))
			},
			(tg::authorization::ResourceKind::Process, 5) => {
				Some(Self::Process(process::Permission::Parent))
			},
			(tg::authorization::ResourceKind::Process, 6) => {
				Some(Self::Process(process::Permission::Subtree))
			},
			(tg::authorization::ResourceKind::Process, 7) => {
				Some(Self::Process(process::Permission::SubtreeCommandObjects))
			},
			(tg::authorization::ResourceKind::Process, 8) => {
				Some(Self::Process(process::Permission::SubtreeErrorObjects))
			},
			(tg::authorization::ResourceKind::Process, 9) => {
				Some(Self::Process(process::Permission::SubtreeLogObjects))
			},
			(tg::authorization::ResourceKind::Process, 10) => {
				Some(Self::Process(process::Permission::SubtreeOutputObjects))
			},
			(tg::authorization::ResourceKind::Sandbox, 0) => {
				Some(Self::Sandbox(sandbox::Permission::Node))
			},
			(tg::authorization::ResourceKind::Sandbox, 1) => {
				Some(Self::Sandbox(sandbox::Permission::Parent))
			},
			(tg::authorization::ResourceKind::Secret, 0) => {
				Some(Self::Secret(secret::Permission::Admin))
			},
			(tg::authorization::ResourceKind::Secret, 1) => {
				Some(Self::Secret(secret::Permission::Read))
			},
			(tg::authorization::ResourceKind::Secret, 2) => {
				Some(Self::Secret(secret::Permission::Write))
			},
			(tg::authorization::ResourceKind::Sync, 0) => Some(Self::Sync(sync::Permission::Join)),
			(tg::authorization::ResourceKind::Tag, 0) => Some(Self::Tag(tag::Permission::Admin)),
			(tg::authorization::ResourceKind::Tag, 1) => Some(Self::Tag(tag::Permission::Read)),
			(tg::authorization::ResourceKind::Tag, 2) => Some(Self::Tag(tag::Permission::Write)),
			(tg::authorization::ResourceKind::User, 0) => Some(Self::User(user::Permission::Admin)),
			(tg::authorization::ResourceKind::User, 1) => Some(Self::User(user::Permission::Read)),
			(tg::authorization::ResourceKind::User, 2) => Some(Self::User(user::Permission::Write)),
			_ => None,
		}
	}

	#[must_use]
	pub fn implies(self, needed: Self) -> bool {
		match (self, needed) {
			(Self::Group(granted), Self::Group(needed)) => granted.implies(needed),
			(Self::Object(granted), Self::Object(needed)) => granted.implies(needed),
			(Self::Organization(granted), Self::Organization(needed)) => granted.implies(needed),
			(Self::Process(granted), Self::Process(needed)) => granted.implies(needed),
			(Self::Sandbox(granted), Self::Sandbox(needed)) => granted.implies(needed),
			(Self::Secret(granted), Self::Secret(needed)) => granted.implies(needed),
			(Self::Sync(granted), Self::Sync(needed)) => granted.implies(needed),
			(Self::Tag(granted), Self::Tag(needed)) => granted.implies(needed),
			(Self::User(granted), Self::User(needed)) => granted.implies(needed),
			_ => false,
		}
	}

	#[must_use]
	pub fn is_read_like(self) -> bool {
		match self {
			Self::Group(group::Permission::Read)
			| Self::Object(_)
			| Self::Organization(organization::Permission::Read)
			| Self::Process(
				process::Permission::Node
				| process::Permission::NodeCommandObjects
				| process::Permission::NodeErrorObjects
				| process::Permission::NodeLogObjects
				| process::Permission::NodeOutputObjects
				| process::Permission::Subtree
				| process::Permission::SubtreeCommandObjects
				| process::Permission::SubtreeErrorObjects
				| process::Permission::SubtreeLogObjects
				| process::Permission::SubtreeOutputObjects,
			)
			| Self::Sandbox(sandbox::Permission::Node)
			| Self::Secret(secret::Permission::Read)
			| Self::Tag(tag::Permission::Read)
			| Self::User(user::Permission::Read) => true,
			Self::Group(group::Permission::Admin | group::Permission::Write)
			| Self::Organization(
				organization::Permission::Admin | organization::Permission::Write,
			)
			| Self::Process(process::Permission::Parent)
			| Self::Sandbox(sandbox::Permission::Parent)
			| Self::Secret(secret::Permission::Admin | secret::Permission::Write)
			| Self::Sync(sync::Permission::Join)
			| Self::Tag(tag::Permission::Admin | tag::Permission::Write)
			| Self::User(user::Permission::Admin | user::Permission::Write) => false,
		}
	}

	/// Raise an object or process permission to the subtree variant of its aspect.
	#[must_use]
	pub fn subtree(self) -> Self {
		match self {
			Self::Object(permission) => Self::Object(permission.subtree()),
			Self::Process(permission) => Self::Process(permission.to_subtree()),
			permission => permission,
		}
	}
}

impl Set {
	pub fn parse_for_kind(kind: tg::authorization::ResourceKind, s: &str) -> tg::Result<Self> {
		let mut permissions: Option<Self> = None;
		for part in s.split(',') {
			if part.is_empty() {
				return Err(tg::error!("invalid authorization permissions"));
			}
			let permission = part
				.parse::<Permission>()
				.or_else(|_| Permission::parse_for_kind(kind, part))?;
			let next = Self::from_permission(permission);
			match &mut permissions {
				Some(permissions) if permissions.kind() == next.kind() => permissions.insert(next),
				Some(_) => return Err(tg::error!("invalid authorization permissions")),
				None => permissions = Some(next),
			}
		}
		permissions.ok_or_else(|| tg::error!("invalid authorization permissions"))
	}

	#[must_use]
	pub fn from_permission(permission: Permission) -> Self {
		match permission {
			Permission::Group(permission) => Self::Group(group::Set::from_permission(permission)),
			Permission::Object(permission) => {
				Self::Object(object::Set::from_permission(permission))
			},
			Permission::Organization(permission) => {
				Self::Organization(organization::Set::from_permission(permission))
			},
			Permission::Process(permission) => {
				Self::Process(process::Set::from_permission(permission))
			},
			Permission::Sandbox(permission) => {
				Self::Sandbox(sandbox::Set::from_permission(permission))
			},
			Permission::Secret(permission) => {
				Self::Secret(secret::Set::from_permission(permission))
			},
			Permission::Sync(permission) => Self::Sync(sync::Set::from_permission(permission)),
			Permission::Tag(permission) => Self::Tag(tag::Set::from_permission(permission)),
			Permission::User(permission) => Self::User(user::Set::from_permission(permission)),
		}
	}

	#[must_use]
	pub fn contains(self, other: impl Into<Self>) -> bool {
		let other = other.into();
		match (self, other) {
			(Self::Group(this), Self::Group(other)) => this.contains(other),
			(Self::Object(this), Self::Object(other)) => this.contains(other),
			(Self::Organization(this), Self::Organization(other)) => this.contains(other),
			(Self::Process(this), Self::Process(other)) => this.contains(other),
			(Self::Sandbox(this), Self::Sandbox(other)) => this.contains(other),
			(Self::Secret(this), Self::Secret(other)) => this.contains(other),
			(Self::Sync(this), Self::Sync(other)) => this.contains(other),
			(Self::Tag(this), Self::Tag(other)) => this.contains(other),
			(Self::User(this), Self::User(other)) => this.contains(other),
			_ => false,
		}
	}

	#[must_use]
	pub fn kind(self) -> tg::authorization::ResourceKind {
		match self {
			Self::Group(_) => tg::authorization::ResourceKind::Group,
			Self::Object(_) => tg::authorization::ResourceKind::Object,
			Self::Organization(_) => tg::authorization::ResourceKind::Organization,
			Self::Process(_) => tg::authorization::ResourceKind::Process,
			Self::Sandbox(_) => tg::authorization::ResourceKind::Sandbox,
			Self::Secret(_) => tg::authorization::ResourceKind::Secret,
			Self::Sync(_) => tg::authorization::ResourceKind::Sync,
			Self::Tag(_) => tg::authorization::ResourceKind::Tag,
			Self::User(_) => tg::authorization::ResourceKind::User,
		}
	}

	#[must_use]
	pub fn empty_like(self) -> Self {
		Self::empty_for_kind(self.kind())
	}

	#[must_use]
	pub fn empty_for_kind(kind: tg::authorization::ResourceKind) -> Self {
		match kind {
			tg::authorization::ResourceKind::Group => Self::Group(group::Set::empty()),
			tg::authorization::ResourceKind::Object => Self::Object(object::Set::empty()),
			tg::authorization::ResourceKind::Organization => {
				Self::Organization(organization::Set::empty())
			},
			tg::authorization::ResourceKind::Process => Self::Process(process::Set::empty()),
			tg::authorization::ResourceKind::Sandbox => Self::Sandbox(sandbox::Set::empty()),
			tg::authorization::ResourceKind::Secret => Self::Secret(secret::Set::empty()),
			tg::authorization::ResourceKind::Sync => Self::Sync(sync::Set::empty()),
			tg::authorization::ResourceKind::Tag => Self::Tag(tag::Set::empty()),
			tg::authorization::ResourceKind::User => Self::User(user::Set::empty()),
		}
	}

	#[must_use]
	pub fn is_empty(self) -> bool {
		match self {
			Self::Group(permissions) => permissions.is_empty(),
			Self::Object(permissions) => permissions.is_empty(),
			Self::Organization(permissions) => permissions.is_empty(),
			Self::Process(permissions) => permissions.is_empty(),
			Self::Sandbox(permissions) => permissions.is_empty(),
			Self::Secret(permissions) => permissions.is_empty(),
			Self::Sync(permissions) => permissions.is_empty(),
			Self::Tag(permissions) => permissions.is_empty(),
			Self::User(permissions) => permissions.is_empty(),
		}
	}

	pub fn insert(&mut self, other: Self) {
		match (self, other) {
			(Self::Group(this), Self::Group(other)) => this.insert(other),
			(Self::Object(this), Self::Object(other)) => this.insert(other),
			(Self::Organization(this), Self::Organization(other)) => this.insert(other),
			(Self::Process(this), Self::Process(other)) => this.insert(other),
			(Self::Sandbox(this), Self::Sandbox(other)) => this.insert(other),
			(Self::Secret(this), Self::Secret(other)) => this.insert(other),
			(Self::Sync(this), Self::Sync(other)) => this.insert(other),
			(Self::Tag(this), Self::Tag(other)) => this.insert(other),
			(Self::User(this), Self::User(other)) => this.insert(other),
			_ => {},
		}
	}

	pub fn remove(&mut self, other: Self) {
		match (self, other) {
			(Self::Group(this), Self::Group(other)) => this.remove(other),
			(Self::Object(this), Self::Object(other)) => this.remove(other),
			(Self::Organization(this), Self::Organization(other)) => this.remove(other),
			(Self::Process(this), Self::Process(other)) => this.remove(other),
			(Self::Sandbox(this), Self::Sandbox(other)) => this.remove(other),
			(Self::Secret(this), Self::Secret(other)) => this.remove(other),
			(Self::Sync(this), Self::Sync(other)) => this.remove(other),
			(Self::Tag(this), Self::Tag(other)) => this.remove(other),
			(Self::User(this), Self::User(other)) => this.remove(other),
			_ => {},
		}
	}

	#[must_use]
	pub fn same_kind(self, other: Self) -> bool {
		self.kind() == other.kind()
	}

	pub fn iter(self) -> impl Iterator<Item = Permission> {
		let entries = match self {
			Self::Group(permissions) => Self::group_entries(permissions),
			Self::Object(permissions) => [
				permissions
					.contains(object::Set::NODE)
					.then_some(Permission::Object(object::Permission::Node)),
				permissions
					.contains(object::Set::SUBTREE)
					.then_some(Permission::Object(object::Permission::Subtree)),
				None,
				None,
				None,
				None,
				None,
				None,
				None,
				None,
				None,
				None,
			],
			Self::Organization(permissions) => Self::organization_entries(permissions),
			Self::Process(permissions) => [
				Self::process_entry(permissions, process::Permission::Node),
				Self::process_entry(permissions, process::Permission::NodeCommandObjects),
				Self::process_entry(permissions, process::Permission::NodeErrorObjects),
				Self::process_entry(permissions, process::Permission::NodeLogObjects),
				Self::process_entry(permissions, process::Permission::NodeOutputObjects),
				Self::process_entry(permissions, process::Permission::Parent),
				Self::process_entry(permissions, process::Permission::Subtree),
				Self::process_entry(permissions, process::Permission::SubtreeCommandObjects),
				Self::process_entry(permissions, process::Permission::SubtreeErrorObjects),
				Self::process_entry(permissions, process::Permission::SubtreeLogObjects),
				Self::process_entry(permissions, process::Permission::SubtreeOutputObjects),
				None,
			],
			Self::Sandbox(permissions) => Self::sandbox_entries(permissions),
			Self::Secret(permissions) => Self::secret_entries(permissions),
			Self::Sync(permissions) => Self::sync_entries(permissions),
			Self::Tag(permissions) => Self::tag_entries(permissions),
			Self::User(permissions) => Self::user_entries(permissions),
		};
		entries.into_iter().flatten()
	}

	fn group_entries(permissions: group::Set) -> [Option<Permission>; 12] {
		[
			Self::group_entry(permissions, group::Permission::Read),
			Self::group_entry(permissions, group::Permission::Write),
			Self::group_entry(permissions, group::Permission::Admin),
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
		]
	}

	fn group_entry(permissions: group::Set, permission: group::Permission) -> Option<Permission> {
		permissions
			.contains(group::Set::from_permission(permission))
			.then_some(Permission::Group(permission))
	}

	fn organization_entries(permissions: organization::Set) -> [Option<Permission>; 12] {
		[
			Self::organization_entry(permissions, organization::Permission::Read),
			Self::organization_entry(permissions, organization::Permission::Write),
			Self::organization_entry(permissions, organization::Permission::Admin),
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
		]
	}

	fn organization_entry(
		permissions: organization::Set,
		permission: organization::Permission,
	) -> Option<Permission> {
		permissions
			.contains(organization::Set::from_permission(permission))
			.then_some(Permission::Organization(permission))
	}

	fn process_entry(
		permissions: process::Set,
		permission: process::Permission,
	) -> Option<Permission> {
		permissions
			.contains(process::Set::from_permission(permission))
			.then_some(Permission::Process(permission))
	}

	fn sandbox_entries(permissions: sandbox::Set) -> [Option<Permission>; 12] {
		[
			Self::sandbox_entry(permissions, sandbox::Permission::Node),
			Self::sandbox_entry(permissions, sandbox::Permission::Parent),
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
		]
	}

	fn sandbox_entry(
		permissions: sandbox::Set,
		permission: sandbox::Permission,
	) -> Option<Permission> {
		permissions
			.contains(sandbox::Set::from_permission(permission))
			.then_some(Permission::Sandbox(permission))
	}

	fn secret_entries(permissions: secret::Set) -> [Option<Permission>; 12] {
		[
			Self::secret_entry(permissions, secret::Permission::Read),
			Self::secret_entry(permissions, secret::Permission::Write),
			Self::secret_entry(permissions, secret::Permission::Admin),
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
		]
	}

	fn secret_entry(
		permissions: secret::Set,
		permission: secret::Permission,
	) -> Option<Permission> {
		permissions
			.contains(secret::Set::from_permission(permission))
			.then_some(Permission::Secret(permission))
	}

	fn sync_entries(permissions: sync::Set) -> [Option<Permission>; 12] {
		[
			Self::sync_entry(permissions, sync::Permission::Join),
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
		]
	}

	fn sync_entry(permissions: sync::Set, permission: sync::Permission) -> Option<Permission> {
		permissions
			.contains(sync::Set::from_permission(permission))
			.then_some(Permission::Sync(permission))
	}

	fn tag_entries(permissions: tag::Set) -> [Option<Permission>; 12] {
		[
			Self::tag_entry(permissions, tag::Permission::Read),
			Self::tag_entry(permissions, tag::Permission::Write),
			Self::tag_entry(permissions, tag::Permission::Admin),
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
		]
	}

	fn tag_entry(permissions: tag::Set, permission: tag::Permission) -> Option<Permission> {
		permissions
			.contains(tag::Set::from_permission(permission))
			.then_some(Permission::Tag(permission))
	}

	fn user_entries(permissions: user::Set) -> [Option<Permission>; 12] {
		[
			Self::user_entry(permissions, user::Permission::Read),
			Self::user_entry(permissions, user::Permission::Write),
			Self::user_entry(permissions, user::Permission::Admin),
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
			None,
		]
	}

	fn user_entry(permissions: user::Set, permission: user::Permission) -> Option<Permission> {
		permissions
			.contains(user::Set::from_permission(permission))
			.then_some(Permission::User(permission))
	}
}

impl From<Permission> for Set {
	fn from(permission: Permission) -> Self {
		Self::from_permission(permission)
	}
}

impl std::fmt::Display for Set {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let string = self
			.iter()
			.map(|permission| permission.to_string())
			.collect::<Vec<_>>()
			.join(",");
		f.write_str(&string)
	}
}

impl std::str::FromStr for Set {
	type Err = tg::Error;

	fn from_str(s: &str) -> tg::Result<Self, Self::Err> {
		let mut permissions: Option<Self> = None;
		for part in s.split(',') {
			if part.is_empty() {
				return Err(tg::error!("invalid authorization permissions"));
			}
			let permission = part.parse::<Permission>()?;
			let next = Self::from_permission(permission);
			match &mut permissions {
				Some(permissions) if permissions.same_kind(next) => permissions.insert(next),
				Some(_) => return Err(tg::error!("invalid authorization permissions")),
				None => permissions = Some(next),
			}
		}
		permissions.ok_or_else(|| tg::error!("invalid authorization permissions"))
	}
}

impl std::str::FromStr for Permission {
	type Err = tg::Error;

	fn from_str(s: &str) -> tg::Result<Self, Self::Err> {
		if let Some(s) = s.strip_prefix("group_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Group(permission));
		}
		if let Some(s) = s.strip_prefix("object_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Object(permission));
		}
		if let Some(s) = s.strip_prefix("organization_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Organization(permission));
		}
		if let Some(s) = s.strip_prefix("process_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Process(permission));
		}
		if let Some(s) = s.strip_prefix("sandbox_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Sandbox(permission));
		}
		if let Some(s) = s.strip_prefix("secret_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Secret(permission));
		}
		if let Some(s) = s.strip_prefix("sync_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Sync(permission));
		}
		if let Some(s) = s.strip_prefix("tag_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::Tag(permission));
		}
		if let Some(s) = s.strip_prefix("user_") {
			let permission = s
				.parse()
				.map_err(|_| tg::error!("invalid authorization permission"))?;
			return Ok(Self::User(permission));
		}
		Err(tg::error!("invalid authorization permission"))
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{Permission, Set, group, object, organization, process, sandbox, sync, tag, user},
		crate as tg,
	};

	#[test]
	fn set_serialization_preserves_empty_variants() {
		for (permissions, kind, variant) in [
			(Set::Group(group::Set::READ), "group", 0),
			(Set::Object(object::Set::NODE), "object", 1),
			(
				Set::Organization(organization::Set::READ),
				"organization",
				2,
			),
			(Set::Process(process::Set::NODE), "process", 3),
			(Set::Sandbox(sandbox::Set::NODE), "sandbox", 4),
			(Set::Sync(sync::Set::JOIN), "sync", 7),
			(Set::Tag(tag::Set::READ), "tag", 5),
			(Set::User(user::Set::READ), "user", 6),
		] {
			for permissions in [permissions.empty_like(), permissions] {
				let json = serde_json::to_value(permissions).unwrap();
				assert_eq!(json["kind"], kind);
				assert!(json["value"].is_array());
				assert_eq!(
					json["value"].as_array().unwrap().is_empty(),
					permissions.is_empty()
				);
				assert_eq!(serde_json::from_value::<Set>(json).unwrap(), permissions);
				let bytes = tangram_serialize::to_vec(&permissions).unwrap();
				assert_eq!(&bytes[..2], &[11, variant]);
				if permissions.is_empty() {
					assert_eq!(bytes, [11, variant, 8, 0]);
				}
				assert_eq!(
					tangram_serialize::from_slice::<Set>(&bytes).unwrap(),
					permissions
				);
			}
		}
	}

	#[test]
	fn display_from_str_round_trip() {
		let permissions = [
			(Permission::Group(group::Permission::Admin), "group_admin"),
			(Permission::Group(group::Permission::Read), "group_read"),
			(Permission::Group(group::Permission::Write), "group_write"),
			(Permission::Object(object::Permission::Node), "object_node"),
			(
				Permission::Object(object::Permission::Subtree),
				"object_subtree",
			),
			(
				Permission::Organization(organization::Permission::Admin),
				"organization_admin",
			),
			(
				Permission::Organization(organization::Permission::Read),
				"organization_read",
			),
			(
				Permission::Organization(organization::Permission::Write),
				"organization_write",
			),
			(
				Permission::Process(process::Permission::Node),
				"process_node",
			),
			(
				Permission::Process(process::Permission::NodeCommandObjects),
				"process_node_command_objects",
			),
			(
				Permission::Process(process::Permission::NodeErrorObjects),
				"process_node_error_objects",
			),
			(
				Permission::Process(process::Permission::NodeLogObjects),
				"process_node_log_objects",
			),
			(
				Permission::Process(process::Permission::NodeOutputObjects),
				"process_node_output_objects",
			),
			(
				Permission::Process(process::Permission::Parent),
				"process_parent",
			),
			(
				Permission::Process(process::Permission::Subtree),
				"process_subtree",
			),
			(
				Permission::Process(process::Permission::SubtreeCommandObjects),
				"process_subtree_command_objects",
			),
			(
				Permission::Process(process::Permission::SubtreeErrorObjects),
				"process_subtree_error_objects",
			),
			(
				Permission::Process(process::Permission::SubtreeLogObjects),
				"process_subtree_log_objects",
			),
			(
				Permission::Process(process::Permission::SubtreeOutputObjects),
				"process_subtree_output_objects",
			),
			(
				Permission::Sandbox(sandbox::Permission::Node),
				"sandbox_node",
			),
			(
				Permission::Sandbox(sandbox::Permission::Parent),
				"sandbox_parent",
			),
			(Permission::Sync(sync::Permission::Join), "sync_join"),
			(Permission::Tag(tag::Permission::Admin), "tag_admin"),
			(Permission::Tag(tag::Permission::Read), "tag_read"),
			(Permission::Tag(tag::Permission::Write), "tag_write"),
			(Permission::User(user::Permission::Admin), "user_admin"),
			(Permission::User(user::Permission::Read), "user_read"),
			(Permission::User(user::Permission::Write), "user_write"),
		];
		for (permission, string) in permissions {
			assert_eq!(permission.to_string(), string);
			assert_eq!(string.parse::<Permission>().unwrap(), permission);
		}
	}

	#[test]
	fn implies() {
		assert!(
			Permission::Group(group::Permission::Admin)
				.implies(Permission::Group(group::Permission::Read))
		);
		assert!(
			Permission::Group(group::Permission::Admin)
				.implies(Permission::Group(group::Permission::Write))
		);
		assert!(
			Permission::Group(group::Permission::Write)
				.implies(Permission::Group(group::Permission::Read))
		);
		assert!(
			!Permission::Group(group::Permission::Read)
				.implies(Permission::Group(group::Permission::Write))
		);
		assert!(
			!Permission::Group(group::Permission::Write)
				.implies(Permission::Group(group::Permission::Admin))
		);
		assert!(
			Permission::Object(object::Permission::Subtree)
				.implies(Permission::Object(object::Permission::Node))
		);
		assert!(
			!Permission::Object(object::Permission::Node)
				.implies(Permission::Object(object::Permission::Subtree))
		);
		assert!(
			Permission::Process(process::Permission::SubtreeOutputObjects)
				.implies(Permission::Process(process::Permission::NodeOutputObjects))
		);
		assert!(
			!Permission::Process(process::Permission::SubtreeOutputObjects)
				.implies(Permission::Process(process::Permission::NodeLogObjects))
		);
		assert!(
			!Permission::Process(process::Permission::Subtree)
				.implies(Permission::Process(process::Permission::NodeOutputObjects))
		);
		assert!(
			Permission::Process(process::Permission::Parent)
				.implies(Permission::Process(process::Permission::NodeOutputObjects))
		);
		assert!(
			Permission::Process(process::Permission::Parent).implies(Permission::Process(
				process::Permission::SubtreeOutputObjects
			))
		);
		assert!(
			Permission::Process(process::Permission::Parent)
				.implies(Permission::Process(process::Permission::Parent))
		);
		assert!(
			!Permission::Process(process::Permission::Subtree)
				.implies(Permission::Process(process::Permission::Parent))
		);
		assert!(
			!Permission::Group(group::Permission::Read)
				.implies(Permission::Object(object::Permission::Node))
		);
		assert!(
			!Permission::Group(group::Permission::Admin)
				.implies(Permission::Process(process::Permission::Node))
		);
	}

	#[test]
	fn read_like() {
		for permission in [
			Permission::Group(group::Permission::Read),
			Permission::Object(object::Permission::Node),
			Permission::Object(object::Permission::Subtree),
			Permission::Organization(organization::Permission::Read),
			Permission::Process(process::Permission::Node),
			Permission::Process(process::Permission::NodeCommandObjects),
			Permission::Process(process::Permission::NodeErrorObjects),
			Permission::Process(process::Permission::NodeLogObjects),
			Permission::Process(process::Permission::NodeOutputObjects),
			Permission::Process(process::Permission::Subtree),
			Permission::Process(process::Permission::SubtreeCommandObjects),
			Permission::Process(process::Permission::SubtreeErrorObjects),
			Permission::Process(process::Permission::SubtreeLogObjects),
			Permission::Process(process::Permission::SubtreeOutputObjects),
			Permission::Sandbox(sandbox::Permission::Node),
			Permission::Tag(tag::Permission::Read),
			Permission::User(user::Permission::Read),
		] {
			assert!(permission.is_read_like());
		}
		for permission in [
			Permission::Group(group::Permission::Admin),
			Permission::Group(group::Permission::Write),
			Permission::Organization(organization::Permission::Admin),
			Permission::Organization(organization::Permission::Write),
			Permission::Process(process::Permission::Parent),
			Permission::Sandbox(sandbox::Permission::Parent),
			Permission::Sync(sync::Permission::Join),
			Permission::Tag(tag::Permission::Admin),
			Permission::Tag(tag::Permission::Write),
			Permission::User(user::Permission::Admin),
			Permission::User(user::Permission::Write),
		] {
			assert!(!permission.is_read_like());
		}
	}

	#[test]
	fn parse_for_kind() {
		assert_eq!(
			super::Set::parse_for_kind(tg::authorization::ResourceKind::Group, "read,write")
				.unwrap(),
			super::Set::Group({
				let mut set = super::group::Set::empty();
				set.insert(super::group::Set::READ);
				set.insert(super::group::Set::WRITE);
				set
			})
		);

		assert!(
			super::Set::parse_for_kind(tg::authorization::ResourceKind::Sandbox, "admin").is_err()
		);
	}
}
