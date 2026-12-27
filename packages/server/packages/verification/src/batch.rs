use {
	self::engine::Batch,
	std::{convert::Infallible, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_index::verify::{Config, Outcome, Output, SearchConfig, SubtreeConfig, validate},
};

mod engine;
mod facts;
pub(super) mod search;

const CONCURRENCY: usize = 64;

#[derive(Clone, Debug)]
pub struct Arg {
	pub entries: Vec<(tg::Id, crate::Entry)>,
	pub requested: tg::authorization::permission::Set,
	pub required: tg::authorization::permission::Set,
	pub resource: tg::Selector<tg::Id>,
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Check {
	ObjectChild {
		child: tg::object::Id,
		parent: tg::object::Id,
	},
	ProcessChild {
		child: tg::process::Id,
		parent: tg::process::Id,
	},
	ProcessObject {
		kind: tangram_index::process::object::Kind,
		object: tg::object::Id,
		process: tg::process::Id,
	},
	ProcessObjectPermission {
		object: tg::object::Id,
		permission: tg::authorization::permission::object::Permission,
		process: tg::process::Id,
	},
}

enum NamedPermission {
	Admin,
	Read,
	Write,
}

pub async fn verify_batch(
	index: &impl tangram_index::Index,
	args: &[Arg],
	config: Config,
	principal: &tg::Principal,
) -> tg::Result<Vec<Output>> {
	let batch = Batch::new(args, config, principal)?;
	run(index, batch, None).await
}

pub async fn verify_batch_with_principals(
	index: &impl tangram_index::Index,
	args: Vec<(tg::Principal, Arg)>,
	config: Config,
) -> tg::Result<Vec<Output>> {
	let batch = Batch::with_principals(args, config)?;
	run(index, batch, None).await
}

pub(super) async fn search(
	lookup: &crate::cache::Lookup<'_>,
	args: Vec<(tg::Principal, Arg)>,
	config: Config,
) -> tg::Result<Vec<Output>> {
	let batch = Batch::with_principals(args, config)?;
	run(&lookup.session.server.index, batch, Some(lookup)).await
}

async fn run(
	index: &impl tangram_index::Index,
	mut batch: Batch,
	lookup: Option<&crate::cache::Lookup<'_>>,
) -> tg::Result<Vec<Output>> {
	let (client, receiver) = facts::channel::<Infallible>(CONCURRENCY);
	let verify = batch.run(client, lookup);
	let provide = facts::read(index, receiver, CONCURRENCY);
	let (ControlFlow::Break(output), ()) = futures::try_join!(verify, provide)?;
	Ok(output)
}

impl Arg {
	pub fn validate(&self) -> tg::Result<()> {
		if !self.requested.contains(self.required) {
			return Err(tg::error!(
				"the required permissions must be contained in the requested permissions"
			));
		}

		for (resource, entry) in &self.entries {
			entry.validate(resource)?;
			if entry.condition.is_some() {
				return Err(tg::error!("expected a verified permission entry"));
			}
		}

		Ok(())
	}
}

impl Check {
	fn matches(&self, output: facts::Output) -> tg::Result<bool> {
		let value = match self {
			Self::ProcessObject { kind, .. } => output.into_process_object_kinds()?.contains(kind),
			Self::ObjectChild { .. }
			| Self::ProcessChild { .. }
			| Self::ProcessObjectPermission { .. } => output.into_bool()?,
		};

		Ok(value)
	}

	fn request(&self) -> facts::Request {
		match self {
			Self::ObjectChild { child, parent } => facts::Request::ObjectChild {
				child: child.clone(),
				parent: parent.clone(),
			},
			Self::ProcessChild { child, parent } => facts::Request::ProcessChild {
				child: child.clone(),
				parent: parent.clone(),
			},
			Self::ProcessObject {
				object, process, ..
			} => facts::Request::ProcessObject {
				object: object.clone(),
				process: process.clone(),
			},
			Self::ProcessObjectPermission {
				object,
				permission,
				process,
			} => facts::Request::ProcessObjectPermission {
				object: object.clone(),
				permission: *permission,
				process: process.clone(),
			},
		}
	}
}

pub(crate) fn permissions_for_specifier_prefix(
	resource: &tg::Id,
	permissions: tg::authorization::permission::Set,
) -> tg::Result<Option<tg::authorization::permission::Set>> {
	let mut permissions_ = permissions.iter();
	let Some(permission) = permissions_.next() else {
		return Ok(None);
	};
	if permissions_.next().is_some()
		|| !matches!(
			permission,
			tg::authorization::Permission::Group(
				tg::authorization::permission::group::Permission::Write
			) | tg::authorization::Permission::Secret(
				tg::authorization::permission::secret::Permission::Write
			) | tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Write
			)
		) {
		return Ok(None);
	}
	let permission = write_permission_for_resource(resource)?;
	let permissions = tg::authorization::permission::Set::from_permission(permission);

	Ok(Some(permissions))
}

pub(crate) fn principal_read_permission_for_resource(
	resource: &tg::Id,
) -> Option<tg::authorization::Permission> {
	match resource.kind() {
		tg::id::Kind::Group => Some(tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Read,
		)),
		tg::id::Kind::Organization => Some(tg::authorization::Permission::Organization(
			tg::authorization::permission::organization::Permission::Read,
		)),
		_ => None,
	}
}

pub(crate) fn is_principal_read_permission(permission: tg::authorization::Permission) -> bool {
	matches!(
		permission,
		tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Read
		) | tg::authorization::Permission::Organization(
			tg::authorization::permission::organization::Permission::Read
		)
	)
}

pub(crate) fn write_permission_for_resource(
	resource: &tg::Id,
) -> tg::Result<tg::authorization::Permission> {
	match resource.kind() {
		tg::id::Kind::Group => Ok(tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Write,
		)),
		tg::id::Kind::Organization => Ok(tg::authorization::Permission::Organization(
			tg::authorization::permission::organization::Permission::Write,
		)),
		tg::id::Kind::Process => Ok(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Parent,
		)),
		tg::id::Kind::Sandbox => Ok(tg::authorization::Permission::Sandbox(
			tg::authorization::permission::sandbox::Permission::Parent,
		)),
		tg::id::Kind::Secret => Ok(tg::authorization::Permission::Secret(
			tg::authorization::permission::secret::Permission::Write,
		)),
		tg::id::Kind::Tag => Ok(tg::authorization::Permission::Tag(
			tg::authorization::permission::tag::Permission::Write,
		)),
		tg::id::Kind::User => Ok(tg::authorization::Permission::User(
			tg::authorization::permission::user::Permission::Write,
		)),
		_ => Err(tg::error!(%resource, "invalid resource")),
	}
}

pub(crate) fn process_object_permission(
	kind: tangram_index::process::object::Kind,
) -> tg::authorization::permission::process::Permission {
	// The node field permission covers the object's subtree; the subtree field permission additionally covers child processes.
	match kind {
		tangram_index::process::object::Kind::Command => {
			tg::authorization::permission::process::Permission::NodeCommandObjects
		},
		tangram_index::process::object::Kind::Error => {
			tg::authorization::permission::process::Permission::NodeErrorObjects
		},
		tangram_index::process::object::Kind::Log => {
			tg::authorization::permission::process::Permission::NodeLogObjects
		},
		tangram_index::process::object::Kind::Output => {
			tg::authorization::permission::process::Permission::NodeOutputObjects
		},
	}
}

#[must_use]
pub(crate) fn permissions_implied_by(
	permission: tg::authorization::Permission,
) -> Vec<tg::authorization::Permission> {
	let permissions = match permission {
		tg::authorization::Permission::Group(_) => vec![
			tg::authorization::Permission::Group(
				tg::authorization::permission::group::Permission::Admin,
			),
			tg::authorization::Permission::Group(
				tg::authorization::permission::group::Permission::Read,
			),
			tg::authorization::Permission::Group(
				tg::authorization::permission::group::Permission::Write,
			),
		],
		tg::authorization::Permission::Object(_) => vec![
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			),
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			),
		],
		tg::authorization::Permission::Organization(_) => vec![
			tg::authorization::Permission::Organization(
				tg::authorization::permission::organization::Permission::Admin,
			),
			tg::authorization::Permission::Organization(
				tg::authorization::permission::organization::Permission::Read,
			),
			tg::authorization::Permission::Organization(
				tg::authorization::permission::organization::Permission::Write,
			),
		],
		tg::authorization::Permission::Process(_) => [
			tg::authorization::permission::process::Permission::Node,
			tg::authorization::permission::process::Permission::NodeCommandObjects,
			tg::authorization::permission::process::Permission::NodeErrorObjects,
			tg::authorization::permission::process::Permission::NodeLogObjects,
			tg::authorization::permission::process::Permission::NodeOutputObjects,
			tg::authorization::permission::process::Permission::Parent,
			tg::authorization::permission::process::Permission::Subtree,
			tg::authorization::permission::process::Permission::SubtreeCommandObjects,
			tg::authorization::permission::process::Permission::SubtreeErrorObjects,
			tg::authorization::permission::process::Permission::SubtreeLogObjects,
			tg::authorization::permission::process::Permission::SubtreeOutputObjects,
		]
		.into_iter()
		.map(tg::authorization::Permission::Process)
		.collect(),
		tg::authorization::Permission::Sandbox(_) => vec![
			tg::authorization::Permission::Sandbox(
				tg::authorization::permission::sandbox::Permission::Node,
			),
			tg::authorization::Permission::Sandbox(
				tg::authorization::permission::sandbox::Permission::Parent,
			),
		],
		tg::authorization::Permission::Secret(_) => vec![
			tg::authorization::Permission::Secret(
				tg::authorization::permission::secret::Permission::Admin,
			),
			tg::authorization::Permission::Secret(
				tg::authorization::permission::secret::Permission::Read,
			),
			tg::authorization::Permission::Secret(
				tg::authorization::permission::secret::Permission::Write,
			),
		],
		tg::authorization::Permission::Tag(_) => vec![
			tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Admin,
			),
			tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Read,
			),
			tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Write,
			),
		],
		tg::authorization::Permission::User(_) => vec![
			tg::authorization::Permission::User(
				tg::authorization::permission::user::Permission::Admin,
			),
			tg::authorization::Permission::User(
				tg::authorization::permission::user::Permission::Read,
			),
			tg::authorization::Permission::User(
				tg::authorization::permission::user::Permission::Write,
			),
		],
	};
	permissions
		.into_iter()
		.filter(|needed| permission.implies(*needed))
		.collect()
}

pub(crate) fn insert_implied_permissions(
	verified: &mut tg::authorization::permission::Set,
	requested: tg::authorization::permission::Set,
	permission: tg::authorization::Permission,
) {
	for permission in permissions_implied_by(permission) {
		let permission = tg::authorization::permission::Set::from_permission(permission);
		if requested.contains(permission) {
			verified.insert(permission);
		}
	}
}

#[must_use]
pub(crate) fn permissions_in_search_order(
	permissions: tg::authorization::permission::Set,
) -> Vec<tg::authorization::Permission> {
	let mut permissions = permissions.iter().collect::<Vec<_>>();
	permissions.sort();
	let mut ordered = Vec::with_capacity(permissions.len());
	while !permissions.is_empty() {
		let index = permissions
			.iter()
			.position(|permission| {
				!permissions.iter().any(|candidate| {
					candidate != permission
						&& candidate.implies(*permission)
						&& !permission.implies(*candidate)
				})
			})
			.unwrap_or_default();
		ordered.push(permissions.remove(index));
	}

	ordered
}

pub(crate) fn permission_for_principal(
	resource: &tg::Id,
	permission: tg::authorization::Permission,
) -> tg::Result<tg::authorization::Permission> {
	// A read permission on a process or sandbox depends on read on a group or organization principal, and every other permission depends on write on the principal.
	let read = match permission {
		tg::authorization::Permission::Process(permission) => {
			permission != tg::authorization::permission::process::Permission::Parent
		},
		tg::authorization::Permission::Sandbox(permission) => {
			permission == tg::authorization::permission::sandbox::Permission::Node
		},
		_ => false,
	};
	if read && let Some(permission) = principal_read_permission_for_resource(resource) {
		return Ok(permission);
	}
	write_permission_for_resource(resource)
}

pub(crate) fn permission_for_named_parent(
	parent: &tg::Id,
	permission: tg::authorization::Permission,
) -> tg::Result<tg::authorization::Permission> {
	let permission = match permission {
		tg::authorization::Permission::Group(permission) => match permission {
			tg::authorization::permission::group::Permission::Admin => NamedPermission::Admin,
			tg::authorization::permission::group::Permission::Read => NamedPermission::Read,
			tg::authorization::permission::group::Permission::Write => NamedPermission::Write,
		},
		tg::authorization::Permission::Organization(permission) => match permission {
			tg::authorization::permission::organization::Permission::Admin => {
				NamedPermission::Admin
			},
			tg::authorization::permission::organization::Permission::Read => NamedPermission::Read,
			tg::authorization::permission::organization::Permission::Write => {
				NamedPermission::Write
			},
		},
		tg::authorization::Permission::Secret(permission) => match permission {
			tg::authorization::permission::secret::Permission::Admin => NamedPermission::Admin,
			tg::authorization::permission::secret::Permission::Read => NamedPermission::Read,
			tg::authorization::permission::secret::Permission::Write => NamedPermission::Write,
		},
		tg::authorization::Permission::Tag(permission) => match permission {
			tg::authorization::permission::tag::Permission::Admin => NamedPermission::Admin,
			tg::authorization::permission::tag::Permission::Read => NamedPermission::Read,
			tg::authorization::permission::tag::Permission::Write => NamedPermission::Write,
		},
		tg::authorization::Permission::User(permission) => match permission {
			tg::authorization::permission::user::Permission::Admin => NamedPermission::Admin,
			tg::authorization::permission::user::Permission::Read => NamedPermission::Read,
			tg::authorization::permission::user::Permission::Write => NamedPermission::Write,
		},
		_ => return Err(tg::error!(%parent, %permission, "invalid named node permission")),
	};
	let permission = match (parent.kind(), permission) {
		(tg::id::Kind::Group, NamedPermission::Admin) => tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Admin,
		),
		(tg::id::Kind::Group, NamedPermission::Read) => tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Read,
		),
		(tg::id::Kind::Group, NamedPermission::Write) => tg::authorization::Permission::Group(
			tg::authorization::permission::group::Permission::Write,
		),
		(tg::id::Kind::Organization, NamedPermission::Admin) => {
			tg::authorization::Permission::Organization(
				tg::authorization::permission::organization::Permission::Admin,
			)
		},
		(tg::id::Kind::Organization, NamedPermission::Read) => {
			tg::authorization::Permission::Organization(
				tg::authorization::permission::organization::Permission::Read,
			)
		},
		(tg::id::Kind::Organization, NamedPermission::Write) => {
			tg::authorization::Permission::Organization(
				tg::authorization::permission::organization::Permission::Write,
			)
		},
		(tg::id::Kind::Tag, NamedPermission::Admin) => tg::authorization::Permission::Tag(
			tg::authorization::permission::tag::Permission::Admin,
		),
		(tg::id::Kind::Tag, NamedPermission::Read) => {
			tg::authorization::Permission::Tag(tg::authorization::permission::tag::Permission::Read)
		},
		(tg::id::Kind::Tag, NamedPermission::Write) => tg::authorization::Permission::Tag(
			tg::authorization::permission::tag::Permission::Write,
		),
		(tg::id::Kind::User, NamedPermission::Admin) => tg::authorization::Permission::User(
			tg::authorization::permission::user::Permission::Admin,
		),
		(tg::id::Kind::User, NamedPermission::Read) => tg::authorization::Permission::User(
			tg::authorization::permission::user::Permission::Read,
		),
		(tg::id::Kind::User, NamedPermission::Write) => tg::authorization::Permission::User(
			tg::authorization::permission::user::Permission::Write,
		),
		_ => return Err(tg::error!(%parent, "invalid named node parent")),
	};

	Ok(permission)
}
