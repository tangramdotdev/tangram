use tangram_client::prelude::*;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum Request {
	CreatorProcesses {
		after: Option<Vec<u8>>,
		limit: usize,
		creator: tg::Principal,
	},
	CreatorSandboxes {
		after: Option<Vec<u8>>,
		limit: usize,
		creator: tg::Principal,
	},
	Delegations {
		after: Option<Vec<u8>>,
		limit: usize,
		resource: tg::Id,
	},

	Group {
		group: tg::group::Id,
	},
	GroupMembers {
		after: Option<Vec<u8>>,
		group: tg::group::Id,
		limit: usize,
	},
	Id {
		id: tg::Id,
	},
	MemberGroups {
		after: Option<Vec<u8>>,
		limit: usize,
		member: tg::Id,
	},
	MemberOrganizations {
		after: Option<Vec<u8>>,
		limit: usize,
		member: tg::Id,
	},
	ObjectChild {
		child: tg::object::Id,
		parent: tg::object::Id,
	},
	ObjectChildren {
		after: Option<Vec<u8>>,
		limit: usize,
		object: tg::object::Id,
	},
	ObjectIndexed {
		object: tg::object::Id,
	},
	ObjectParents {
		after: Option<Vec<u8>>,
		limit: usize,
		object: tg::object::Id,
	},
	ObjectProcesses {
		after: Option<Vec<u8>>,
		limit: usize,
		object: tg::object::Id,
	},
	OrganizationMembers {
		after: Option<Vec<u8>>,
		limit: usize,
		organization: tg::organization::Id,
	},
	OwnerProcesses {
		after: Option<Vec<u8>>,
		limit: usize,
		owner: tg::Principal,
	},
	OwnerSandboxes {
		after: Option<Vec<u8>>,
		limit: usize,
		owner: tg::Principal,
	},
	Process {
		process: tg::process::Id,
	},
	ProcessChild {
		child: tg::process::Id,
		parent: tg::process::Id,
	},
	ProcessChildren {
		after: Option<Vec<u8>>,
		limit: usize,
		process: tg::process::Id,
	},
	ProcessObject {
		object: tg::object::Id,
		process: tg::process::Id,
	},
	ProcessObjectPermission {
		object: tg::object::Id,
		permission: tg::authorization::permission::object::Permission,
		process: tg::process::Id,
	},
	ProcessObjects {
		after: Option<Vec<u8>>,
		limit: usize,
		process: tg::process::Id,
	},
	ProcessParents {
		after: Option<Vec<u8>>,
		limit: usize,
		process: tg::process::Id,
	},
	ResourcePermissions {
		after: Option<Vec<u8>>,
		limit: usize,
		resource: tg::Id,
	},
	SandboxPrincipals {
		sandbox: tg::sandbox::Id,
	},
	Secret {
		secret: tg::secret::Id,
	},
	Specifier {
		specifier: tg::Specifier,
	},
	SubjectPermissions {
		after: Option<Vec<u8>>,
		limit: usize,
		subject: tg::authorization::Subject,
	},
	Tag {
		tag: tg::tag::Id,
	},
	TargetTags {
		after: Option<Vec<u8>>,
		limit: usize,
		target: tg::Id,
	},
}

#[derive(Clone, Debug)]
pub enum Output {
	Delegations {
		delegations: Vec<crate::delegation::put::Arg>,
		next: Option<Vec<u8>>,
	},

	Bool(bool),
	Permissions {
		next: Option<Vec<u8>>,
		permissions: Vec<crate::permission::Fact>,
	},
	Group(Option<crate::group::Group>),
	Id(Option<tg::Id>),
	Ids {
		ids: Vec<tg::Id>,
		next: Option<Vec<u8>>,
	},
	MemberGroups {
		groups: Vec<tg::group::Id>,
		next: Option<Vec<u8>>,
	},
	MemberOrganizations {
		next: Option<Vec<u8>>,
		organizations: Vec<tg::organization::Id>,
	},
	ObjectProcesses {
		next: Option<Vec<u8>>,
		processes: Vec<(tg::process::Id, crate::process::object::Kind)>,
	},
	Process(Option<crate::process::Process>),
	ProcessObjectKinds(Vec<crate::process::object::Kind>),
	ProcessObjects {
		next: Option<Vec<u8>>,
		objects: Vec<(tg::object::Id, crate::process::object::Kind)>,
	},
	SandboxPrincipals(Option<(tg::Principal, tg::Principal)>),
	Secret(Option<crate::secret::Secret>),
	Tag(Option<crate::tag::Tag>),
	Tags {
		next: Option<Vec<u8>>,
		tags: Vec<tg::tag::Id>,
	},
}

impl Output {
	pub fn into_bool(self) -> tg::Result<bool> {
		let Self::Bool(value) = self else {
			return Err(tg::error!("received a non-boolea verification fact"));
		};

		Ok(value)
	}

	pub fn into_permissions(self) -> tg::Result<(Option<Vec<u8>>, Vec<crate::permission::Fact>)> {
		let Self::Permissions { next, permissions } = self else {
			return Err(tg::error!("received a non-permission verification fact"));
		};

		Ok((next, permissions))
	}

	pub fn into_group(self) -> tg::Result<Option<crate::group::Group>> {
		let Self::Group(group) = self else {
			return Err(tg::error!("received a non-group verification fact"));
		};

		Ok(group)
	}

	pub fn into_id(self) -> tg::Result<Option<tg::Id>> {
		let Self::Id(id) = self else {
			return Err(tg::error!("received a non-ID verification fact"));
		};

		Ok(id)
	}

	pub fn into_ids(self) -> tg::Result<(Option<Vec<u8>>, Vec<tg::Id>)> {
		let Self::Ids { ids, next } = self else {
			return Err(tg::error!("received a non-ID-page verification fact"));
		};

		Ok((next, ids))
	}

	pub fn into_member_groups(self) -> tg::Result<(Option<Vec<u8>>, Vec<tg::group::Id>)> {
		let Self::MemberGroups { groups, next } = self else {
			return Err(tg::error!("received a non-member-group verification fact"));
		};

		Ok((next, groups))
	}

	pub fn into_member_organizations(
		self,
	) -> tg::Result<(Option<Vec<u8>>, Vec<tg::organization::Id>)> {
		let Self::MemberOrganizations {
			next,
			organizations,
		} = self
		else {
			return Err(tg::error!(
				"received a non-member-organization verification fact"
			));
		};

		Ok((next, organizations))
	}

	pub fn into_object_processes(
		self,
	) -> tg::Result<(
		Option<Vec<u8>>,
		Vec<(tg::process::Id, crate::process::object::Kind)>,
	)> {
		let Self::ObjectProcesses { next, processes } = self else {
			return Err(tg::error!(
				"received a non-object-process verification fact"
			));
		};

		Ok((next, processes))
	}

	pub fn into_process(self) -> tg::Result<Option<crate::process::Process>> {
		let Self::Process(process) = self else {
			return Err(tg::error!("received a non-process verification fact"));
		};

		Ok(process)
	}

	pub fn into_process_object_kinds(self) -> tg::Result<Vec<crate::process::object::Kind>> {
		let Self::ProcessObjectKinds(kinds) = self else {
			return Err(tg::error!(
				"received a non-process-object-kind verification fact"
			));
		};

		Ok(kinds)
	}

	pub fn into_process_objects(
		self,
	) -> tg::Result<(
		Option<Vec<u8>>,
		Vec<(tg::object::Id, crate::process::object::Kind)>,
	)> {
		let Self::ProcessObjects { next, objects } = self else {
			return Err(tg::error!(
				"received a non-process-object verification fact"
			));
		};

		Ok((next, objects))
	}

	pub fn into_sandbox_principals(self) -> tg::Result<Option<(tg::Principal, tg::Principal)>> {
		let Self::SandboxPrincipals(principals) = self else {
			return Err(tg::error!(
				"received a non-sandbox-principals verification fact"
			));
		};

		Ok(principals)
	}

	pub fn into_secret(self) -> tg::Result<Option<crate::secret::Secret>> {
		let Self::Secret(secret) = self else {
			return Err(tg::error!("received a non-secret verification fact"));
		};

		Ok(secret)
	}

	pub fn into_tag(self) -> tg::Result<Option<crate::tag::Tag>> {
		let Self::Tag(tag) = self else {
			return Err(tg::error!("received a non-tag verification fact"));
		};

		Ok(tag)
	}
}
