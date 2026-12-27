#![allow(clippy::unnecessary_wraps)]

use {
	crate::{Index, Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) async fn delete_organizations_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		ids: &[tg::organization::Id],
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		for id in ids {
			let key = Key::Organization(crate::organization::Key::Organization(id.clone()));
			let key = Self::pack(subspace, &key);
			let result = txn.get(&key, false).await;
			let organization = crate::retry!(result)
				.map(|bytes| tangram_index::organization::Organization::deserialize(&bytes))
				.transpose()?;
			if let Some(organization) = organization {
				let node = tangram_index::list::Node {
					id: id.clone().into(),
					parent: None,
					specifier: organization.specifier.clone(),
				};
				crate::propagate!(Self::delete_node_with_transaction(txn, subspace, &node).await);
			}
			txn.clear(&key);
		}
		Ok(ControlFlow::Break(()))
	}

	pub(crate) fn delete_organization_members_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		args: &[tangram_index::organization::member::delete::Arg],
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		for arg in args {
			let key = Key::Organization(crate::organization::Key::OrganizationMember {
				organization: arg.organization.clone(),
				member: arg.member.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);

			let key = Key::Organization(crate::organization::Key::MemberOrganization {
				member: arg.member.clone(),
				organization: arg.organization.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);
		}
		Ok(ControlFlow::Break(()))
	}
}
