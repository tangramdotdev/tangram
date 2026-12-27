#![allow(clippy::unnecessary_wraps)]

use {
	crate::{Index, Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) async fn put_users_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		args: &[tangram_index::user::put::Arg],
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		for arg in args {
			let key = Key::User(crate::user::Key::User(arg.id.clone()));
			let key = Self::pack(subspace, &key);
			let billing_ready = if let Some(billing_ready) = arg.billing_ready {
				billing_ready
			} else {
				let result = txn.get(&key, false).await;
				crate::retry!(result).map_or(Ok(false), |bytes| {
					tangram_index::user::User::deserialize(&bytes).map(|user| user.billing_ready)
				})?
			};
			let value = tangram_index::user::User {
				billing_ready,
				specifier: arg.specifier.clone(),
			}
			.serialize()?;
			txn.set(&key, &value);

			let node = tangram_index::list::Node {
				id: arg.id.clone().into(),
				parent: None,
				specifier: arg.specifier.clone(),
			};
			Self::put_node_with_transaction(txn, subspace, &node)?;
		}
		Ok(ControlFlow::Break(()))
	}
}
