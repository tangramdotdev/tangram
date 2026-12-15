use {
	crate::{Db, Index, Key},
	foundationdb_tuple as fdbt, heed as lmdb,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) fn put_checkout(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::checkout::put::Arg,
	) -> tg::Result<()> {
		// Delete the existing checkout, so that a replaced dependency does not remain.
		if arg.replace {
			Self::delete_checkout(db, subspace, transaction, &arg.id)?;
		}

		// Merge the tokens for this checkout.
		if !arg.tokens.is_empty() {
			Self::update_checkout_tokens(
				db,
				subspace,
				transaction,
				&arg.id,
				tangram_index::checkout::tokens::Update::Put(arg),
			)?;
		}

		// Put the checkout.
		let key = Key::Checkout(crate::checkout::Key::Checkout(arg.id.clone()));
		let key = Self::pack(subspace, &key);

		let existing = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the checkout"))?
			.and_then(|bytes| tangram_index::checkout::Checkout::deserialize(bytes).ok());

		// Merge the existing checkout, keeping the larger put token and touch time.
		let put = existing
			.as_ref()
			.map_or(arg.put, |existing| existing.put.max(arg.put));
		let touched_at = existing.as_ref().map_or(arg.touched_at, |existing| {
			existing.touched_at.max(arg.touched_at)
		});

		let value = tangram_index::checkout::Checkout {
			put,
			reference_count: 0,
			touched_at,
		}
		.serialize()?;
		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, "failed to put the checkout"))?;

		for dependency in &arg.dependencies {
			let key = Key::Checkout(crate::checkout::Key::CheckoutDependency {
				checkout: arg.id.clone(),
				dependency: dependency.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to put the checkout dependency"))?;

			let key = Key::Checkout(crate::checkout::Key::DependencyCheckout {
				checkout: arg.id.clone(),
				dependency: dependency.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to put the dependency checkout"))?;
		}

		let key = crate::Key::Clean(crate::clean::Key::Checkout {
			id: arg.id.clone(),
			touched_at,
		});
		let key = Self::pack(subspace, &key);
		db.put(transaction, &key, &[])
			.map_err(|error| tg::error!(!error, "failed to put the clean key"))?;

		Ok(())
	}

	pub(crate) fn put_checkouts_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		args: &[tangram_index::checkout::put::Arg],
	) -> tg::Result<()> {
		for checkout in args {
			Self::put_checkout(db, subspace, transaction, checkout)?;
		}
		Ok(())
	}
}
