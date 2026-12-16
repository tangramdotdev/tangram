use {
	crate::{Db, Index, Key as IndexKey, Kind, checkout::Key},
	foundationdb_tuple as fdbt, heed as lmdb,
	num_traits::ToPrimitive as _,
	tangram_client::prelude::*,
	tangram_index::checkout::tokens::{Update, expires_at},
};

impl Index {
	pub(crate) fn read_checkout_tokens(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		id: &tg::Id,
	) -> tg::Result<tg::authorization::Tokens> {
		let key = IndexKey::Checkout(Key::CheckoutTokens(id.clone()));
		let key = Self::pack(subspace, &key);
		let bytes = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to read the checkout tokens"))?;
		let tokens = bytes
			.map(|bytes| {
				tangram_serialize::from_slice(bytes).map_err(|error| {
					tg::error!(!error, "failed to deserialize the checkout tokens")
				})
			})
			.transpose()?
			.unwrap_or_default();
		Ok(tokens)
	}

	pub(crate) fn update_checkout_tokens(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::Id,
		update: Update<'_>,
	) -> tg::Result<()> {
		// Merge the tokens and remove the previous expiration.
		let mut tokens = Self::read_checkout_tokens(db, subspace, transaction, id)?;
		let previous = expires_at(&tokens);
		update.apply(&mut tokens);
		let next = expires_at(&tokens);
		if previous != next
			&& let Some(expires_at) = previous
		{
			let key = IndexKey::Checkout(Key::CheckoutTokensExpiresAt {
				expires_at,
				id: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to remove the checkout token key"))?;
		}

		// Store the remaining tokens and schedule their earliest expiration.
		let key = IndexKey::Checkout(Key::CheckoutTokens(id.clone()));
		let key = Self::pack(subspace, &key);
		if tokens.is_empty() {
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to remove the checkout token key"))?;
		} else {
			let value = tangram_serialize::to_vec(&tokens)
				.map_err(|error| tg::error!(!error, "failed to serialize the checkout tokens"))?;
			db.put(transaction, &key, &value)
				.map_err(|error| tg::error!(!error, "failed to write the checkout token key"))?;
		}
		if previous != next
			&& let Some(expires_at) = next
		{
			let key = IndexKey::Checkout(Key::CheckoutTokensExpiresAt {
				expires_at,
				id: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to write the checkout token key"))?;
		}

		Ok(())
	}

	pub(crate) fn delete_expired_checkout_tokens(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		now: i64,
		limit: usize,
	) -> tg::Result<usize> {
		if limit == 0 {
			return Ok(0);
		}

		// Collect the expired entries in expiration order.
		let prefix = Self::pack(
			subspace,
			&(Kind::CheckoutTokensExpiresAt.to_i32().unwrap(),),
		);
		let mut expired = Vec::new();
		let entries = db.prefix_iter(transaction, &prefix).map_err(|error| {
			tg::error!(!error, "failed to iterate the checkout token expirations")
		})?;
		for entry in entries.take(limit) {
			let (key, _) = entry.map_err(|error| {
				tg::error!(!error, "failed to read a checkout token expiration")
			})?;
			let IndexKey::Checkout(Key::CheckoutTokensExpiresAt { expires_at, id }) =
				Self::unpack(subspace, key)?
			else {
				return Err(tg::error!("unexpected key type"));
			};
			if expires_at >= now {
				break;
			}
			expired.push(id);
		}

		// Remove expired tokens and schedule the next expiration.
		for id in &expired {
			Self::update_checkout_tokens(db, subspace, transaction, id, Update::Expire(now))?;
		}

		Ok(expired.len())
	}
}
