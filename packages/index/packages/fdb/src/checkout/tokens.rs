use {
	crate::{Index, Key as IndexKey, Kind, checkout::Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	futures::{StreamExt as _, pin_mut},
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_index::checkout::tokens::{Update, expires_at},
};

impl Index {
	pub(crate) async fn read_checkout_tokens(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		id: &tg::Id,
	) -> tg::Result<ControlFlow<tg::authorization::Tokens, fdb::FdbError>> {
		let key = IndexKey::Checkout(Key::CheckoutTokens(id.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let bytes = crate::retry!(result);
		let tokens = bytes
			.map(|bytes| {
				tangram_serialize::from_slice(bytes.as_ref()).map_err(|error| {
					tg::error!(!error, "failed to deserialize the checkout tokens")
				})
			})
			.transpose()?
			.unwrap_or_default();
		Ok(ControlFlow::Break(tokens))
	}

	pub(crate) async fn update_checkout_tokens(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		id: &tg::Id,
		update: Update<'_>,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Merge the tokens and remove the previous expiration.
		let mut tokens = crate::propagate!(Self::read_checkout_tokens(txn, subspace, id).await);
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
			txn.clear(&key);
		}

		// Store the remaining tokens and schedule their earliest expiration.
		let key = IndexKey::Checkout(Key::CheckoutTokens(id.clone()));
		let key = Self::pack(subspace, &key);
		if tokens.is_empty() {
			txn.clear(&key);
		} else {
			let value = tangram_serialize::to_vec(&tokens)
				.map_err(|error| tg::error!(!error, "failed to serialize the checkout tokens"))?;
			txn.set(&key, &value);
		}
		if previous != next
			&& let Some(expires_at) = next
		{
			let key = IndexKey::Checkout(Key::CheckoutTokensExpiresAt {
				expires_at,
				id: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.set(&key, &[]);
		}

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn delete_expired_checkout_tokens(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		now: i64,
		limit: usize,
	) -> tg::Result<ControlFlow<usize, fdb::FdbError>> {
		if limit == 0 {
			return Ok(ControlFlow::Break(0));
		}

		// Read the expiration keys in expiration order.
		let prefix = Self::pack(
			subspace,
			&(Kind::CheckoutTokensExpiresAt.to_i32().unwrap(),),
		);
		let range = fdb::RangeOption {
			limit: Some(limit),
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&fdbt::Subspace::from_bytes(prefix))
		};
		let entries = txn.get_ranges_keyvalues(range, false);
		pin_mut!(entries);
		let mut expired = Vec::new();
		while let Some(result) = entries.next().await {
			let entry = crate::retry!(result);
			let IndexKey::Checkout(Key::CheckoutTokensExpiresAt { expires_at, id }) =
				Self::unpack(subspace, entry.key())?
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
			crate::propagate!(
				Self::update_checkout_tokens(txn, subspace, id, Update::Expire(now)).await
			);
		}

		Ok(ControlFlow::Break(expired.len()))
	}
}
