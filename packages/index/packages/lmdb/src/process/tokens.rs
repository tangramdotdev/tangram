use {
	crate::{Db, Index, Key as IndexKey, Kind, process::Key},
	foundationdb_tuple as fdbt, heed as lmdb,
	num_traits::ToPrimitive as _,
	tangram_client::prelude::*,
};

impl Index {
	pub async fn try_get_process_tokens(
		&self,
		key: tangram_index::process::tokens::Key,
	) -> tg::Result<Option<Vec<u8>>> {
		let request = tangram_index::read::Request::GetProcessTokens(key);
		let tangram_index::read::Response::GetProcessTokens(output) =
			self.send_read_request(request).await?
		else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(output)
	}

	pub(crate) fn read_process_tokens(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		key: &tangram_index::process::tokens::Key,
	) -> tg::Result<Option<Vec<u8>>> {
		let key = IndexKey::Process(Key::ProcessTokens(key.clone()));
		let key = Self::pack(subspace, &key);
		let bytes = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to read the process tokens"))?;
		Ok(bytes.map(<[u8]>::to_vec))
	}

	pub(crate) fn put_process_tokens(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::process::tokens::Put,
	) -> tg::Result<()> {
		let key = IndexKey::Process(Key::ProcessTokens(arg.key.clone()));
		let expiration = IndexKey::Process(Key::ProcessTokensExpiresAt {
			expires_at: arg.expires_at,
			key: arg.key.clone(),
		});
		for (key, value) in [(key, arg.value.as_slice()), (expiration, &[])] {
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, value)
				.map_err(|error| tg::error!(!error, "failed to put the process tokens"))?;
		}
		Ok(())
	}

	pub(crate) fn delete_expired_process_tokens(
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
		let prefix = Self::pack(subspace, &(Kind::ProcessTokensExpiresAt.to_i32().unwrap(),));
		let mut expired = Vec::new();
		let entries = db.prefix_iter(transaction, &prefix).map_err(|error| {
			tg::error!(!error, "failed to iterate the process token expirations")
		})?;
		for entry in entries.take(limit) {
			let (key, _) = entry
				.map_err(|error| tg::error!(!error, "failed to read a process token expiration"))?;
			let IndexKey::Process(Key::ProcessTokensExpiresAt { expires_at, key }) =
				Self::unpack(subspace, key)?
			else {
				return Err(tg::error!("unexpected key type"));
			};
			if expires_at >= now {
				break;
			}
			expired.push((expires_at, key));
		}

		for (expires_at, key) in &expired {
			let expiration = IndexKey::Process(Key::ProcessTokensExpiresAt {
				expires_at: *expires_at,
				key: key.clone(),
			});
			let key = IndexKey::Process(Key::ProcessTokens(key.clone()));
			for key in [key, expiration] {
				let key = Self::pack(subspace, &key);
				db.delete(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to delete the process tokens"))?;
			}
		}
		Ok(expired.len())
	}
}
