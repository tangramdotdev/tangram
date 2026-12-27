use {
	crate::{Cache, Db, Kind, read, request},
	foundationdb_tuple::{self as fdbt, TuplePack as _},
	heed as lmdb,
	num::ToPrimitive as _,
	tangram_cache::permission::{Entry, Key, Write},
	tangram_client::prelude::*,
};

impl Cache {
	pub async fn get_permissions_batch(
		&self,
		keys: Vec<Key>,
		now: i64,
	) -> tg::Result<Vec<Vec<Entry>>> {
		let request = read::Request::GetPermissionsBatch(keys, now);
		let response = self.send_read_request(request).await?;
		let read::Response::GetPermissionsBatch(entries) = response else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(entries)
	}

	pub(super) fn get_permissions_with_transaction(
		db: &Db,
		transaction: &lmdb::RoTxn<'_>,
		key: &Key,
		now: i64,
	) -> tg::Result<Vec<Entry>> {
		let key = permission_key(key)?;
		let mut entries = read_entries(db, transaction, &key)?;
		entries.retain(|entry| entry.expires_at > now);
		Ok(entries)
	}

	pub async fn write_permissions_batch(&self, entries: Vec<Write>, now: i64) -> tg::Result<()> {
		let request = request::Request::WritePermissionsBatch(entries, now);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub(super) fn write_permissions_batch_with_transaction(
		db: &Db,
		transaction: &mut lmdb::RwTxn<'_>,
		writes: Vec<Write>,
		now: i64,
	) -> tg::Result<()> {
		// Reclaim at least as many expired keys as the batch can add, if available.
		let limit = writes.len().max(64);
		let prefix = fdbt::pack(&(Kind::PermissionExpiration.to_i32().unwrap(),));
		let mut expired = Vec::new();
		for item in db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate the permission expirations"))?
			.take(limit)
		{
			let (key, _) =
				item.map_err(|error| tg::error!(!error, "failed to read a permission expiration"))?;
			let (_, expires_at, key): (i32, i64, Vec<u8>) = fdbt::unpack(key)
				.map_err(|error| tg::error!(!error, "failed to unpack a permission expiration"))?;
			if expires_at > now {
				break;
			}
			expired.push(key);
		}
		for key in expired {
			update_entries(db, transaction, &key, |entries| {
				entries.retain(|entry| entry.expires_at > now);
			})?;
		}

		// Apply the writes.
		for write in writes {
			Self::write_permission_with_transaction(db, transaction, write, now)?;
		}

		Ok(())
	}

	fn write_permission_with_transaction(
		db: &Db,
		transaction: &mut lmdb::RwTxn<'_>,
		write: Write,
		now: i64,
	) -> tg::Result<()> {
		let (key, entry) = match write {
			Write::DeletePrincipal(principal) => {
				let prefix = principal_prefix(&principal)?;
				let keys = db
					.prefix_iter(transaction, &prefix)
					.map_err(|error| tg::error!(!error, "failed to iterate the permissions"))?
					.map(|item| item.map(|(key, _)| key.to_vec()))
					.collect::<Result<Vec<_>, _>>()
					.map_err(|error| tg::error!(!error, "failed to read the permission keys"))?;
				for key in keys {
					update_entries(db, transaction, &key, Vec::clear)?;
				}
				return Ok(());
			},
			Write::Put(key, entry) => (key, entry),
		};
		if entry.expires_at <= now {
			return Ok(());
		}
		let key = permission_key(&key)?;
		update_entries(db, transaction, &key, |entries| {
			entries.retain(|entry| entry.expires_at > now);
			entry.merge_into(entries);
		})?;
		Ok(())
	}
}

fn read_entries(db: &Db, transaction: &lmdb::RoTxn<'_>, key: &[u8]) -> tg::Result<Vec<Entry>> {
	let Some(value) = db
		.get(transaction, key)
		.map_err(|error| tg::error!(!error, "failed to get the permissions"))?
	else {
		return Ok(Vec::new());
	};
	let entries = tangram_serialize::from_slice::<Vec<Entry>>(value)
		.map_err(|error| tg::error!(!error, "failed to deserialize the permissions"))?;
	Ok(entries)
}

fn update_entries(
	db: &Db,
	transaction: &mut lmdb::RwTxn<'_>,
	key: &[u8],
	update: impl FnOnce(&mut Vec<Entry>),
) -> tg::Result<()> {
	// Index only the earliest expiration for each permission key.
	let mut entries = read_entries(db, transaction, key)?;
	let before = entries.iter().map(|entry| entry.expires_at).min();
	update(&mut entries);
	let after = entries.iter().map(|entry| entry.expires_at).min();
	if before != after {
		if let Some(time) = before {
			let expiration = crate::Key::PermissionExpiration(time, key).pack_to_vec();
			db.delete(transaction, &expiration).map_err(|error| {
				tg::error!(!error, "failed to delete the permission expiration")
			})?;
		}
		if let Some(time) = after {
			let expiration = crate::Key::PermissionExpiration(time, key).pack_to_vec();
			db.put(transaction, &expiration, &[])
				.map_err(|error| tg::error!(!error, "failed to put the permission expiration"))?;
		}
	}

	// Save the remaining permissions.
	if entries.is_empty() {
		db.delete(transaction, key)
			.map_err(|error| tg::error!(!error, "failed to delete the permissions"))?;
	} else {
		let value = tangram_serialize::to_vec(&entries)
			.map_err(|error| tg::error!(!error, "failed to serialize the permissions"))?;
		db.put(transaction, key, &value)
			.map_err(|error| tg::error!(!error, "failed to put the permissions"))?;
	}

	Ok(())
}

fn permission_key(key: &Key) -> tg::Result<Vec<u8>> {
	let mut bytes = principal_prefix(&key.principal)?;
	bytes.extend_from_slice(&key.resource.to_bytes());
	Ok(bytes)
}

fn principal_prefix(principal: &tg::Principal) -> tg::Result<Vec<u8>> {
	let bytes = tangram_serialize::to_vec(principal)
		.map_err(|error| tg::error!(!error, "failed to serialize the principal"))?;
	Ok(crate::Key::Permission(&bytes).pack_to_vec())
}
