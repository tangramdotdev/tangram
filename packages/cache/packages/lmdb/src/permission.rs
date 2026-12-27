use {
	crate::{Cache, Db, read, request},
	foundationdb_tuple::TuplePack as _,
	heed as lmdb,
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
		let Some(value) = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the permissions"))?
		else {
			return Ok(Vec::new());
		};
		let mut entries = tangram_serialize::from_slice::<Vec<Entry>>(value)
			.map_err(|error| tg::error!(!error, "failed to deserialize the permissions"))?;
		entries.retain(|entry| entry.expires_at > now);
		Ok(entries)
	}

	pub async fn get_failed_syncs_batch(
		&self,
		syncs: Vec<tg::sync::Key>,
		now: i64,
	) -> tg::Result<Vec<Option<i64>>> {
		let request = read::Request::GetFailedSyncsBatch(syncs, now);
		let response = self.send_read_request(request).await?;
		let read::Response::GetFailedSyncsBatch(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(output)
	}

	pub(super) fn get_failed_sync_with_transaction(
		db: &Db,
		transaction: &lmdb::RoTxn<'_>,
		sync: &tg::sync::Key,
		now: i64,
	) -> tg::Result<Option<i64>> {
		let key = failed_sync_key(sync)?;
		let Some(value) = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the failed sync"))?
		else {
			return Ok(None);
		};
		let expires_at = tangram_serialize::from_slice::<i64>(value)
			.map_err(|error| tg::error!(!error, "failed to deserialize the failed sync"))?;
		Ok(Some(expires_at).filter(|expires_at| *expires_at > now))
	}

	pub async fn write_permissions_batch(&self, entries: Vec<Write>, now: i64) -> tg::Result<()> {
		let request = request::Request::WritePermissionsBatch(entries, now);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub(super) fn write_permission_with_transaction(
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
					db.delete(transaction, &key)
						.map_err(|error| tg::error!(!error, "failed to delete the permissions"))?;
				}
				return Ok(());
			},
			Write::Put(key, entry) => (key, entry),
			Write::PutFailedSync(sync, expires_at) => {
				let key = failed_sync_key(&sync)?;
				let value = tangram_serialize::to_vec(&expires_at)
					.map_err(|error| tg::error!(!error, "failed to serialize the failed sync"))?;
				db.put(transaction, &key, &value)
					.map_err(|error| tg::error!(!error, "failed to put the failed sync"))?;
				return Ok(());
			},
		};
		if entry.expires_at <= now {
			return Ok(());
		}
		let mut entries = Self::get_permissions_with_transaction(db, transaction, &key, now)?;
		entry.merge_into(&mut entries);
		let key = permission_key(&key)?;
		let value = tangram_serialize::to_vec(&entries)
			.map_err(|error| tg::error!(!error, "failed to serialize the permissions"))?;
		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, "failed to put the permissions"))?;
		Ok(())
	}
}

fn failed_sync_key(sync: &tg::sync::Key) -> tg::Result<Vec<u8>> {
	let bytes = tangram_serialize::to_vec(sync)
		.map_err(|error| tg::error!(!error, "failed to serialize the sync"))?;
	Ok(crate::Key::FailedSync(&bytes).pack_to_vec())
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
