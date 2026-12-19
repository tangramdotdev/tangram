use {
	crate::{Cache, Db, read, request},
	foundationdb_tuple::TuplePack as _,
	heed as lmdb,
	tangram_cache::permission::{Entry, Key},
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

	pub async fn put_permissions_batch(
		&self,
		entries: Vec<(Key, Entry)>,
		now: i64,
	) -> tg::Result<()> {
		let request = request::Request::PutPermissionsBatch(entries, now);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub(super) fn put_permission_with_transaction(
		db: &Db,
		transaction: &mut lmdb::RwTxn<'_>,
		key: &Key,
		entry: Entry,
		now: i64,
	) -> tg::Result<()> {
		if entry.expires_at <= now {
			return Ok(());
		}
		let mut entries = Self::get_permissions_with_transaction(db, transaction, key, now)?;
		entry.merge_into(&mut entries);
		let key = permission_key(key)?;
		let value = tangram_serialize::to_vec(&entries)
			.map_err(|error| tg::error!(!error, "failed to serialize the permissions"))?;
		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, "failed to put the permissions"))?;
		Ok(())
	}
}

fn permission_key(key: &Key) -> tg::Result<Vec<u8>> {
	let bytes = tangram_serialize::to_vec(key)
		.map_err(|error| tg::error!(!error, "failed to serialize the permission key"))?;
	let key = crate::Key::Permission(&bytes).pack_to_vec();
	Ok(key)
}
