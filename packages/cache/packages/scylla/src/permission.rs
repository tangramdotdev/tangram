use {
	crate::{Cache, queue::prepare},
	futures::{StreamExt as _, TryStreamExt as _, stream},
	tangram_cache::permission::{Entry, Key},
	tangram_client::prelude::*,
};

pub(super) struct Statements {
	get: scylla::statement::prepared::PreparedStatement,
	put: scylla::statement::prepared::PreparedStatement,
}

impl Cache {
	pub async fn get_permissions_batch(
		&self,
		keys: Vec<Key>,
		now: i64,
	) -> tg::Result<Vec<Vec<Entry>>> {
		let entries = stream::iter(keys)
			.map(|key| self.get_permissions(key, now))
			.buffered(self.object_concurrency)
			.try_collect()
			.await?;
		Ok(entries)
	}

	async fn get_permissions(&self, key: Key, now: i64) -> tg::Result<Vec<Entry>> {
		let key = tangram_serialize::to_vec(&key)
			.map_err(|error| tg::error!(!error, "failed to serialize the permission key"))?;
		let pager = self
			.session
			.execute_iter(self.statements.permission.get.clone(), (key,))
			.await
			.map_err(|error| tg::error!(!error, "failed to get the permissions"))?;
		let mut rows = pager
			.rows_stream::<(Vec<u8>,)>()
			.map_err(|error| tg::error!(!error, "failed to get the permission rows"))?;
		let mut entries = Vec::new();
		while let Some((bytes,)) = rows
			.try_next()
			.await
			.map_err(|error| tg::error!(!error, "failed to read a permission row"))?
		{
			let entry = tangram_serialize::from_slice::<Entry>(&bytes)
				.map_err(|error| tg::error!(!error, "failed to deserialize the permission"))?;
			if entry.expires_at > now {
				entry.merge_into(&mut entries);
			}
		}
		Ok(entries)
	}

	pub async fn put_permissions_batch(
		&self,
		entries: Vec<(Key, Entry)>,
		now: i64,
	) -> tg::Result<()> {
		stream::iter(entries)
			.map(Ok)
			.try_for_each_concurrent(self.object_concurrency, |(key, entry)| {
				self.put_permission(key, entry, now)
			})
			.await?;
		Ok(())
	}

	async fn put_permission(&self, key: Key, entry: Entry, now: i64) -> tg::Result<()> {
		if entry.expires_at <= now {
			return Ok(());
		}
		let time_to_live = i32::try_from(entry.expires_at.saturating_sub(now))
			.map_err(|error| tg::error!(!error, "invalid permission ttl"))?;
		let key = tangram_serialize::to_vec(&key)
			.map_err(|error| tg::error!(!error, "failed to serialize the permission key"))?;
		let proof = tangram_serialize::to_vec(&entry)
			.map_err(|error| tg::error!(!error, "failed to serialize the permission"))?;
		self.session
			.execute_unpaged(&self.statements.permission.put, (key, proof, time_to_live))
			.await
			.map_err(|error| tg::error!(!error, "failed to put the permission"))?;
		Ok(())
	}
}

impl Statements {
	pub(super) async fn new(
		session: &scylla::client::session::Session,
		execution_profile: Option<&scylla::client::execution_profile::ExecutionProfileHandle>,
	) -> tg::Result<Self> {
		let mut get = prepare(
			session,
			"select proof from permission_cache where principal_resource = ?",
		)
		.await?;
		let mut put = prepare(
			session,
			"insert into permission_cache (principal_resource, proof) values (?, ?) using ttl ?",
		)
		.await?;
		if let Some(handle) = execution_profile {
			get.set_execution_profile_handle(Some(handle.clone()));
			put.set_execution_profile_handle(Some(handle.clone()));
		}
		Ok(Self { get, put })
	}
}
