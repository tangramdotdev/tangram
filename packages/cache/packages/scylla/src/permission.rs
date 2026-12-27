use {
	crate::{Cache, queue::prepare},
	futures::{StreamExt as _, TryStreamExt as _, stream},
	tangram_cache::permission::{Entry, Key, Write},
	tangram_client::prelude::*,
};

pub(super) struct Statements {
	delete_principal: scylla::statement::prepared::PreparedStatement,
	get: scylla::statement::prepared::PreparedStatement,
	put: scylla::statement::prepared::PreparedStatement,
}

#[derive(tangram_serialize::Deserialize, tangram_serialize::Serialize)]
struct Permissions {
	#[tangram_serialize(id = 0)]
	condition: Option<tangram_cache::permission::Condition>,

	#[tangram_serialize(id = 1)]
	permissions: Vec<tg::authorization::Permission>,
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
		let principal = tangram_serialize::to_vec(&key.principal)
			.map_err(|error| tg::error!(!error, "failed to serialize the permission key"))?;
		let pager = self
			.session
			.execute_iter(
				self.statements.permission.get.clone(),
				(principal, key.resource.to_bytes().to_vec()),
			)
			.await
			.map_err(crate::error::pager)
			.map_err(|error| tg::error!(!error, "failed to get the permissions"))?;
		let mut rows = pager
			.rows_stream::<(Vec<u8>, i64)>()
			.map_err(|error| tg::error!(!error, "failed to get the permission rows"))?;
		let mut entries = Vec::new();
		while let Some((bytes, expires_at)) = rows
			.try_next()
			.await
			.map_err(crate::error::row)
			.map_err(|error| tg::error!(!error, "failed to read a permission row"))?
		{
			if expires_at <= now {
				continue;
			}
			let Permissions {
				condition,
				permissions,
			} = tangram_serialize::from_slice(&bytes)
				.map_err(|error| tg::error!(!error, "failed to deserialize the permission"))?;
			let entry = Entry {
				condition,
				expires_at,
				permissions,
			};
			entries.push(entry);
		}
		Ok(entries)
	}

	pub async fn write_permissions_batch(&self, entries: Vec<Write>, now: i64) -> tg::Result<()> {
		stream::iter(entries)
			.map(Ok)
			.try_for_each_concurrent(self.object_concurrency, |write| {
				self.write_permission(write, now)
			})
			.await?;
		Ok(())
	}

	async fn write_permission(&self, write: Write, now: i64) -> tg::Result<()> {
		let statements = &self.statements.permission;
		let (key, entry) = match write {
			Write::DeletePrincipal(principal) => {
				let principal = tangram_serialize::to_vec(&principal)
					.map_err(|error| tg::error!(!error, "failed to serialize the principal"))?;
				self.session
					.execute_unpaged(&statements.delete_principal, (principal,))
					.await
					.map_err(crate::error::execution)
					.map_err(|error| {
						tg::error!(!error, "failed to delete the principal's permissions")
					})?;
				return Ok(());
			},
			Write::Put(key, entry) => (key, entry),
		};
		if entry.expires_at <= now {
			return Ok(());
		}
		let principal = tangram_serialize::to_vec(&key.principal)
			.map_err(|error| tg::error!(!error, "failed to serialize the principal"))?;
		let resource = key.resource.to_bytes().to_vec();
		let value = Permissions {
			condition: entry.condition,
			permissions: entry.permissions,
		};
		let bytes = tangram_serialize::to_vec(&value)
			.map_err(|error| tg::error!(!error, "failed to serialize the permissions"))?;
		let hash = blake3::hash(&bytes).as_bytes().to_vec();

		let time_to_live = i32::try_from(entry.expires_at.saturating_sub(now))
			.map_err(|error| tg::error!(!error, "invalid permission ttl"))?;
		self.session
			.execute_unpaged(
				&statements.put,
				(
					principal,
					resource,
					hash,
					bytes,
					entry.expires_at,
					time_to_live,
				),
			)
			.await
			.map_err(crate::error::execution)
			.map_err(|error| tg::error!(!error, "failed to put the permission"))?;
		Ok(())
	}
}

impl Statements {
	pub(super) async fn new(
		session: &scylla::client::session::Session,
		execution_profile: Option<&scylla::client::execution_profile::ExecutionProfileHandle>,
	) -> tg::Result<Self> {
		let mut delete_principal =
			prepare(session, "delete from permissions where principal = ?").await?;
		let mut get = prepare(
			session,
			"select entry, expires_at from permissions where principal = ? and resource = ?",
		)
		.await?;
		let mut put = prepare(
			session,
			"insert into permissions (principal, resource, entry_hash, entry, expires_at) values (?, ?, ?, ?, ?) using ttl ?",
		)
		.await?;
		if let Some(handle) = execution_profile {
			delete_principal.set_execution_profile_handle(Some(handle.clone()));
			get.set_execution_profile_handle(Some(handle.clone()));
			put.set_execution_profile_handle(Some(handle.clone()));
		}
		Ok(Self {
			delete_principal,
			get,
			put,
		})
	}
}
