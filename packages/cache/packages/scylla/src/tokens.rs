use {
	crate::{Cache, queue::prepare},
	scylla::statement::prepared::PreparedStatement,
	tangram_cache::object::tokens::Key,
	tangram_client::prelude::*,
};

pub(super) struct Statements {
	delete: PreparedStatement,
	delete_expiration: PreparedStatement,
	expired: PreparedStatement,
	get: PreparedStatement,
	put: PreparedStatement,
	put_expiration: PreparedStatement,
}

impl Statements {
	pub(super) async fn new(session: &scylla::client::session::Session) -> tg::Result<Self> {
		let delete = prepare(session, "delete from object_tokens where authority = ?").await?;
		let delete_expiration = prepare(
			session,
			"delete from object_tokens_expiration where partition = ? and expires_at = ? and authority = ?",
		)
		.await?;
		let statement = "select expires_at, authority from object_tokens_expiration where partition = ? and expires_at < ? limit ?";
		let expired = prepare(session, statement).await?;
		let get = prepare(
			session,
			"select children from object_tokens where authority = ?",
		)
		.await?;
		let put = prepare(
			session,
			"insert into object_tokens (authority, children) values (?, ?)",
		)
		.await?;
		let put_expiration = prepare(
			session,
			"insert into object_tokens_expiration (partition, expires_at, authority) values (?, ?, ?)",
		)
		.await?;
		Ok(Self {
			delete,
			delete_expiration,
			expired,
			get,
			put,
			put_expiration,
		})
	}
}

impl Cache {
	pub async fn clean_object_tokens(&self, now: i64, limit: usize) -> tg::Result<()> {
		if limit == 0 {
			return Ok(());
		}
		let partition = crate::physical_partition(0, self.partition_offset)?;
		let limit = i32::try_from(limit)
			.map_err(|error| tg::error!(!error, "invalid object token batch size"))?;
		let statements = &self.statements.tokens;
		let result = self
			.session
			.execute_unpaged(&statements.expired, (partition, now, limit))
			.await
			.map_err(|error| tg::error!(!error, "failed to get the expired object tokens"))?
			.into_rows_result()
			.map_err(|error| tg::error!(!error, "failed to get the expiration rows"))?;
		let rows = result
			.rows::<(i64, &[u8])>()
			.map_err(|error| tg::error!(!error, "failed to read the expiration rows"))?;
		for row in rows {
			let (expiration, key) =
				row.map_err(|error| tg::error!(!error, "failed to read the expiration"))?;
			self.session
				.execute_unpaged(&statements.delete, (key,))
				.await
				.map_err(|error| tg::error!(!error, "failed to delete the object tokens"))?;
			self.session
				.execute_unpaged(&statements.delete_expiration, (partition, expiration, key))
				.await
				.map_err(|error| tg::error!(!error, "failed to delete the expiration"))?;
		}
		Ok(())
	}

	pub async fn put_object_tokens(&self, key: Key, value: Vec<u8>) -> tg::Result<()> {
		let partition = crate::physical_partition(0, self.partition_offset)?;
		let statements = &self.statements.tokens;
		self.session
			.execute_unpaged(
				&statements.put_expiration,
				(partition, key.expires_at, &key.key),
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to put the object token expiration"))?;
		self.session
			.execute_unpaged(&statements.put, (&key.key, value))
			.await
			.map_err(|error| tg::error!(!error, "failed to put the object tokens"))?;
		Ok(())
	}

	pub async fn try_get_object_tokens(&self, key: Key) -> tg::Result<Option<Vec<u8>>> {
		let result = self
			.session
			.execute_unpaged(&self.statements.tokens.get, (key.key,))
			.await
			.map_err(|error| tg::error!(!error, "failed to get the object tokens"))?
			.into_rows_result()
			.map_err(|error| tg::error!(!error, "failed to get the object token rows"))?;
		let row = result
			.maybe_first_row::<(Vec<u8>,)>()
			.map_err(|error| tg::error!(!error, "failed to read the object tokens"))?;
		Ok(row.map(|(value,)| value))
	}
}
