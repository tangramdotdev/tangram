use {crate::Cache, tangram_cache::object::tokens::Key, tangram_client::prelude::*};

impl Cache {
	pub async fn clean_object_tokens(&self, now: i64, limit: usize) -> tg::Result<()> {
		let request = crate::request::Request::CleanObjectTokens(now, limit);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub(super) fn clean_object_tokens_with_transaction(
		db: &crate::Db,
		transaction: &mut heed::RwTxn<'_>,
		now: i64,
		limit: usize,
	) -> tg::Result<()> {
		let prefix = Key::expiration_prefix();
		let mut keys = Vec::new();
		for entry in db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| {
				tg::error!(
					!error,
					"failed to iterate over the object token expirations"
				)
			})?
			.take(limit)
		{
			let (expiration, _) = entry.map_err(|error| {
				tg::error!(!error, "failed to read the object token expiration")
			})?;
			let Some(key) = Key::expired(expiration, now)? else {
				break;
			};
			keys.push(key);
			keys.push(expiration.to_vec());
		}
		for key in keys {
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the object tokens"))?;
		}
		Ok(())
	}

	pub async fn put_object_tokens(&self, key: Key, value: Vec<u8>) -> tg::Result<()> {
		let request = crate::request::Request::PutObjectTokens(key, value);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub async fn try_get_object_tokens(&self, key: Key) -> tg::Result<Option<Vec<u8>>> {
		let request = crate::read::Request::TryGetObjectTokens(key);
		let crate::read::Response::TryGetObjectTokens(output) =
			self.send_read_request(request).await?
		else {
			return Err(tg::error!("received an unexpected read response"));
		};
		Ok(output)
	}
}
