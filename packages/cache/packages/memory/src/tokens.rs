use {crate::Cache, tangram_cache::object::tokens::Key, tangram_client::prelude::*};

impl Cache {
	pub async fn clean_object_tokens(&self, now: i64, limit: usize) -> tg::Result<()> {
		let mut state = self.state();
		for _ in 0..limit {
			if state
				.object_tokens
				.first_key_value()
				.is_none_or(|((expiration, _), _)| *expiration >= now)
			{
				break;
			}
			state.object_tokens.pop_first();
		}
		Ok(())
	}

	pub async fn put_object_tokens(&self, key: Key, value: Vec<u8>) -> tg::Result<()> {
		self.state()
			.object_tokens
			.insert((key.expires_at, key.key), value);
		Ok(())
	}

	pub async fn try_get_object_tokens(&self, key: Key) -> tg::Result<Option<Vec<u8>>> {
		Ok(self
			.state()
			.object_tokens
			.get(&(key.expires_at, key.key))
			.cloned())
	}
}
