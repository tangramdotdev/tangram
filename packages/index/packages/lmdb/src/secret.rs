use {crate::Index, tangram_client::prelude::*};

mod delete;
mod get;
mod key;
mod put;

pub(super) use key::Key;

impl Index {
	pub async fn try_get_secrets(
		&self,
		ids: &[tg::secret::Id],
	) -> tg::Result<Vec<Option<tangram_index::secret::Secret>>> {
		if ids.is_empty() {
			return Ok(vec![]);
		}
		let request = tangram_index::read::Request::TryGetSecrets {
			ids: ids.to_owned(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::TryGetSecrets(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub async fn put_secrets(&self, args: &[tangram_index::secret::put::Arg]) -> tg::Result<()> {
		if args.is_empty() {
			return Ok(());
		}
		let items = args
			.iter()
			.cloned()
			.map(|arg| tangram_index::Write::PutSecret(Box::new(arg)))
			.collect();
		let arg = tangram_index::write::Arg { writes: items };
		self.write(arg).await??;

		Ok(())
	}

	pub async fn delete_secrets(&self, ids: &[tg::secret::Id]) -> tg::Result<()> {
		if ids.is_empty() {
			return Ok(());
		}
		let items = ids
			.iter()
			.map(|id| {
				let arg = tangram_index::secret::delete::Arg { id: id.clone() };
				tangram_index::Write::DeleteSecret(Box::new(arg))
			})
			.collect();
		let arg = tangram_index::write::Arg { writes: items };
		self.write(arg).await??;

		Ok(())
	}
}

impl tangram_index::secret::Index for Index {
	async fn try_get_secrets(
		&self,
		ids: &[tg::secret::Id],
	) -> tg::Result<Vec<Option<tangram_index::secret::Secret>>> {
		self.try_get_secrets(ids).await
	}

	async fn put_secrets(&self, args: &[tangram_index::secret::put::Arg]) -> tg::Result<()> {
		self.put_secrets(args).await
	}

	async fn delete_secrets(&self, ids: &[tg::secret::Id]) -> tg::Result<()> {
		self.delete_secrets(ids).await
	}
}
