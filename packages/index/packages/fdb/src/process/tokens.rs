use {
	crate::{Index, Key as IndexKey, Kind, process::Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	futures::{StreamExt as _, TryStreamExt as _, pin_mut},
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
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

	pub(crate) async fn read_process_tokens(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		key: &tangram_index::process::tokens::Key,
	) -> tg::Result<ControlFlow<Option<Vec<u8>>, fdb::FdbError>> {
		let key = IndexKey::Process(Key::ProcessTokens(key.clone()));
		let key = Self::pack(subspace, &key);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&fdbt::Subspace::from_bytes(key))
		};
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		if entries.is_empty() {
			return Ok(ControlFlow::Break(None));
		}
		let bytes = entries
			.iter()
			.flat_map(|entry| entry.value().iter().copied())
			.collect();
		Ok(ControlFlow::Break(Some(bytes)))
	}

	pub(crate) fn put_process_tokens(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::process::tokens::Put,
		fragment_size: usize,
	) {
		let key = IndexKey::Process(Key::ProcessTokens(arg.key.clone()));
		let expiration = IndexKey::Process(Key::ProcessTokensExpiresAt {
			expires_at: arg.expires_at,
			key: arg.key.clone(),
		});
		// Replace all the fragments, including any tail of a longer previous value.
		let prefix = fdbt::Subspace::from_bytes(Self::pack(subspace, &key));
		let (begin, end) = prefix.range();
		txn.clear_range(&begin, &end);
		for (position, fragment) in arg.value.chunks(fragment_size).enumerate() {
			let key = prefix.pack(&(position.to_i64().unwrap(),));
			txn.set(&key, fragment);
		}
		txn.set(&Self::pack(subspace, &expiration), &[]);
	}

	pub(crate) async fn delete_expired_process_tokens(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		now: i64,
		limit: usize,
	) -> tg::Result<ControlFlow<usize, fdb::FdbError>> {
		if limit == 0 {
			return Ok(ControlFlow::Break(0));
		}

		// Read the expiration keys in expiration order.
		let prefix = Self::pack(subspace, &(Kind::ProcessTokensExpiresAt.to_i32().unwrap(),));
		let range = fdb::RangeOption {
			limit: Some(limit),
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&fdbt::Subspace::from_bytes(prefix))
		};
		let entries = txn.get_ranges_keyvalues(range, false);
		pin_mut!(entries);
		let mut expired = Vec::new();
		while let Some(result) = entries.next().await {
			let entry = crate::retry!(result);
			let IndexKey::Process(Key::ProcessTokensExpiresAt { expires_at, key }) =
				Self::unpack(subspace, entry.key())?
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
			let prefix = fdbt::Subspace::from_bytes(Self::pack(subspace, &key));
			let (begin, end) = prefix.range();
			txn.clear_range(&begin, &end);
			txn.clear(&Self::pack(subspace, &expiration));
		}
		Ok(ControlFlow::Break(expired.len()))
	}
}
