use {
	crate::{Index, Key},
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	futures::TryStreamExt as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

#[derive(Default)]
struct Records {
	entries: Vec<(Key, Vec<u8>)>,
	next: u64,
	prefix: Option<Subspace>,
}

impl Index {
	/// Replace the complete range so a shorter value cannot leave stale fragments.
	pub(crate) fn put_value(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		key: &Key,
		value: &[u8],
		fragment_size: usize,
	) {
		let prefix = subspace.subspace(key);
		let (begin, end) = prefix.range();
		txn.clear_range(&begin, &end);
		for (key, fragment) in fragments(&prefix, value, fragment_size) {
			txn.set(&key, fragment);
		}
	}

	pub(crate) fn delete_value(txn: &fdb::Transaction, subspace: &Subspace, key: &Key) {
		let (begin, end) = subspace.subspace(key).range();
		txn.clear_range(&begin, &end);
	}

	/// Read one record directly from its range of numbered fragments.
	pub(crate) async fn try_get_value(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		key: &Key,
	) -> Result<Option<Vec<u8>>, fdb::FdbError> {
		let prefix = subspace.subspace(key);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&prefix)
		};
		txn.get_ranges_keyvalues(range, false)
			.try_fold(None::<Vec<u8>>, |mut value, entry| async move {
				value
					.get_or_insert_default()
					.extend_from_slice(entry.value());
				Ok(value)
			})
			.await
	}

	/// Recover an entire queue with one ordered scan, carrying the current record across page boundaries.
	pub(crate) async fn get_values(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		prefix: Vec<u8>,
	) -> tg::Result<ControlFlow<Vec<(Key, Vec<u8>)>, fdb::FdbError>> {
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		let entries = txn.get_ranges_keyvalues(range, false);
		futures::pin_mut!(entries);
		let mut records = Records::default();
		loop {
			let result = entries.try_next().await;
			let Some(entry) = crate::retry!(result) else {
				break;
			};
			records.push(subspace, entry.key(), entry.value())?;
		}

		Ok(ControlFlow::Break(records.entries))
	}
}

/// Write a fragment at position zero even for an empty request, so a missing record is distinct.
fn fragments<'a>(
	prefix: &'a Subspace,
	value: &'a [u8],
	fragment_size: usize,
) -> impl Iterator<Item = (Vec<u8>, &'a [u8])> {
	value
		.chunks(fragment_size)
		.chain(value.is_empty().then_some(value))
		.enumerate()
		.map(|(position, fragment)| {
			let key = prefix.pack(&(u64::try_from(position).unwrap(),));
			(key, fragment)
		})
}

impl Records {
	fn push(&mut self, subspace: &Subspace, key: &[u8], fragment: &[u8]) -> tg::Result<()> {
		let position = if let Some(prefix) = &self.prefix
			&& prefix.is_start_of(key)
		{
			let (position,) = Index::unpack(prefix, key)?;
			position
		} else {
			let (record, position): (Key, u64) = Index::unpack(subspace, key)?;
			self.prefix = Some(subspace.subspace(&record));
			self.entries.push((record, Vec::new()));
			self.next = 0;
			position
		};
		if position != self.next {
			return Err(tg::error!("missing an index value fragment"));
		}
		self.entries
			.last_mut()
			.unwrap()
			.1
			.extend_from_slice(fragment);
		self.next += 1;
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use {
		super::{Key, Records, Subspace, fragments},
		crate::Kind,
		tangram_client::prelude::*,
	};

	#[test]
	fn fragment_positions_preserve_the_process_data_layout() {
		let process = tg::process::Id::new();
		let key = Key::Process(crate::process::Key::ProcessData(process.clone()));
		let subspace = Subspace::from_bytes(b"instance");
		let prefix = subspace.subspace(&key);
		for position in [0_i64, 1, 255, 256, 65_536] {
			let expected =
				subspace.pack(&(Kind::ProcessData, process.to_bytes().as_ref(), position));
			assert_eq!(prefix.pack(&(u64::try_from(position).unwrap(),)), expected);
		}
	}

	#[test]
	fn recover_adjacent_requests_in_key_order_across_pages() {
		let subspace = Subspace::from_bytes(b"instance");
		let scheduler = tg::scheduler::Id::new();
		let mut ids = [
			tg::sandbox::Id::new(),
			tg::sandbox::Id::new(),
			tg::sandbox::Id::new(),
		];
		ids.sort();
		let requests = [vec![], (0..=255).cycle().take(600).collect(), vec![17]];
		let mut entries = Vec::new();
		for (sandbox, request) in ids.iter().zip(&requests) {
			let key = Key::Runner(crate::runner::Key::SchedulerSandboxData {
				sandbox: sandbox.clone(),
				scheduler: scheduler.clone(),
			});
			let prefix = subspace.subspace(&key);
			entries
				.extend(fragments(&prefix, request, 1).map(|(key, bytes)| (key, bytes.to_vec())));
		}
		entries.sort_by(|a, b| a.0.cmp(&b.0));
		let mut records = Records::default();
		for page in entries.chunks(31) {
			for (key, value) in page {
				records.push(&subspace, key, value).unwrap();
			}
		}
		assert_eq!(records.entries.len(), ids.len());
		for ((key, value), (id, request)) in records
			.entries
			.into_iter()
			.zip(ids.into_iter().zip(requests))
		{
			let Key::Runner(crate::runner::Key::SchedulerSandboxData { sandbox, .. }) = key else {
				panic!()
			};
			assert_eq!(sandbox, id);
			assert_eq!(value, request);
		}
	}
}
