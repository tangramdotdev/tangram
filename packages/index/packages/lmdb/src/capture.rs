use {
	crate::{Db, Index, Key, Kind},
	foundationdb_tuple as fdbt, heed as lmdb,
	num::ToPrimitive as _,
	std::ops::Bound,
	tangram_client::prelude::*,
	tangram_index::capture::{Captures, Entry, enqueue},
};

impl Index {
	/// Put the permissions, delegations, and capture that a resource's put carries, skipping a grant from a finished process to a process that it does not list as a child.
	pub(crate) fn put_captures_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		captures: &Captures,
	) -> tg::Result<()> {
		// Put the permissions.
		Self::put_permissions_with_transaction(db, subspace, transaction, &captures.permissions)?;

		let mut rejected = std::collections::BTreeSet::new();
		for (source, destination) in captures.process_grants() {
			if Self::try_get_process_accepts_child_with_transaction(
				db,
				subspace,
				transaction,
				&source,
				&destination,
			)? == Some(false)
			{
				rejected.insert((source, destination));
			}
		}
		// Put the delegations.
		for delegation in &captures.delegations {
			if !rejected.is_empty()
				&& delegation
					.process_grant()
					.is_some_and(|pair| rejected.contains(&pair))
			{
				continue;
			}
			Self::put_delegation_with_transaction(db, subspace, transaction, delegation)?;
		}

		// Enqueue the captures.
		for enqueue in &captures.enqueues {
			if !rejected.is_empty()
				&& enqueue
					.process_grant()
					.is_some_and(|pair| rejected.contains(&pair))
			{
				continue;
			}
			Self::enqueue_capture_with_transaction(db, subspace, transaction, enqueue)?;
		}

		Ok(())
	}

	pub(crate) fn enqueue_capture_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &enqueue::Arg,
	) -> tg::Result<()> {
		arg.validate()?;
		if !Self::capture_resource_current(db, subspace, transaction, arg)? {
			return Ok(());
		}
		let key = Self::pack(
			subspace,
			&Key::Capture {
				id: arg.id.clone(),
				partition: 0,
			},
		);
		let bytes = tangram_serialize::to_vec(arg)
			.map_err(|error| tg::error!(!error, "failed to encode a capture argument"))?;
		db.put(transaction, &key, &bytes)
			.map_err(|error| tg::error!(!error, "failed to enqueue a capture argument"))?;
		Ok(())
	}

	pub(crate) fn capture_batch_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		batch_size: usize,
		partition_start: u64,
		partition_end: u64,
	) -> tg::Result<Vec<Entry>> {
		if batch_size == 0 || partition_start >= partition_end {
			return Ok(Vec::new());
		}
		let begin = subspace.pack(&(Kind::Capture.to_i32().unwrap(), partition_start));
		let end = subspace.pack(&(Kind::Capture.to_i32().unwrap(), partition_end));
		let range = (
			Bound::Included(begin.as_slice()),
			Bound::Excluded(end.as_slice()),
		);
		let entries = db
			.range(transaction, &range)
			.map_err(|error| tg::error!(!error, "failed to read capture entrys"))?
			.take(batch_size)
			.map(|entry| {
				let (key, bytes) = entry
					.map_err(|error| tg::error!(!error, "failed to read a capture argument"))?;
				let Key::Capture { partition, .. } = Self::unpack(subspace, key)
					.map_err(|error| tg::error!(!error, "failed to decode a capture queue key"))?
				else {
					return Err(tg::error!("unexpected capture key"));
				};
				let arg = tangram_serialize::from_slice(bytes)
					.map_err(|error| tg::error!(!error, "failed to decode a capture argument"))?;
				Ok(Entry { arg, partition })
			})
			.collect::<tg::Result<Vec<_>>>()?;
		Ok(entries)
	}

	pub(crate) fn delete_capture_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::capture::delete::Arg,
	) -> tg::Result<()> {
		let key = Self::pack(
			subspace,
			&Key::Capture {
				id: arg.id.clone(),
				partition: arg.partition,
			},
		);
		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete a capture argument"))?;
		Ok(())
	}

	fn capture_resource_current(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		arg: &enqueue::Arg,
	) -> tg::Result<bool> {
		let Some(version) = &arg.version else {
			return Ok(true);
		};
		let id = tg::tag::Id::try_from(arg.resource.clone())?;
		let tag = Self::try_get_tag_with_transaction(db, subspace, transaction, &id)?;
		Ok(tag.is_some_and(|tag| tag.version == *version))
	}
}
