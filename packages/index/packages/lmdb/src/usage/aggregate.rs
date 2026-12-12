use {
	crate::{Db, Index, Key, Kind},
	foundationdb_tuple as fdbt, heed as lmdb,
	num_traits::ToPrimitive as _,
	tangram_client::prelude::*,
};

#[derive(Debug, Default)]
struct Deltas {
	adjustments: Vec<PendingAdjustment>,
	object_count: i128,
	object_size: i128,
	process_count: i128,
	sandbox_count: i128,
	sandbox_cpu_consumption: i128,
	sandbox_cpu_reservation: i128,
	sandbox_memory_consumption: i128,
	sandbox_memory_reservation: i128,
	sandbox_storage_consumption: i128,
	sandbox_storage_reservation: i128,
}

#[derive(Debug)]
pub(crate) struct PendingAdjustment {
	delta: i64,
	end: i64,
	key: Vec<u8>,
	kind: tangram_index::usage::DeltaKind,
}

impl Index {
	pub(crate) fn aggregate_usage_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::update::Arg,
	) -> tg::Result<tangram_index::update::Output> {
		let current_hour = arg.now.as_second().div_euclid(60 * 60) * 60 * 60;
		let delta_cutoff = delta_cutoff(arg.now, arg.delta_time_to_live)?;
		let mut candidates = Vec::new();
		for partition in arg.partition_start..arg.partition_end {
			let prefix = Self::pack(
				subspace,
				&(Kind::UsageAggregation.to_i32().unwrap(), partition),
			);
			let entries = db
				.prefix_iter(transaction, &prefix)
				.map_err(|error| tg::error!(!error, "failed to iterate usage aggregations"))?;
			for entry in entries {
				if candidates.len() == arg.batch_size {
					break;
				}
				let (key, _) = entry
					.map_err(|error| tg::error!(!error, "failed to read a usage aggregation"))?;
				let Key::Usage(crate::usage::Key::Aggregation {
					account,
					hour,
					partition,
				}) = Self::unpack(subspace, key)?
				else {
					return Err(tg::error!("unexpected key type"));
				};
				if hour >= current_hour {
					break;
				}
				candidates.push((account, hour, partition));
			}
			if candidates.len() == arg.batch_size {
				break;
			}
		}

		let mut count = 0;
		for (account, _, partition) in &candidates {
			let limit = arg.batch_size - count;
			let value = Self::aggregate_usage_for_account_with_transaction(
				db,
				subspace,
				transaction,
				account,
				*partition,
				current_hour,
				delta_cutoff,
				Some(limit),
			)?;
			count += value;
			if count == arg.batch_size {
				break;
			}
		}
		let output = tangram_index::update::Output {
			count,
			processes_with_depth_exceeded: Vec::new(),
		};

		Ok(output)
	}

	/// Get whether an aggregation entry remains for an hour that ended before now.
	pub(crate) fn contains_ended_usage_aggregation_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		now: jiff::Timestamp,
	) -> tg::Result<bool> {
		let current_hour = now.as_second().div_euclid(60 * 60) * 60 * 60;
		let kind = Kind::UsageAggregation.to_i32().unwrap();
		let end = fdbt::Subspace::from_bytes(Self::pack(subspace, &(kind,)))
			.range()
			.1;

		// Read the first entry of each partition, which is the entry for its earliest hour.
		let mut next = 0u64;
		loop {
			let start = Self::pack(subspace, &(kind, next));
			let range = (
				std::ops::Bound::Included(start.as_slice()),
				std::ops::Bound::Excluded(end.as_slice()),
			);
			let entry = db
				.range(transaction, &range)
				.map_err(|error| tg::error!(!error, "failed to get the usage aggregations"))?
				.next()
				.transpose()
				.map_err(|error| tg::error!(!error, "failed to read a usage aggregation"))?;
			let Some((key, _)) = entry else {
				return Ok(false);
			};
			let Key::Usage(crate::usage::Key::Aggregation {
				hour, partition, ..
			}) = Self::unpack(subspace, key)?
			else {
				return Err(tg::error!("unexpected key type"));
			};
			if hour < current_hour {
				return Ok(true);
			}
			let Some(partition) = partition.checked_add(1) else {
				return Ok(false);
			};
			next = partition;
		}
	}

	#[allow(clippy::too_many_arguments)]
	pub(crate) fn aggregate_usage_for_account_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		partition: u64,
		end_hour: i64,
		delta_cutoff: i64,
		limit: Option<usize>,
	) -> tg::Result<usize> {
		let mut count = 0;
		loop {
			if limit.is_some_and(|limit| count == limit) {
				break;
			}
			let hour = Self::try_get_usage_aggregation_for_account_with_transaction(
				db,
				subspace,
				transaction,
				account,
				partition,
				end_hour,
			)?;
			let Some(hour) = hour else {
				break;
			};

			// Drop late deltas for an hour that already has a total and whose earlier deltas may have expired, rather than recomputing its total without them.
			let period = tangram_index::usage::Period::from_kind_and_start(
				tangram_index::usage::PeriodKind::Hour,
				hour,
			)?;
			if period.end().as_second() <= delta_cutoff
				&& Self::try_get_usage_aggregate_with_transaction(
					db,
					subspace,
					transaction,
					account,
					partition,
					period,
				)?
				.is_some()
			{
				Self::drop_usage_deltas_with_transaction(
					db,
					subspace,
					transaction,
					account,
					hour,
					partition,
					delta_cutoff,
				)?;
				count += 1;
				continue;
			}

			Self::aggregate_usage_hour_with_transaction(
				db,
				subspace,
				transaction,
				account,
				hour,
				partition,
			)?;
			count += 1;
		}

		Ok(count)
	}

	pub(crate) fn aggregate_usage_hour_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<tangram_index::usage::PartitionAggregate> {
		let period = tangram_index::usage::Period::from_kind_and_start(
			tangram_index::usage::PeriodKind::Hour,
			hour,
		)?;
		let (old, aggregate, adjustments) = Self::compute_usage_hour_with_transaction(
			db,
			subspace,
			transaction,
			account,
			hour,
			partition,
		)?;

		// Limit each correction to this hour so an expired intermediate total cannot leave an unmatched debit.
		let next = period.end().as_second();
		for PendingAdjustment {
			delta,
			end,
			key,
			kind,
		} in adjustments
		{
			let reversal = delta
				.checked_neg()
				.ok_or_else(|| tg::error!("the usage delta overflowed"))?;
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the storage adjustment"))?;
			for (at, delta) in [(hour, delta), (next, reversal)] {
				let arg = tangram_index::usage::DeltaArg {
					account,
					at,
					delta,
					kind,
					partition,
				};
				Self::add_usage_delta(db, subspace, transaction, arg)?;
			}
			if next < end {
				let arg = tangram_index::usage::DeltaArg {
					account,
					at: next,
					delta,
					kind,
					partition,
				};
				Self::add_usage_delta_with_end(db, subspace, transaction, arg, Some(end))?;
			}
		}

		Self::put_usage_aggregate_with_transaction(
			db,
			subspace,
			transaction,
			account,
			partition,
			period,
			aggregate,
		)?;
		Self::clear_usage_aggregation_with_transaction(
			db,
			subspace,
			transaction,
			account,
			hour,
			partition,
		)?;

		let changed = aggregate != old;
		if storage_changed(old, aggregate) {
			Self::put_usage_aggregation_with_transaction(
				db,
				subspace,
				transaction,
				account,
				next,
				partition,
			)?;
		}
		let day = tangram_index::usage::Period::containing(
			tangram_index::usage::PeriodKind::Day,
			period.start(),
		);
		let closing_hour = tangram_index::usage::closing_hour(day)?;
		if hour == closing_hour {
			Self::aggregate_usage_day_with_transaction(
				db,
				subspace,
				transaction,
				account,
				partition,
				day,
				hour,
			)?;
		} else if changed {
			Self::put_usage_aggregation_with_transaction(
				db,
				subspace,
				transaction,
				account,
				closing_hour,
				partition,
			)?;
		}

		Ok(aggregate)
	}

	/// Compute an hour's aggregate from the previous hour's aggregate and the hour's deltas, and return the hour's stored aggregate with it.
	pub(crate) fn compute_usage_hour_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<(
		tangram_index::usage::PartitionAggregate,
		tangram_index::usage::PartitionAggregate,
		Vec<PendingAdjustment>,
	)> {
		let period = tangram_index::usage::Period::from_kind_and_start(
			tangram_index::usage::PeriodKind::Hour,
			hour,
		)?;
		let old = Self::try_get_usage_aggregate_with_transaction(
			db,
			subspace,
			transaction,
			account,
			partition,
			period,
		)?
		.unwrap_or_default();
		let previous = match hour.checked_sub(60 * 60) {
			Some(start) => {
				let period = tangram_index::usage::Period::from_kind_and_start(
					tangram_index::usage::PeriodKind::Hour,
					start,
				)?;
				Self::try_get_usage_aggregate_with_transaction(
					db,
					subspace,
					transaction,
					account,
					partition,
					period,
				)?
				.unwrap_or_default()
			},
			None => tangram_index::usage::PartitionAggregate::default(),
		};
		let deltas = Self::get_usage_deltas_with_transaction(
			db,
			subspace,
			transaction,
			account,
			hour,
			partition,
		)?;
		let sandbox_cpu_reservation = u128::try_from(deltas.sandbox_cpu_reservation)
			.map_err(|_| tg::error!("the CPU reservation usage is out of range"))?;
		let sandbox_cpu_consumption = u128::try_from(deltas.sandbox_cpu_consumption)
			.map_err(|_| tg::error!("the sandbox CPU usage is out of range"))?;
		let sandbox_memory_consumption = u128::try_from(deltas.sandbox_memory_consumption)
			.map_err(|_| tg::error!("the sandbox memory usage is out of range"))?;
		let sandbox_memory_reservation = u128::try_from(deltas.sandbox_memory_reservation)
			.map_err(|_| tg::error!("the sandbox memory usage is out of range"))?;
		let sandbox_storage_consumption = u128::try_from(deltas.sandbox_storage_consumption)
			.map_err(|_| tg::error!("the sandbox memory usage is out of range"))?;
		let sandbox_storage_reservation = u128::try_from(deltas.sandbox_storage_reservation)
			.map_err(|_| tg::error!("the sandbox memory usage is out of range"))?;
		let aggregate = tangram_index::usage::PartitionAggregate {
			object_count: apply_delta(previous.object_count, deltas.object_count)?,
			object_size: apply_delta(previous.object_size, deltas.object_size)?,
			process_count: apply_delta(previous.process_count, deltas.process_count)?,
			sandbox_count: deltas.sandbox_count,
			sandbox_cpu_consumption,
			sandbox_cpu_reservation,
			sandbox_memory_consumption,
			sandbox_memory_reservation,
			sandbox_storage_consumption,
			sandbox_storage_reservation,
		};

		Ok((old, aggregate, deltas.adjustments))
	}

	pub(crate) fn aggregate_usage_day_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
		hour: i64,
	) -> tg::Result<tangram_index::usage::PartitionAggregate> {
		let old = Self::try_get_usage_aggregate_with_transaction(
			db,
			subspace,
			transaction,
			account,
			partition,
			period,
		)?
		.unwrap_or_default();
		let aggregate = Self::sum_usage_children_with_transaction(
			db,
			subspace,
			transaction,
			account,
			partition,
			period,
		)?;
		Self::put_usage_aggregate_with_transaction(
			db,
			subspace,
			transaction,
			account,
			partition,
			period,
			aggregate,
		)?;

		for kind in [
			tangram_index::usage::PeriodKind::Week,
			tangram_index::usage::PeriodKind::Month,
		] {
			let parent = tangram_index::usage::Period::containing(kind, period.start());
			let closing_hour = tangram_index::usage::closing_hour(parent)?;
			if hour == closing_hour {
				Self::aggregate_usage_parent_with_transaction(
					db,
					subspace,
					transaction,
					account,
					partition,
					parent,
				)?;
			} else if aggregate != old {
				Self::put_usage_aggregation_with_transaction(
					db,
					subspace,
					transaction,
					account,
					closing_hour,
					partition,
				)?;
			}
		}

		Ok(aggregate)
	}

	pub(crate) fn aggregate_usage_parent_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
	) -> tg::Result<tangram_index::usage::PartitionAggregate> {
		let aggregate = Self::sum_usage_children_with_transaction(
			db,
			subspace,
			transaction,
			account,
			partition,
			period,
		)?;
		Self::put_usage_aggregate_with_transaction(
			db,
			subspace,
			transaction,
			account,
			partition,
			period,
			aggregate,
		)?;

		Ok(aggregate)
	}

	pub(crate) fn try_get_usage_aggregate_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
	) -> tg::Result<Option<tangram_index::usage::PartitionAggregate>> {
		let key = Key::Usage(crate::usage::Key::Aggregate {
			account: account.clone(),
			partition,
			period,
		});
		let key = Self::pack(subspace, &key);
		let aggregate = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the usage aggregate"))?
			.map(tangram_index::usage::deserialize_aggregate)
			.transpose()?;

		Ok(aggregate)
	}

	pub(crate) fn contains_usage_aggregation_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<bool> {
		let key = Key::Usage(crate::usage::Key::Aggregation {
			account: account.clone(),
			hour,
			partition,
		});
		let key = Self::pack(subspace, &key);
		let contains = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the usage aggregation"))?
			.is_some();

		Ok(contains)
	}

	pub(crate) fn put_usage_aggregate_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
		aggregate: tangram_index::usage::PartitionAggregate,
	) -> tg::Result<()> {
		let key = Key::Usage(crate::usage::Key::Aggregate {
			account: account.clone(),
			partition,
			period,
		});
		let key = Self::pack(subspace, &key);
		let value = tangram_index::usage::serialize_aggregate(&aggregate);
		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, "failed to put the usage aggregate"))?;

		Ok(())
	}

	pub(crate) fn put_usage_aggregation_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<()> {
		let key = Key::Usage(crate::usage::Key::Aggregation {
			account: account.clone(),
			hour,
			partition,
		});
		let key = Self::pack(subspace, &key);
		db.put(transaction, &key, &[])
			.map_err(|error| tg::error!(!error, "failed to put the usage aggregation"))?;

		Ok(())
	}

	fn clear_usage_aggregation_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<()> {
		let key = Key::Usage(crate::usage::Key::Aggregation {
			account: account.clone(),
			hour,
			partition,
		});
		let key = Self::pack(subspace, &key);
		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete the usage aggregation"))?;

		Ok(())
	}

	fn drop_usage_deltas_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
		delta_cutoff: i64,
	) -> tg::Result<()> {
		// Read the deltas, so that the error names the dropped usage.
		let deltas = Self::get_usage_deltas_with_transaction(
			db,
			subspace,
			transaction,
			account,
			hour,
			partition,
		)?;

		// Resume adjustments in the first hour whose deltas are still retained.
		let at = delta_cutoff.div_euclid(3600) * 3600;
		for &PendingAdjustment {
			delta, end, kind, ..
		} in &deltas.adjustments
		{
			if at < end {
				let arg = tangram_index::usage::DeltaArg {
					account,
					at,
					delta,
					kind,
					partition,
				};
				Self::add_usage_delta_with_end(db, subspace, transaction, arg, Some(end))?;
			}
		}

		// Delete the deltas and the aggregation.
		let account_bytes = account.id().to_bytes();
		let prefix = Self::pack(
			subspace,
			&(
				Kind::UsageDelta.to_i32().unwrap(),
				partition,
				hour,
				account_bytes.as_ref(),
			),
		);
		let keys = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate the usage deltas"))?
			.map(|entry| {
				let (key, _) =
					entry.map_err(|error| tg::error!(!error, "failed to read a usage delta"))?;
				Ok(key.to_vec())
			})
			.collect::<tg::Result<Vec<_>>>()?;
		for key in keys {
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete a usage delta"))?;
		}
		Self::clear_usage_aggregation_with_transaction(
			db,
			subspace,
			transaction,
			account,
			hour,
			partition,
		)?;

		tracing::error!(
			account = %account.id(),
			hour,
			?deltas,
			"dropped late usage because the hour's earlier usage deltas may have expired"
		);

		Ok(())
	}

	fn get_usage_deltas_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<Deltas> {
		let account = account.id().to_bytes();
		let prefix = Self::pack(
			subspace,
			&(
				Kind::UsageDelta.to_i32().unwrap(),
				partition,
				hour,
				account.as_ref(),
			),
		);
		let entries = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate the usage deltas"))?;
		let mut deltas = Deltas::default();
		for entry in entries {
			let (key, value) =
				entry.map_err(|error| tg::error!(!error, "failed to read a usage delta"))?;
			let Key::Usage(crate::usage::Key::Delta { end, kind, .. }) =
				Self::unpack(subspace, key)?
			else {
				return Err(tg::error!("unexpected key type"));
			};
			let value = i64::from_le_bytes(
				value
					.try_into()
					.map_err(|_| tg::error!("invalid usage delta"))?,
			);
			if let Some(end) = end {
				let key = key.to_vec();
				let adjustment = PendingAdjustment {
					delta: value,
					end,
					key,
					kind,
				};
				deltas.adjustments.push(adjustment);
			}
			let value = i128::from(value);
			let target = match kind {
				tangram_index::usage::DeltaKind::ObjectCount => &mut deltas.object_count,
				tangram_index::usage::DeltaKind::ObjectSize => &mut deltas.object_size,
				tangram_index::usage::DeltaKind::ProcessCount => &mut deltas.process_count,
				tangram_index::usage::DeltaKind::SandboxCount => &mut deltas.sandbox_count,
				tangram_index::usage::DeltaKind::SandboxCpuConsumption => {
					&mut deltas.sandbox_cpu_consumption
				},
				tangram_index::usage::DeltaKind::SandboxCpuReservation => {
					&mut deltas.sandbox_cpu_reservation
				},
				tangram_index::usage::DeltaKind::SandboxMemoryConsumption => {
					&mut deltas.sandbox_memory_consumption
				},
				tangram_index::usage::DeltaKind::SandboxMemoryReservation => {
					&mut deltas.sandbox_memory_reservation
				},
				tangram_index::usage::DeltaKind::SandboxStorageConsumption => {
					&mut deltas.sandbox_storage_consumption
				},
				tangram_index::usage::DeltaKind::SandboxStorageReservation => {
					&mut deltas.sandbox_storage_reservation
				},
			};
			*target = target
				.checked_add(value)
				.ok_or_else(|| tg::error!("the usage delta overflowed"))?;
		}

		Ok(deltas)
	}

	fn try_get_usage_aggregation_for_account_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		partition: u64,
		end_hour: i64,
	) -> tg::Result<Option<i64>> {
		let prefix = Self::pack(
			subspace,
			&(Kind::UsageAggregation.to_i32().unwrap(), partition),
		);
		let entries = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate usage aggregations"))?;
		for entry in entries {
			let (key, _) =
				entry.map_err(|error| tg::error!(!error, "failed to read a usage aggregation"))?;
			let Key::Usage(crate::usage::Key::Aggregation {
				account: candidate,
				hour,
				..
			}) = Self::unpack(subspace, key)?
			else {
				return Err(tg::error!("unexpected key type"));
			};
			if hour >= end_hour {
				break;
			}
			if candidate == *account {
				return Ok(Some(hour));
			}
		}

		Ok(None)
	}

	fn sum_usage_children_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
	) -> tg::Result<tangram_index::usage::PartitionAggregate> {
		let mut aggregate = tangram_index::usage::PartitionAggregate::default();
		for child in tangram_index::usage::children(period)? {
			let child = Self::try_get_usage_aggregate_with_transaction(
				db,
				subspace,
				transaction,
				account,
				partition,
				child,
			)?
			.unwrap_or_default();
			aggregate.checked_add(child)?;
		}

		Ok(aggregate)
	}
}

/// Get the time at or before which an hour must end for its usage deltas to be eligible for expiration.
pub(crate) fn delta_cutoff(
	now: jiff::Timestamp,
	delta_time_to_live: std::time::Duration,
) -> tg::Result<i64> {
	let delta_time_to_live = i64::try_from(delta_time_to_live.as_secs())
		.map_err(|_| tg::error!("the usage delta ttl is out of range"))?;
	let cutoff = now.as_second().saturating_sub(delta_time_to_live);

	Ok(cutoff)
}

fn apply_delta(value: i128, delta: i128) -> tg::Result<i128> {
	let value = value
		.checked_add(delta)
		.ok_or_else(|| tg::error!("the usage value overflowed"))?;

	Ok(value)
}

fn storage_changed(
	left: tangram_index::usage::PartitionAggregate,
	right: tangram_index::usage::PartitionAggregate,
) -> bool {
	left.object_count != right.object_count
		|| left.object_size != right.object_size
		|| left.process_count != right.process_count
}
