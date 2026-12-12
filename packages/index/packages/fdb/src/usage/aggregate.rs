use {
	crate::{Index, Key, Kind},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	futures::{TryStreamExt as _, future},
	num_traits::ToPrimitive as _,
	std::{collections::BTreeMap, ops::ControlFlow},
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
	pub(crate) async fn aggregate_usage_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::update::Arg,
	) -> tg::Result<ControlFlow<tangram_index::update::Output, fdb::FdbError>> {
		let current_hour = arg.now.as_second().div_euclid(60 * 60) * 60 * 60;
		let delta_cutoff = delta_cutoff(arg.now, arg.delta_time_to_live)?;
		let mut count = 0;
		while count < arg.batch_size {
			// Read the earliest pending hour for each account in each partition, including any hours queued by the previous round.
			let mut candidates = BTreeMap::new();
			let mut remaining = arg.batch_size - count;
			for partition in arg.partition_start..arg.partition_end {
				let start = Self::pack(
					subspace,
					&(Kind::UsageAggregation.to_i32().unwrap(), partition),
				);
				let end = Self::pack(
					subspace,
					&(
						Kind::UsageAggregation.to_i32().unwrap(),
						partition,
						current_hour,
					),
				);
				let range = fdb::RangeOption {
					limit: Some(remaining),
					mode: fdb::options::StreamingMode::Iterator,
					..fdb::RangeOption::from((start.as_slice(), end.as_slice()))
				};
				let mut entries = txn.get_ranges_keyvalues(range, false);
				while remaining > 0 {
					let result = entries.try_next().await;
					let Some(entry) = crate::retry!(result) else {
						break;
					};
					let Key::Usage(crate::usage::Key::Aggregation {
						account,
						hour,
						partition,
					}) = Self::unpack(subspace, entry.key())?
					else {
						return Err(tg::error!("unexpected key type"));
					};
					let std::collections::btree_map::Entry::Vacant(entry) =
						candidates.entry((partition, account))
					else {
						break;
					};
					entry.insert(hour);
					remaining -= 1;
				}
				if remaining == 0 {
					break;
				}
			}

			if candidates.is_empty() {
				break;
			}

			// Aggregate independent accounts concurrently. Each hour can change the next hour and the closing hour of its day.
			count += candidates.len();
			let futures = candidates.iter().map(|((partition, account), hour)| {
				Self::aggregate_pending_usage_hour_with_transaction(
					txn,
					subspace,
					account,
					*partition,
					*hour,
					delta_cutoff,
				)
			});
			for result in future::try_join_all(futures).await? {
				if let ControlFlow::Continue(error) = result {
					return Ok(ControlFlow::Continue(error));
				}
			}
		}
		let output = tangram_index::update::Output {
			count,
			processes_with_depth_exceeded: Vec::new(),
		};

		Ok(ControlFlow::Break(output))
	}

	/// Get whether an aggregation entry remains for an hour that ended before now.
	pub(crate) async fn contains_ended_usage_aggregation_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		now: jiff::Timestamp,
		partition_total: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let current_hour = now.as_second().div_euclid(60 * 60) * 60 * 60;
		let futures = (0..partition_total).map(|partition| {
			let start = Self::pack(
				subspace,
				&(Kind::UsageAggregation.to_i32().unwrap(), partition),
			);
			let end = Self::pack(
				subspace,
				&(
					Kind::UsageAggregation.to_i32().unwrap(),
					partition,
					current_hour,
				),
			);
			async move {
				let range = fdb::RangeOption {
					limit: Some(1),
					mode: fdb::options::StreamingMode::WantAll,
					..fdb::RangeOption::from((start.as_slice(), end.as_slice()))
				};
				let result = txn.get_range(&range, 1, true).await;
				let entries = crate::retry!(result);

				Ok::<_, tg::Error>(ControlFlow::Break(!entries.is_empty()))
			}
		});
		let results = future::try_join_all(futures).await?;
		let mut contains = false;
		for result in results {
			match result {
				ControlFlow::Break(value) => contains |= value,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}

		Ok(ControlFlow::Break(contains))
	}

	async fn aggregate_pending_usage_hour_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		partition: u64,
		hour: i64,
		delta_cutoff: i64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Drop late deltas for an hour that already has a total and whose earlier deltas may have expired, rather than recomputing its total without them.
		let period = tangram_index::usage::Period::from_kind_and_start(
			tangram_index::usage::PeriodKind::Hour,
			hour,
		)?;
		if period.end().as_second() <= delta_cutoff {
			let aggregate = crate::propagate!(
				Self::try_get_usage_aggregate_with_transaction(
					txn, subspace, account, partition, period,
				)
				.await
			);
			if aggregate.is_some() {
				crate::propagate!(
					Self::drop_usage_deltas_with_transaction(
						txn,
						subspace,
						account,
						hour,
						partition,
						delta_cutoff,
					)
					.await
				);
				return Ok(ControlFlow::Break(()));
			}
		}

		crate::propagate!(
			Self::aggregate_usage_hour_with_transaction(txn, subspace, account, hour, partition)
				.await
		);

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn aggregate_usage_hour_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<ControlFlow<tangram_index::usage::PartitionAggregate, fdb::FdbError>> {
		let period = tangram_index::usage::Period::from_kind_and_start(
			tangram_index::usage::PeriodKind::Hour,
			hour,
		)?;
		let (old, aggregate, adjustments) = crate::propagate!(
			Self::compute_usage_hour_with_transaction(txn, subspace, account, hour, partition)
				.await
		);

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
			txn.clear(&key);
			Self::add_usage_delta(txn, subspace, account, hour, kind, delta, partition);
			Self::add_usage_delta(txn, subspace, account, next, kind, reversal, partition);
			if next < end {
				let arg = tangram_index::usage::DeltaArg {
					account,
					at: next,
					delta,
					kind,
					partition,
				};
				Self::add_usage_delta_with_end(txn, subspace, arg, Some(end));
			}
		}

		Self::put_usage_aggregate_with_transaction(
			txn, subspace, account, partition, period, aggregate,
		);
		Self::clear_usage_aggregation_with_transaction(txn, subspace, account, hour, partition);

		let changed = aggregate != old;
		if storage_changed(old, aggregate) {
			Self::put_usage_aggregation_with_transaction(txn, subspace, account, next, partition);
		}
		let day = tangram_index::usage::Period::containing(
			tangram_index::usage::PeriodKind::Day,
			period.start(),
		);
		let closing_hour = tangram_index::usage::closing_hour(day)?;
		if hour == closing_hour {
			crate::propagate!(
				Self::aggregate_usage_day_with_transaction(
					txn, subspace, account, partition, day, hour,
				)
				.await
			);
		} else if changed {
			Self::put_usage_aggregation_with_transaction(
				txn,
				subspace,
				account,
				closing_hour,
				partition,
			);
		}

		Ok(ControlFlow::Break(aggregate))
	}

	/// Compute an hour's aggregate from the previous hour's aggregate and the hour's deltas, and return the hour's stored aggregate with it.
	pub(crate) async fn compute_usage_hour_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<
		ControlFlow<
			(
				tangram_index::usage::PartitionAggregate,
				tangram_index::usage::PartitionAggregate,
				Vec<PendingAdjustment>,
			),
			fdb::FdbError,
		>,
	> {
		let period = tangram_index::usage::Period::from_kind_and_start(
			tangram_index::usage::PeriodKind::Hour,
			hour,
		)?;
		let previous_period = hour
			.checked_sub(60 * 60)
			.map(|start| {
				tangram_index::usage::Period::from_kind_and_start(
					tangram_index::usage::PeriodKind::Hour,
					start,
				)
			})
			.transpose()?;

		// Read the hour's aggregate, the previous hour's aggregate, and the hour's deltas.
		let previous_future = async {
			let Some(period) = previous_period else {
				return Ok(ControlFlow::Break(None));
			};
			Self::try_get_usage_aggregate_with_transaction(
				txn, subspace, account, partition, period,
			)
			.await
		};
		let (old, previous, deltas) = futures::try_join!(
			Self::try_get_usage_aggregate_with_transaction(
				txn, subspace, account, partition, period,
			),
			previous_future,
			Self::get_usage_deltas_with_transaction(txn, subspace, account, hour, partition),
		)?;
		let old = match old {
			ControlFlow::Break(value) => value.unwrap_or_default(),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let previous = match previous {
			ControlFlow::Break(value) => value.unwrap_or_default(),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let deltas = match deltas {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};

		// Compute the hour's aggregate.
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

		Ok(ControlFlow::Break((old, aggregate, deltas.adjustments)))
	}

	pub(crate) async fn aggregate_usage_day_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
		hour: i64,
	) -> tg::Result<ControlFlow<tangram_index::usage::PartitionAggregate, fdb::FdbError>> {
		let (old, aggregate) = futures::try_join!(
			Self::try_get_usage_aggregate_with_transaction(
				txn, subspace, account, partition, period,
			),
			Self::sum_usage_children_with_transaction(txn, subspace, account, partition, period),
		)?;
		let old = match old {
			ControlFlow::Break(value) => value.unwrap_or_default(),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let aggregate = match aggregate {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		Self::put_usage_aggregate_with_transaction(
			txn, subspace, account, partition, period, aggregate,
		);

		for kind in [
			tangram_index::usage::PeriodKind::Week,
			tangram_index::usage::PeriodKind::Month,
		] {
			let parent = tangram_index::usage::Period::containing(kind, period.start());
			let closing_hour = tangram_index::usage::closing_hour(parent)?;
			if hour == closing_hour {
				crate::propagate!(
					Self::aggregate_usage_parent_with_transaction(
						txn, subspace, account, partition, parent,
					)
					.await
				);
			} else if aggregate != old {
				Self::put_usage_aggregation_with_transaction(
					txn,
					subspace,
					account,
					closing_hour,
					partition,
				);
			}
		}

		Ok(ControlFlow::Break(aggregate))
	}

	pub(crate) async fn aggregate_usage_parent_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
	) -> tg::Result<ControlFlow<tangram_index::usage::PartitionAggregate, fdb::FdbError>> {
		let aggregate = crate::propagate!(
			Self::sum_usage_children_with_transaction(txn, subspace, account, partition, period,)
				.await
		);
		Self::put_usage_aggregate_with_transaction(
			txn, subspace, account, partition, period, aggregate,
		);

		Ok(ControlFlow::Break(aggregate))
	}

	pub(crate) async fn try_get_usage_aggregate_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
	) -> tg::Result<ControlFlow<Option<tangram_index::usage::PartitionAggregate>, fdb::FdbError>>
	{
		let key = Key::Usage(crate::usage::Key::Aggregate {
			account: account.clone(),
			partition,
			period,
		});
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let aggregate = crate::retry!(result)
			.map(|bytes| tangram_index::usage::deserialize_aggregate(&bytes))
			.transpose()?;

		Ok(ControlFlow::Break(aggregate))
	}

	pub(crate) async fn contains_usage_aggregation_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let key = Key::Usage(crate::usage::Key::Aggregation {
			account: account.clone(),
			hour,
			partition,
		});
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let contains = crate::retry!(result).is_some();

		Ok(ControlFlow::Break(contains))
	}

	pub(crate) fn put_usage_aggregate_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
		aggregate: tangram_index::usage::PartitionAggregate,
	) {
		let key = Key::Usage(crate::usage::Key::Aggregate {
			account: account.clone(),
			partition,
			period,
		});
		let key = Self::pack(subspace, &key);
		let value = tangram_index::usage::serialize_aggregate(&aggregate);
		txn.set(&key, &value);
	}

	pub(crate) fn put_usage_aggregation_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) {
		let key = Key::Usage(crate::usage::Key::Aggregation {
			account: account.clone(),
			hour,
			partition,
		});
		let key = Self::pack(subspace, &key);
		txn.set(&key, &[]);
	}

	fn clear_usage_aggregation_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) {
		let key = Key::Usage(crate::usage::Key::Aggregation {
			account: account.clone(),
			hour,
			partition,
		});
		let key = Self::pack(subspace, &key);
		txn.clear(&key);
	}

	async fn drop_usage_deltas_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
		delta_cutoff: i64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Read the deltas, so that the error names the dropped usage.
		let deltas = crate::propagate!(
			Self::get_usage_deltas_with_transaction(txn, subspace, account, hour, partition).await
		);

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
				Self::add_usage_delta_with_end(txn, subspace, arg, Some(end));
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
		let (begin, end) = fdbt::Subspace::from_bytes(prefix).range();
		txn.clear_range(&begin, &end);
		Self::clear_usage_aggregation_with_transaction(txn, subspace, account, hour, partition);

		tracing::error!(
			account = %account.id(),
			hour,
			?deltas,
			"dropped late usage because the hour's earlier usage deltas may have expired"
		);

		Ok(ControlFlow::Break(()))
	}

	async fn get_usage_deltas_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		hour: i64,
		partition: u64,
	) -> tg::Result<ControlFlow<Deltas, fdb::FdbError>> {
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
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&fdbt::Subspace::from_bytes(prefix))
		};
		let mut entries = txn.get_ranges_keyvalues(range, false);
		let mut deltas = Deltas::default();
		loop {
			let result = entries.try_next().await;
			let Some(entry) = crate::retry!(result) else {
				break;
			};
			let Key::Usage(crate::usage::Key::Delta { end, kind, .. }) =
				Self::unpack(subspace, entry.key())?
			else {
				return Err(tg::error!("unexpected key type"));
			};
			let value = i64::from_le_bytes(
				entry
					.value()
					.try_into()
					.map_err(|_| tg::error!("invalid usage delta"))?,
			);
			if let Some(end) = end {
				let key = entry.key().to_vec();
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

		Ok(ControlFlow::Break(deltas))
	}

	async fn sum_usage_children_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		partition: u64,
		period: tangram_index::usage::Period,
	) -> tg::Result<ControlFlow<tangram_index::usage::PartitionAggregate, fdb::FdbError>> {
		let children = tangram_index::usage::children(period)?;
		let results = future::try_join_all(children.into_iter().map(|child| {
			Self::try_get_usage_aggregate_with_transaction(txn, subspace, account, partition, child)
		}))
		.await?;
		let mut aggregate = tangram_index::usage::PartitionAggregate::default();
		for result in results {
			let child = match result {
				ControlFlow::Break(value) => value.unwrap_or_default(),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			aggregate.checked_add(child)?;
		}

		Ok(ControlFlow::Break(aggregate))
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
