use {
	crate::{Index, Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	futures::future,
	num_traits::ToPrimitive as _,
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
};

impl Index {
	/// Touch the account's storage entry for the object, or put it with the permissions if it is missing.
	pub(crate) async fn touch_account_object(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::usage::storage::put::ObjectArg,
		permissions: Option<tg::authorization::permission::Set>,
		time_to_touch: std::time::Duration,
		partition_totals: crate::PartitionTotals,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let partition_total = partition_totals.cleaning;
		let key = Key::Usage(crate::usage::Key::AccountObject {
			account: arg.account.clone(),
			object: arg.object.clone(),
		});
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let Some(value) = crate::retry!(result) else {
			if let Some(permissions) = permissions {
				crate::propagate!(
					Self::put_account_object(
						txn,
						subspace,
						arg,
						partition_totals,
						Some(permissions),
						None,
						None,
					)
					.await
				);
			}
			return Ok(ControlFlow::Break(()));
		};
		let mut entry = tangram_index::usage::storage::Entry::deserialize(&value)?;
		let time_to_touch = i64::try_from(time_to_touch.as_secs()).unwrap();
		if arg.touched_at.saturating_sub(entry.touched_at) >= time_to_touch
			&& entry.touch(arg.touched_at)
		{
			txn.set(&key, &entry.serialize()?);
			if entry.reference_count == 0 {
				Self::put_account_object_clean_key(txn, subspace, arg, partition_total);
			}
		}

		Ok(ControlFlow::Break(()))
	}

	/// Touch the account's storage entry for the process, or put it with the permissions if it is missing.
	pub(crate) async fn touch_account_process(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::usage::storage::put::ProcessArg,
		permissions: Option<tg::authorization::permission::Set>,
		time_to_touch: std::time::Duration,
		partition_totals: crate::PartitionTotals,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let partition_total = partition_totals.cleaning;
		let key = Key::Usage(crate::usage::Key::AccountProcess {
			account: arg.account.clone(),
			process: arg.process.clone(),
		});
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let Some(value) = crate::retry!(result) else {
			if let Some(permissions) = permissions {
				crate::propagate!(
					Self::put_account_process(
						txn,
						subspace,
						arg,
						partition_totals,
						Some(permissions),
						None,
					)
					.await
				);
			}
			return Ok(ControlFlow::Break(()));
		};
		let mut entry = tangram_index::usage::storage::Entry::deserialize(&value)?;
		let time_to_touch = i64::try_from(time_to_touch.as_secs()).unwrap();
		if arg.touched_at.saturating_sub(entry.touched_at) >= time_to_touch
			&& entry.touch(arg.touched_at)
		{
			txn.set(&key, &entry.serialize()?);
			if entry.reference_count == 0 {
				Self::put_account_process_clean_key(txn, subspace, arg, partition_total);
			}
		}

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn enqueue_account_object_from_parents(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		object: &tg::object::Id,
		partition_total: u64,
		touched_at: i64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Read the parents, the processes, and the tag storage permissions.
		let resource = tg::Id::from(object.clone());
		let (parents, processes, tag_permissions) = futures::try_join!(
			crate::page::collect(|after| async move {
				Self::get_object_parents_page_with_transaction(
					txn,
					subspace,
					object,
					after.as_deref(),
					crate::page::PAGE_SIZE,
				)
				.await
			}),
			crate::page::collect(|after| async move {
				Self::get_object_processes_page_with_transaction(
					txn,
					subspace,
					object,
					after.as_deref(),
					crate::page::PAGE_SIZE,
				)
				.await
			}),
			Self::get_tag_storage_permissions_with_transaction(txn, subspace, &resource),
		)?;
		let parents = match parents {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let processes = match processes {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let tag_permissions = match tag_permissions {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};

		// Read the storage permissions that the parents and the processes grant to their accounts.
		let relatives = parents
			.into_iter()
			.map(|parent| (tg::Either::Left(parent), None))
			.chain(
				processes
					.into_iter()
					.map(|(process, kind)| (tg::Either::Right(process), Some(kind))),
			)
			.collect::<Vec<_>>();
		let relative_permissions = crate::propagate!(
			Self::get_relative_storage_permissions_with_transaction(txn, subspace, &relatives)
				.await
		);

		// Enqueue a usage put for each account.
		let accounts = Self::merge_account_storage_permissions(
			relative_permissions.into_iter().chain(tag_permissions),
		);
		for (account, permissions) in accounts {
			Self::enqueue_update_with_kind(
				txn,
				subspace,
				&tg::Either::Left(object.clone()),
				&crate::update::Kind::Usage(crate::update::UsageKind::Put {
					account,
					permissions,
					touched_at,
				}),
				crate::update::Source::Put,
				partition_total,
			);
		}

		Ok(ControlFlow::Break(()))
	}

	pub(crate) async fn enqueue_account_process_from_parents(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		process: &tg::process::Id,
		partition_total: u64,
		touched_at: i64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Read the parents and the tag storage permissions.
		let resource = tg::Id::from(process.clone());
		let (parents, tag_permissions) = futures::try_join!(
			crate::page::collect(|after| async move {
				Self::get_process_parents_page_with_transaction(
					txn,
					subspace,
					process,
					after.as_deref(),
					crate::page::PAGE_SIZE,
				)
				.await
			}),
			Self::get_tag_storage_permissions_with_transaction(txn, subspace, &resource),
		)?;
		let parents = match parents {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let tag_permissions = match tag_permissions {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};

		// Read the storage permissions that the parents grant to their accounts.
		let relatives = parents
			.into_iter()
			.map(|parent| (tg::Either::Right(parent), None))
			.collect::<Vec<_>>();
		let relative_permissions = crate::propagate!(
			Self::get_relative_storage_permissions_with_transaction(txn, subspace, &relatives)
				.await
		);

		// Enqueue a usage put for each account.
		let accounts = Self::merge_account_storage_permissions(
			relative_permissions.into_iter().chain(tag_permissions),
		);
		for (account, permissions) in accounts {
			Self::enqueue_update_with_kind(
				txn,
				subspace,
				&tg::Either::Right(process.clone()),
				&crate::update::Kind::Usage(crate::update::UsageKind::Put {
					account,
					permissions,
					touched_at,
				}),
				crate::update::Source::Put,
				partition_total,
			);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn get_relative_storage_permissions_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		relatives: &[(
			tg::Either<tg::object::Id, tg::process::Id>,
			Option<tangram_index::process::object::Kind>,
		)],
	) -> tg::Result<
		ControlFlow<
			Vec<(
				tangram_index::usage::Account,
				tg::authorization::permission::Set,
			)>,
			fdb::FdbError,
		>,
	> {
		// Read the accounts of every relative.
		let result = future::try_join_all(relatives.iter().map(|(id, _)| async move {
			match id {
				tg::Either::Left(object) => {
					Self::get_object_accounts_with_transaction(txn, subspace, object).await
				},
				tg::Either::Right(process) => {
					Self::get_process_accounts_with_transaction(txn, subspace, process).await
				},
			}
		}))
		.await;
		let mut pairs = Vec::new();
		for ((id, kind), accounts) in relatives.iter().zip(result?) {
			let accounts = match accounts {
				ControlFlow::Break(value) => value,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			for account in accounts {
				pairs.push((account, id, *kind));
			}
		}

		// Read the storage entry of every account and relative.
		let result = future::try_join_all(pairs.iter().map(|(account, id, _)| {
			Self::get_account_storage_entry_with_transaction(txn, subspace, account, id)
		}))
		.await;
		let mut output = Vec::new();
		for ((account, _, kind), entry) in pairs.into_iter().zip(result?) {
			let entry = match entry {
				ControlFlow::Break(value) => value,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			let Some(entry) = entry else {
				continue;
			};
			let permissions = match kind {
				None => tangram_index::usage::storage::child_permissions(entry.permissions),
				Some(kind) => {
					tangram_index::usage::storage::object_permissions(entry.permissions, kind)
				},
			};
			output.push((account, permissions));
		}

		Ok(ControlFlow::Break(output))
	}

	fn merge_account_storage_permissions(
		permissions: impl IntoIterator<
			Item = (
				tangram_index::usage::Account,
				tg::authorization::permission::Set,
			),
		>,
	) -> BTreeMap<tangram_index::usage::Account, tg::authorization::permission::Set> {
		let mut accounts = BTreeMap::new();
		for (account, permissions) in permissions {
			if permissions.is_empty() {
				continue;
			}
			accounts
				.entry(account)
				.and_modify(|current: &mut tg::authorization::permission::Set| {
					current.insert(permissions);
				})
				.or_insert(permissions);
		}
		accounts
	}

	pub(crate) async fn enqueue_account_process_relationships(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		process: &tg::process::Id,
		partition_total: u64,
		touched_at: i64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let accounts = crate::propagate!(
			Self::get_process_accounts_with_transaction(txn, subspace, process).await
		);
		for account in accounts {
			Self::enqueue_update_with_kind(
				txn,
				subspace,
				&tg::Either::Right(process.clone()),
				&crate::update::Kind::Usage(crate::update::UsageKind::Propagate {
					account,
					touched_at,
				}),
				crate::update::Source::Put,
				partition_total,
			);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn get_object_accounts_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		object: &tg::object::Id,
	) -> tg::Result<ControlFlow<Vec<tangram_index::usage::Account>, fdb::FdbError>> {
		crate::page::collect(|after| async move {
			Self::get_object_accounts_page_with_transaction(
				txn,
				subspace,
				object,
				after.as_deref(),
				crate::page::PAGE_SIZE,
			)
			.await
		})
		.await
	}

	async fn get_object_accounts_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		object: &tg::object::Id,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<ControlFlow<crate::page::Page<tangram_index::usage::Account>, fdb::FdbError>>
	{
		let bytes = object.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(crate::Kind::ObjectAccount.to_i32().unwrap(), bytes.as_ref()),
		);
		let (entries, cursor) = crate::propagate!(
			Self::get_entry_page_with_transaction(txn, subspace, &prefix, after, limit).await
		);
		let items = entries
			.into_iter()
			.map(|(key, _)| {
				let crate::Key::Usage(crate::usage::Key::ObjectAccount { account, .. }) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok(account)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break((items, cursor)))
	}

	async fn get_process_accounts_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		process: &tg::process::Id,
	) -> tg::Result<ControlFlow<Vec<tangram_index::usage::Account>, fdb::FdbError>> {
		crate::page::collect(|after| async move {
			Self::get_process_accounts_page_with_transaction(
				txn,
				subspace,
				process,
				after.as_deref(),
				crate::page::PAGE_SIZE,
			)
			.await
		})
		.await
	}

	async fn get_process_accounts_page_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		process: &tg::process::Id,
		after: Option<&[u8]>,
		limit: usize,
	) -> tg::Result<ControlFlow<crate::page::Page<tangram_index::usage::Account>, fdb::FdbError>>
	{
		let bytes = process.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(
				crate::Kind::ProcessAccount.to_i32().unwrap(),
				bytes.as_ref(),
			),
		);
		let (entries, cursor) = crate::propagate!(
			Self::get_entry_page_with_transaction(txn, subspace, &prefix, after, limit).await
		);
		let items = entries
			.into_iter()
			.map(|(key, _)| {
				let crate::Key::Usage(crate::usage::Key::ProcessAccount { account, .. }) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok(account)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		Ok(ControlFlow::Break((items, cursor)))
	}

	pub(crate) async fn put_account_object(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::usage::storage::put::ObjectArg,
		partition_totals: crate::PartitionTotals,
		permissions: Option<tg::authorization::permission::Set>,
		version: Option<&fdbt::Versionstamp>,
		put: Option<&tangram_index::object::put::Arg>,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let cleaning_partition_total = partition_totals.cleaning;
		let usage_aggregation_partition_total = partition_totals.usage_aggregation;
		let entry_key = Key::Usage(crate::usage::Key::AccountObject {
			account: arg.account.clone(),
			object: arg.object.clone(),
		});
		let entry_key = Self::pack(subspace, &entry_key);
		let result = txn.get(&entry_key, false).await;
		let value = crate::retry!(result);
		let entry = value
			.map(|value| tangram_index::usage::storage::Entry::deserialize(&value))
			.transpose()?;
		let usage_partition = rand::random_range(0..usage_aggregation_partition_total);
		let touch_existing = permissions.is_none();
		let permissions = permissions.unwrap_or(tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		));
		if permissions.is_empty() {
			return Ok(ControlFlow::Break(false));
		}
		if let Some(mut entry) = entry {
			let (changed, adjustment) = entry.merge(permissions, arg.touched_at, usage_partition);
			if changed {
				if let Some(adjustment) = adjustment {
					let size = if let Some(put) = put {
						put.metadata.node.size
					} else {
						let object = crate::propagate!(
							Self::try_get_object_storage_and_metadata_with_transaction(
								txn,
								subspace,
								&arg.object
							)
							.await
						);
						let Some(object) = object else {
							return Ok(ControlFlow::Break(false));
						};
						object.metadata.node.size
					};
					let size = i64::try_from(size)
						.map_err(|error| tg::error!(!error, "the object size is too large"))?;
					for (kind, delta) in [
						(tangram_index::usage::DeltaKind::ObjectCount, 1),
						(tangram_index::usage::DeltaKind::ObjectSize, size),
					] {
						let change = tangram_index::usage::DeltaArg {
							account: &arg.account,
							at: adjustment.start,
							delta,
							kind,
							partition: adjustment.partition,
						};
						Self::add_usage_delta_with_end(txn, subspace, change, Some(adjustment.end));
					}
				}

				// Recheck additions because the queued permissions may no longer retain storage.
				entry.reference_count = 0;
				txn.set(&entry_key, &entry.serialize()?);
				let clean_arg = tangram_index::usage::storage::put::ObjectArg {
					touched_at: entry.touched_at,
					..arg.clone()
				};
				Self::put_account_object_clean_key(
					txn,
					subspace,
					&clean_arg,
					cleaning_partition_total,
				);
				Self::clear_usage_update_versions(
					txn,
					subspace,
					&tg::Either::Left(arg.object.clone()),
					&arg.account,
				);
				crate::propagate!(
					Self::propagate_account_storage(
						txn,
						subspace,
						&tg::Either::Left(arg.object.clone()),
						&arg.account,
						arg.touched_at,
						partition_totals.usage_propagation,
						version
					)
					.await
				);
			}

			if touch_existing && entry.touch(arg.touched_at) {
				entry.reference_count = 0;
				let value = entry.serialize()?;
				txn.set(&entry_key, &value);
				Self::put_account_object_clean_key(txn, subspace, arg, cleaning_partition_total);
			}
			if let Some(version) = version {
				crate::propagate!(
					Self::propagate_account_storage(
						txn,
						subspace,
						&tg::Either::Left(arg.object.clone()),
						&arg.account,
						arg.touched_at,
						partition_totals.usage_propagation,
						Some(version)
					)
					.await
				);
			}
			return Ok(ControlFlow::Break(false));
		}

		// Read the metadata unless the object's put provides it.
		let (size, leaf) = if let Some(put) = put {
			(put.metadata.node.size, put.children.is_empty())
		} else {
			let object = crate::propagate!(
				Self::try_get_object_storage_and_metadata_with_transaction(
					txn,
					subspace,
					&arg.object
				)
				.await
			);
			let Some(object) = object else {
				return Ok(ControlFlow::Break(false));
			};
			(
				object.metadata.node.size,
				object.metadata.subtree.count == Some(1),
			)
		};
		let entry = tangram_index::usage::storage::Entry::new(
			permissions,
			arg.touched_at,
			usage_partition,
			version.is_some(),
		);
		let value = entry.serialize()?;
		txn.set(&entry_key, &value);

		let reverse_key = Key::Usage(crate::usage::Key::ObjectAccount {
			account: arg.account.clone(),
			object: arg.object.clone(),
		});
		let reverse_key = Self::pack(subspace, &reverse_key);
		txn.set(&reverse_key, &[]);
		Self::put_account_object_clean_key(txn, subspace, arg, cleaning_partition_total);

		Self::add_usage_delta(
			txn,
			subspace,
			&arg.account,
			arg.touched_at,
			tangram_index::usage::DeltaKind::ObjectCount,
			1,
			usage_partition,
		);
		let size = i64::try_from(size)
			.map_err(|_| tg::error!(object = %arg.object, "the object size is too large"))?;
		Self::add_usage_delta(
			txn,
			subspace,
			&arg.account,
			arg.touched_at,
			tangram_index::usage::DeltaKind::ObjectSize,
			size,
			usage_partition,
		);

		// The object's put gives its children their own entries.
		if put.is_none() {
			let id = tg::Either::Left(arg.object.clone());
			if !leaf {
				crate::propagate!(
					Self::propagate_account_storage(
						txn,
						subspace,
						&id,
						&arg.account,
						arg.touched_at,
						partition_totals.usage_propagation,
						version
					)
					.await
				);
			} else if let Some(version) = version {
				// Preserve the oldest put version without queuing propagation for a leaf.
				crate::propagate!(
					Self::lower_usage_update_put_version(txn, subspace, &id, &arg.account, version)
						.await
				);
			}
		}

		Ok(ControlFlow::Break(true))
	}

	pub(crate) async fn put_account_process(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::usage::storage::put::ProcessArg,
		partition_totals: crate::PartitionTotals,
		permissions: Option<tg::authorization::permission::Set>,
		version: Option<&fdbt::Versionstamp>,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let cleaning_partition_total = partition_totals.cleaning;
		let usage_aggregation_partition_total = partition_totals.usage_aggregation;
		let entry_key = Key::Usage(crate::usage::Key::AccountProcess {
			account: arg.account.clone(),
			process: arg.process.clone(),
		});
		let entry_key = Self::pack(subspace, &entry_key);
		let result = txn.get(&entry_key, false).await;
		let value = crate::retry!(result);
		let entry = value
			.map(|value| tangram_index::usage::storage::Entry::deserialize(&value))
			.transpose()?;
		let usage_partition = rand::random_range(0..usage_aggregation_partition_total);
		let touch_existing = permissions.is_none();
		let permissions = permissions.unwrap_or(tg::authorization::permission::Set::Process(
			tg::authorization::permission::process::Set::all(),
		));
		if permissions.is_empty() {
			return Ok(ControlFlow::Break(false));
		}
		if let Some(mut entry) = entry {
			let stored = entry.stores_node();
			let (changed, adjustment) = entry.merge(permissions, arg.touched_at, usage_partition);
			if changed {
				if let Some(adjustment) = adjustment {
					let kind = tangram_index::usage::DeltaKind::ProcessCount;
					let delta = 1;
					let change = tangram_index::usage::DeltaArg {
						account: &arg.account,
						at: adjustment.start,
						delta,
						kind,
						partition: adjustment.partition,
					};
					Self::add_usage_delta_with_end(txn, subspace, change, Some(adjustment.end));
				}

				// Recheck additions because the queued permissions may no longer retain storage.
				entry.reference_count = 0;
				if !stored && entry.stores_node() {
					Self::add_usage_delta(
						txn,
						subspace,
						&arg.account,
						arg.touched_at,
						tangram_index::usage::DeltaKind::ProcessCount,
						1,
						usage_partition,
					);
				}
				txn.set(&entry_key, &entry.serialize()?);
				let clean_arg = tangram_index::usage::storage::put::ProcessArg {
					touched_at: entry.touched_at,
					..arg.clone()
				};
				Self::put_account_process_clean_key(
					txn,
					subspace,
					&clean_arg,
					cleaning_partition_total,
				);
				Self::clear_usage_update_versions(
					txn,
					subspace,
					&tg::Either::Right(arg.process.clone()),
					&arg.account,
				);
				crate::propagate!(
					Self::propagate_account_storage(
						txn,
						subspace,
						&tg::Either::Right(arg.process.clone()),
						&arg.account,
						arg.touched_at,
						partition_totals.usage_propagation,
						version
					)
					.await
				);
			}

			if touch_existing && entry.touch(arg.touched_at) {
				entry.reference_count = 0;
				let value = entry.serialize()?;
				txn.set(&entry_key, &value);
				Self::put_account_process_clean_key(txn, subspace, arg, cleaning_partition_total);
			}
			if let Some(version) = version {
				crate::propagate!(
					Self::propagate_account_storage(
						txn,
						subspace,
						&tg::Either::Right(arg.process.clone()),
						&arg.account,
						arg.touched_at,
						partition_totals.usage_propagation,
						Some(version)
					)
					.await
				);
			}
			return Ok(ControlFlow::Break(false));
		}

		let process = crate::propagate!(
			Self::try_get_process_with_transaction(txn, subspace, &arg.process).await
		);
		if process.is_none() {
			return Ok(ControlFlow::Break(false));
		}
		let entry = tangram_index::usage::storage::Entry::new(
			permissions,
			arg.touched_at,
			usage_partition,
			version.is_some(),
		);
		let value = entry.serialize()?;
		txn.set(&entry_key, &value);

		let reverse_key = Key::Usage(crate::usage::Key::ProcessAccount {
			account: arg.account.clone(),
			process: arg.process.clone(),
		});
		let reverse_key = Self::pack(subspace, &reverse_key);
		txn.set(&reverse_key, &[]);
		Self::put_account_process_clean_key(txn, subspace, arg, cleaning_partition_total);

		if entry.stores_node() {
			Self::add_usage_delta(
				txn,
				subspace,
				&arg.account,
				arg.touched_at,
				tangram_index::usage::DeltaKind::ProcessCount,
				1,
				usage_partition,
			);
		}

		crate::propagate!(
			Self::propagate_account_storage(
				txn,
				subspace,
				&tg::Either::Right(arg.process.clone()),
				&arg.account,
				arg.touched_at,
				partition_totals.usage_propagation,
				version
			)
			.await
		);

		Ok(ControlFlow::Break(true))
	}

	async fn propagate_account_storage(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		account: &tangram_index::usage::Account,
		touched_at: i64,
		partition_total: u64,
		version: Option<&fdbt::Versionstamp>,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		if let Some(version) = version {
			let lowered = crate::propagate!(
				Self::lower_usage_update_put_version(txn, subspace, id, account, version).await
			);
			if !lowered {
				return Ok(ControlFlow::Break(()));
			}
		}
		let kind = crate::update::Kind::Usage(crate::update::UsageKind::Propagate {
			account: account.clone(),
			touched_at,
		});
		Self::enqueue_update_with_kind_at_version(
			txn,
			subspace,
			id,
			&kind,
			crate::update::Source::Put,
			partition_total,
			version,
		);
		Ok(ControlFlow::Break(()))
	}

	fn put_account_object_clean_key(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::usage::storage::put::ObjectArg,
		partition_total: u64,
	) {
		let partition = Self::partition_for_id(arg.object.to_bytes().as_ref(), partition_total);
		let key = Key::Clean(crate::clean::Key::AccountObject {
			account: arg.account.clone(),
			object: arg.object.clone(),
			partition,
			touched_at: arg.touched_at,
		});
		let key = Self::pack(subspace, &key);
		txn.set_option(fdb::options::TransactionOption::NextWriteNoWriteConflictRange)
			.unwrap();
		txn.set(&key, &[]);
	}

	fn put_account_process_clean_key(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: &tangram_index::usage::storage::put::ProcessArg,
		partition_total: u64,
	) {
		let partition = Self::partition_for_id(arg.process.to_bytes().as_ref(), partition_total);
		let key = Key::Clean(crate::clean::Key::AccountProcess {
			account: arg.account.clone(),
			partition,
			process: arg.process.clone(),
			touched_at: arg.touched_at,
		});
		let key = Self::pack(subspace, &key);
		txn.set_option(fdb::options::TransactionOption::NextWriteNoWriteConflictRange)
			.unwrap();
		txn.set(&key, &[]);
	}
}
