use {
	crate::{Db, Index, Key, Kind},
	foundationdb_tuple as fdbt, heed as lmdb,
	num_traits::ToPrimitive as _,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) fn put_process(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::process::put::Arg,
		process_data_fragment_size: usize,
	) -> tg::Result<tg::Result<()>> {
		// Get the existing process.
		let id = &arg.id;
		let key = Key::Process(crate::process::Key::Process(id.clone()));
		let key = Self::pack(subspace, &key);
		let existing = Self::try_get_process_with_transaction(db, subspace, transaction, id)?;
		// Get the records that the merge reads.
		let sandbox = if let Some(sandbox) = arg.context_sandbox(existing.as_ref()) {
			let key = Key::Sandbox(crate::sandbox::Key::Sandbox(sandbox));
			let key = Self::pack(subspace, &key);
			db.get(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to get the sandbox"))?
				.map(tangram_index::sandbox::Sandbox::deserialize)
				.transpose()?
		} else {
			None
		};
		let existing_data = if arg.reads_data(existing.as_ref()) {
			Self::try_get_process_data_with_transaction(db, subspace, transaction, id)?
		} else {
			None
		};
		let existing_children = if arg.compares_children(existing.as_ref()) {
			let length = arg.children.as_ref().map_or(0, Vec::len) as u64 + 1;
			Self::try_get_process_children_page_with_transaction(
				db,
				subspace,
				transaction,
				id,
				std::io::SeekFrom::Start(0),
				length,
			)?
		} else {
			None
		};
		let accepts_child = if let Some(parent) = &arg.parent {
			Self::try_get_process_accepts_child_with_transaction(
				db,
				subspace,
				transaction,
				parent,
				id,
			)?
		} else {
			None
		};

		// Merge the put with the existing record in this write transaction.
		let context = tangram_index::process::put::Context {
			accepts_child,
			children: existing_children.as_deref(),
			data: existing_data.as_ref(),
			sandbox: sandbox.as_ref(),
		};
		let merge = match arg.merge(existing.as_ref(), context)? {
			Ok(merge) => merge,
			Err(error) => return Ok(Err(error)),
		};

		// Put the permissions if the merge grants them.
		if merge.permissions {
			Self::put_permissions_with_transaction(db, subspace, transaction, &arg.permissions)?;
		}

		// Store the record that the merge produces.
		let Some(update) = merge.update else {
			return Ok(Ok(()));
		};
		let tangram_index::process::put::Update {
			added,
			changed,
			data,
			parent: parent_changed,
			process,
			unfinished,
		} = update;
		let touched_at = process.touched_at;
		let status = process.status;
		let creator = process.creator.clone();
		let owner = process.owner.clone();
		let complete = process.complete();

		if existing.as_ref().is_none_or(|old| old.set != process.set) {
			let bytes = tangram_serialize::to_vec(&process.set)
				.map_err(|error| tg::error!(!error, "failed to serialize the process set"))?;
			db.put(
				transaction,
				&Self::pack(
					subspace,
					&crate::Key::Process(crate::process::Key::ProcessSet(id.clone())),
				),
				&bytes,
			)
			.map_err(|error| tg::error!(!error, "failed to write the process"))?;
		}
		if existing
			.as_ref()
			.is_none_or(|old| old.storage != process.storage || old.metadata != process.metadata)
		{
			let bytes = process.serialize_storage_and_metadata()?;
			db.put(
				transaction,
				&Self::pack(
					subspace,
					&crate::Key::Process(crate::process::Key::ProcessStorageAndMetadata(
						id.clone(),
					)),
				),
				&bytes,
			)
			.map_err(|error| tg::error!(!error, "failed to write the process"))?;
		}
		let value = process.serialize_record()?;

		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, %id, "failed to put the process"))?;

		// Move the creator and owner keys when the creator, owner, or status changes.
		if let Some(status) = status {
			let previous = existing.as_ref().and_then(|existing| {
				existing
					.status
					.map(|status| (existing.creator.clone(), existing.owner.clone(), status))
			});
			let current = (creator, owner, status);
			if previous.as_ref() != Some(&current) {
				if let Some((creator, owner, status)) = &previous {
					for key in crate::process::Key::principals(creator, owner, *status, id) {
						let key = Self::pack(subspace, &Key::Process(key));
						db.delete(transaction, &key).map_err(
							|error| tg::error!(!error, %id, "failed to delete a process principal key"),
						)?;
					}
				}
				let (creator, owner, status) = &current;
				for key in crate::process::Key::principals(creator, owner, *status, id) {
					let key = Self::pack(subspace, &Key::Process(key));
					db.put(transaction, &key, &[]).map_err(
						|error| tg::error!(!error, %id, "failed to put a process principal key"),
					)?;
				}
			}
		}

		// Record an unfinished process of a boot under its sandbox's boot, so that the end of the boot by the sandbox's scheduler fails it.
		if let (Some(boot), Some(sandbox), Some(status)) = (process.boot, &process.sandbox, status)
		{
			let key = Key::Sandbox(crate::sandbox::Key::SandboxBootProcess {
				boot,
				process: id.clone(),
				sandbox: sandbox.clone(),
			});
			let key = Self::pack(subspace, &key);
			if status.is_finished() {
				db.delete(transaction, &key).map_err(
					|error| tg::error!(!error, %id, "failed to delete the sandbox boot process key"),
				)?;
			} else {
				db.put(transaction, &key, &[]).map_err(
					|error| tg::error!(!error, %id, "failed to put the sandbox boot process key"),
				)?;
			}
		}

		// Move the key that lists the process as unfinished by its creation time, which the clean reads to keep what the oldest unfinished process may use.
		if let Some(created_at) = unfinished.delete {
			let key = Key::Process(crate::process::Key::UnfinishedProcess {
				created_at,
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key).map_err(
				|error| tg::error!(!error, %id, "failed to delete the unfinished process key"),
			)?;
		}
		if let Some(created_at) = unfinished.put {
			let key = Key::Process(crate::process::Key::UnfinishedProcess {
				created_at,
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[]).map_err(
				|error| tg::error!(!error, %id, "failed to put the unfinished process key"),
			)?;
		}

		// Replace the stored data with the written data.
		if let Some(data) = &data {
			let bytes = tangram_index::process::data::serialize(data)?;
			Self::put_process_data(
				db,
				subspace,
				transaction,
				id,
				&bytes,
				process_data_fragment_size,
			)?;
		}

		if added.children
			&& let Some(children) = &arg.children
		{
			let id_bytes = id.to_bytes();
			let prefix = &(Kind::ProcessChild.to_i32().unwrap(), id_bytes.as_ref());
			let prefix = Self::pack(subspace, prefix);
			let entries = db
				.prefix_iter(transaction, &prefix)
				.map_err(|error| tg::error!(!error, "failed to get process children"))?
				.map(|entry| {
					let (key, _) = entry.map_err(|error| {
						tg::error!(!error, "failed to read a process child entry")
					})?;
					let unpacked = Self::unpack(subspace, key)?;
					let Key::Process(crate::process::Key::ProcessChild { child, .. }) = unpacked
					else {
						return Err(tg::error!("unexpected key type"));
					};

					Ok((key.to_vec(), child))
				})
				.collect::<tg::Result<Vec<_>>>()?;
			for (key, child) in entries {
				db.delete(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to delete a process child"))?;
				let key = Key::Process(crate::process::Key::ChildProcess {
					child,
					parent: id.clone(),
				});
				let key = Self::pack(subspace, &key);
				db.delete(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to delete a child process"))?;
			}
			for (position, child) in children.iter().enumerate() {
				let child = child.clone().without_location();
				let position = i64::try_from(position)
					.map_err(|_| tg::error!("the process has too many children"))?;
				let key = Key::Process(crate::process::Key::ProcessChild {
					child: child.process.node.clone(),
					position,
					process: id.clone(),
				});
				let key = Self::pack(subspace, &key);
				let value = tangram_serialize::to_vec(&child)
					.map_err(|error| tg::error!(!error, "failed to serialize the process child"))?;
				db.put(transaction, &key, &value)
					.map_err(|error| tg::error!(!error, "failed to put the process child"))?;

				let key = Key::Process(crate::process::Key::ChildProcess {
					child: child.process.node.clone(),
					parent: id.clone(),
				});
				let key = Self::pack(subspace, &key);
				db.put(transaction, &key, &position.to_be_bytes())
					.map_err(|error| tg::error!(!error, "failed to put the child process"))?;

				// Put a propagation from the child when the process is incomplete, so that the child's update enqueues an update on the process.
				if !complete {
					let key = Key::Update(crate::update::Key::Propagation {
						child: tg::Either::Right(child.process.node),
						parent: tg::Either::Right(id.clone()),
					});
					let key = Self::pack(subspace, &key);
					db.put(transaction, &key, &[])
						.map_err(|error| tg::error!(!error, "failed to put the propagation"))?;
				}
			}
		}

		if parent_changed && let Some(parent) = &arg.parent {
			let key = Key::Process(crate::process::Key::ChildProcess {
				child: id.clone(),
				parent: parent.clone(),
			});
			let key = Self::pack(subspace, &key);
			let exists = db
				.get(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to get the child process"))?
				.is_some();
			if !exists {
				let parent_bytes = parent.to_bytes();
				let prefix = &(Kind::ProcessChild.to_i32().unwrap(), parent_bytes.as_ref());
				let prefix = Self::pack(subspace, prefix);
				let position = db
					.rev_prefix_iter(transaction, &prefix)
					.map_err(|error| tg::error!(!error, "failed to get process children"))?
					.next()
					.transpose()
					.map_err(|error| tg::error!(!error, "failed to read a process child entry"))?
					.map(|(key, _)| {
						let key = Self::unpack(subspace, key)?;
						let Key::Process(crate::process::Key::ProcessChild { position, .. }) = key
						else {
							return Err(tg::error!("unexpected key type"));
						};
						position
							.checked_add(1)
							.ok_or_else(|| tg::error!("the process has too many children"))
					})
					.transpose()?
					.unwrap_or(0);
				let child = tg::process::data::Child {
					cached: arg.cached,
					location: None,
					process: tg::Named::new(id.clone(), arg.name.clone()),
				};
				let process_child_key = Key::Process(crate::process::Key::ProcessChild {
					child: id.clone(),
					position,
					process: parent.clone(),
				});
				let process_child_key = Self::pack(subspace, &process_child_key);
				let value = tangram_serialize::to_vec(&child)
					.map_err(|error| tg::error!(!error, "failed to serialize the process child"))?;
				db.put(transaction, &process_child_key, &value)
					.map_err(|error| tg::error!(!error, "failed to put the process child"))?;
				db.put(transaction, &key, &position.to_be_bytes())
					.map_err(|error| tg::error!(!error, "failed to put the child process"))?;
			}

			// Put a propagation to the parent, which accepts the child and so is waiting on it, so that this process's update enqueues an update on the parent.
			let key = Key::Update(crate::update::Key::Propagation {
				child: tg::Either::Right(id.clone()),
				parent: tg::Either::Right(parent.clone()),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to put the propagation"))?;
		}

		if let Some(sandbox) = &arg.sandbox {
			Self::put_sandbox_process_with_transaction(db, subspace, transaction, sandbox, id)?;
		}

		// Update the cacheable entry when the data is written, because it matches the stored data otherwise.
		if let Some(data) = &data {
			let key = Key::Process(crate::process::Key::CommandCacheableProcess {
				command: arg.command_id.clone(),
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			if data.cacheable {
				db.put(transaction, &key, &[]).map_err(|error| {
					tg::error!(!error, "failed to put the command cacheable process")
				})?;
			} else {
				db.delete(transaction, &key).map_err(|error| {
					tg::error!(!error, "failed to delete the command cacheable process")
				})?;
			}
		}

		let objects = arg
			.command
			.iter()
			.flatten()
			.cloned()
			.map(|object| (object, tangram_index::process::object::Kind::Command))
			.chain(
				arg.error
					.as_ref()
					.and_then(|update| update.as_ref().into_option())
					.into_iter()
					.flatten()
					.cloned()
					.map(|object| (object, tangram_index::process::object::Kind::Error)),
			)
			.chain(
				arg.log
					.as_ref()
					.and_then(|update| update.as_ref().into_option())
					.into_iter()
					.cloned()
					.map(|object| (object, tangram_index::process::object::Kind::Log)),
			)
			.chain(
				arg.output
					.as_ref()
					.and_then(|update| update.as_ref().into_option())
					.into_iter()
					.flatten()
					.cloned()
					.map(|object| (object, tangram_index::process::object::Kind::Output)),
			);
		for (object, kind) in objects {
			let key = Key::Process(crate::process::Key::ProcessObject {
				process: id.clone(),
				kind,
				object: object.clone(),
			});
			let key = Self::pack(subspace, &key);
			let previous = db
				.get(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to get the process object"))?;
			let added = match kind {
				tangram_index::process::object::Kind::Command => added.command_objects,
				tangram_index::process::object::Kind::Error => added.error_objects,
				tangram_index::process::object::Kind::Log => added.log_objects,
				tangram_index::process::object::Kind::Output => added.output_objects,
			};
			if previous.is_some() || !added {
				continue;
			}
			let value = [];
			db.put(transaction, &key, &value)
				.map_err(|error| tg::error!(!error, "failed to put the process object"))?;

			let key = Key::Object(crate::object::Key::ObjectProcess {
				object: object.clone(),
				kind,
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &value)
				.map_err(|error| tg::error!(!error, "failed to put the object process"))?;

			// Put a propagation from the object when the process is incomplete, so that the object's update enqueues an update on the process.
			if !complete {
				let key = Key::Update(crate::update::Key::Propagation {
					child: tg::Either::Left(object.clone()),
					parent: tg::Either::Right(id.clone()),
				});
				let key = Self::pack(subspace, &key);
				db.put(transaction, &key, &[])
					.map_err(|error| tg::error!(!error, "failed to put the propagation"))?;
			}

			Self::enqueue_update_with_kind(
				db,
				subspace,
				transaction,
				tg::Either::Left(object),
				crate::update::Kind::Permission(tg::authorization::Subject::Process(id.clone())),
				crate::update::Source::Put,
				None,
			)?;
		}

		let key = crate::Key::Clean(crate::clean::Key::Process {
			id: id.clone(),
			touched_at,
		});
		let key = Self::pack(subspace, &key);
		db.put(transaction, &key, &[])
			.map_err(|error| tg::error!(!error, "failed to put the clean key"))?;

		if changed {
			Self::enqueue_update(
				db,
				subspace,
				transaction,
				tg::Either::Right(id.clone()),
				crate::update::Source::Put,
				None,
			)?;
			Self::enqueue_account_process_from_parents(db, subspace, transaction, id, touched_at)?;
			Self::enqueue_account_process_relationships(db, subspace, transaction, id, touched_at)?;
		}

		Ok(Ok(()))
	}

	/// Get whether a process accepts a child, which it does unless it finished without listing the child, or `None` if the process is not indexed.
	pub(crate) fn try_get_process_accepts_child_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		parent: &tg::process::Id,
		child: &tg::process::Id,
	) -> tg::Result<Option<bool>> {
		let Some(set) =
			Self::try_get_process_set_with_transaction(db, subspace, transaction, parent)?
		else {
			return Ok(None);
		};
		if !set.children {
			return Ok(Some(true));
		}
		let key = Key::Process(crate::process::Key::ChildProcess {
			child: child.clone(),
			parent: parent.clone(),
		});
		let key = Self::pack(subspace, &key);
		let listed = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get the child process"))?
			.is_some();

		Ok(Some(listed))
	}

	pub(crate) fn put_processes_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		args: &[tangram_index::process::put::Arg],
		process_data_fragment_size: usize,
		usage_aggregation_partition_total: u64,
	) -> tg::Result<tg::Result<()>> {
		let mut rejection = None;
		for process in args.iter().flat_map(tangram_index::process::put::Arg::puts) {
			// Put the process.
			if let Err(error) = Self::put_process(
				db,
				subspace,
				transaction,
				process,
				process_data_fragment_size,
			)? {
				rejection.get_or_insert(error);
				continue;
			}

			// Put the account's storage entry, which requires the accepted process.
			if let Some(account) = &process.account {
				let entry = tangram_index::usage::storage::put::ProcessArg {
					account: account.clone(),
					process: process.id.clone(),
					touched_at: process.touched_at,
				};
				Self::put_account_process(
					db,
					subspace,
					transaction,
					&entry,
					usage_aggregation_partition_total,
					None,
					None,
				)?;
			}

			// Put the captures, which require the accepted process.
			Self::put_captures_with_transaction(db, subspace, transaction, &process.captures)?;

			// Put the spawn request in the scheduler's queue, which requires the accepted process.
			if let Some(queue) = &process.queue {
				Self::put_scheduler_process_with_transaction(db, subspace, transaction, queue)?;
			}
		}

		// Return the first rejection, since a rejected process does not affect the other processes.
		let result = rejection.map_or(Ok(()), Err);

		Ok(result)
	}

	pub(crate) fn put_process_data(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::process::Id,
		bytes: &[u8],
		fragment_size: usize,
	) -> tg::Result<()> {
		// Delete the existing fragments, so that a shorter value does not leave stale fragments behind.
		Self::delete_process_data(db, subspace, transaction, id)?;

		// Write the fragments.
		for (position, fragment) in bytes.chunks(fragment_size).enumerate() {
			let key = Key::Process(crate::process::Key::ProcessData {
				position: position.to_i64().unwrap(),
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, fragment).map_err(
				|error| tg::error!(!error, %id, "failed to put a process data fragment"),
			)?;
		}

		Ok(())
	}

	pub(crate) fn delete_process_data(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::process::Id,
	) -> tg::Result<()> {
		let id_bytes = id.to_bytes();
		let prefix = (Kind::ProcessData.to_i32().unwrap(), id_bytes.as_ref());
		let prefix = Self::pack(subspace, &prefix);
		let keys = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, %id, "failed to get the process data"))?
			.map(|entry| {
				let (key, _) = entry.map_err(
					|error| tg::error!(!error, %id, "failed to read a process data fragment"),
				)?;
				Ok(key.to_vec())
			})
			.collect::<tg::Result<Vec<_>>>()?;
		for key in keys {
			db.delete(transaction, &key).map_err(
				|error| tg::error!(!error, %id, "failed to delete a process data fragment"),
			)?;
		}

		Ok(())
	}
}
