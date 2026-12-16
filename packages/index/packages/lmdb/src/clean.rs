mod key;
#[cfg(test)]
mod tests;
mod update;
pub(super) use key::{Key, NodeKind};

use {
	super::{Db, Index, Kind, Request},
	foundationdb_tuple as fdbt, heed as lmdb,
	num_traits::ToPrimitive as _,
	std::ops::Bound,
	tangram_client::prelude::*,
};

struct Candidate {
	node: Node,
	touched_at: i64,
}

#[derive(Clone)]
enum Node {
	AccountObject {
		account: tangram_index::usage::Account,
		object: tg::object::Id,
	},
	AccountProcess {
		account: tangram_index::usage::Account,
		process: tg::process::Id,
	},
	Checkout(tg::Id),
	Object(tg::object::Id),
	Process(tg::process::Id),
	Sandbox(tg::sandbox::Id),
}

pub(super) struct TransactionArg<'a, 'b> {
	pub batch_size: usize,
	pub db: &'a Db,
	pub max_object_touched_at: i64,
	pub max_process_touched_at: i64,
	pub max_sandbox_touched_at: i64,
	pub now: i64,
	pub subspace: &'a fdbt::Subspace,
	pub time_to_touch: std::time::Duration,
	pub usage: Option<&'a tangram_index::clean::Usage>,
	pub usage_aggregation_partition_total: u64,
	pub transaction: &'a mut lmdb::RwTxn<'b>,
}

impl Index {
	pub async fn clean(
		&self,
		arg: tangram_index::clean::Arg,
	) -> tg::Result<tangram_index::clean::Output> {
		let tangram_index::clean::Arg {
			batch_size,
			max_object_touched_at,
			max_process_touched_at,
			max_sandbox_touched_at,
			now,
			partition_end: _,
			partition_start: _,
			time_to_touch,
			usage,
		} = arg;
		let clean = crate::Clean {
			batch_size,
			max_object_touched_at,
			max_process_touched_at,
			max_sandbox_touched_at,
			now,
			time_to_touch,
			usage,
		};
		let output = self
			.send_writer_request(|sender| Request::Clean(clean, sender))
			.await?;

		Ok(output)
	}

	pub(super) fn clean_with_transaction(
		arg: TransactionArg<'_, '_>,
	) -> tg::Result<tangram_index::clean::Output> {
		let TransactionArg {
			batch_size,
			db,
			max_object_touched_at,
			max_process_touched_at,
			max_sandbox_touched_at,
			now,
			subspace,
			time_to_touch,
			usage,
			usage_aggregation_partition_total,
			transaction,
		} = arg;

		// Lower the cutoffs to the creation time of the oldest unfinished process or pending runner push, less the time to touch, so that the clean keeps every node that an unfinished process or pending runner push may use.
		let oldest_unfinished_process_created_at =
			Self::try_get_oldest_unfinished_process_created_at(db, subspace, transaction)?;
		let oldest_runner_push_created_at =
			Self::try_get_oldest_runner_push_created_at(db, subspace, transaction)?;
		let oldest_unfinished_created_at = match (
			oldest_unfinished_process_created_at,
			oldest_runner_push_created_at,
		) {
			(Some(a), Some(b)) => Some(a.min(b)),
			(a, b) => a.or(b),
		};
		let unfinished_cutoff =
			tangram_index::clean::unfinished_cutoff(oldest_unfinished_created_at, time_to_touch);
		let lower =
			|cutoff: i64| unfinished_cutoff.map_or(cutoff, |unfinished| cutoff.min(unfinished));
		let object_cutoff = lower(max_object_touched_at);
		let process_cutoff = lower(max_process_touched_at);
		let sandbox_cutoff = lower(max_sandbox_touched_at);
		let lowered = object_cutoff < max_object_touched_at
			|| process_cutoff < max_process_touched_at
			|| sandbox_cutoff < max_sandbox_touched_at;
		let unfinished_cutoff = unfinished_cutoff.filter(|_| lowered);

		let permissions =
			Self::delete_expired_permissions(db, subspace, transaction, now, batch_size)?;
		let mut output = tangram_index::clean::Output {
			permissions,
			unfinished_cutoff,
			..Default::default()
		};
		let delegations = Self::delete_expired_delegations(
			db,
			subspace,
			transaction,
			now,
			batch_size.saturating_sub(permissions),
		)?;
		let syncs = Self::delete_expired_syncs(
			db,
			subspace,
			transaction,
			now,
			batch_size.saturating_sub(permissions + delegations),
		)?;
		let scheduler_processes = Self::delete_expired_scheduler_processes(
			db,
			subspace,
			transaction,
			max_process_touched_at,
			batch_size.saturating_sub(permissions + delegations + syncs),
		)?;
		let remaining_batch_size =
			batch_size.saturating_sub(permissions + delegations + syncs + scheduler_processes);
		let checkout_tokens = Self::delete_expired_checkout_tokens(
			db,
			subspace,
			transaction,
			now,
			remaining_batch_size,
		)?;
		let remaining_batch_size = remaining_batch_size.saturating_sub(checkout_tokens);
		let process_tokens = Self::delete_expired_process_tokens(
			db,
			subspace,
			transaction,
			now,
			remaining_batch_size,
		)?;
		let remaining_batch_size = remaining_batch_size.saturating_sub(process_tokens);

		// Preserve the numeric kind order when timestamps tie.
		let cutoffs = [
			(NodeKind::Checkout, object_cutoff),
			(NodeKind::Object, object_cutoff),
			(NodeKind::Process, process_cutoff),
			(NodeKind::Sandbox, sandbox_cutoff),
			(NodeKind::AccountObject, object_cutoff),
			(NodeKind::AccountProcess, process_cutoff),
		];
		let candidates =
			Self::clean_candidates(db, subspace, transaction, &cutoffs, remaining_batch_size)?;

		for candidate in &candidates {
			match &candidate.node {
				Node::AccountObject { account, object } => {
					Self::clean_account_object_entry(
						db,
						subspace,
						transaction,
						account,
						object,
						now,
						candidate.touched_at,
						usage_aggregation_partition_total,
					)?;
					continue;
				},
				Node::AccountProcess { account, process } => {
					Self::clean_account_process_entry(
						db,
						subspace,
						transaction,
						account,
						process,
						now,
						candidate.touched_at,
						usage_aggregation_partition_total,
					)?;
					continue;
				},
				Node::Checkout(_) | Node::Object(_) | Node::Process(_) | Node::Sandbox(_) => {},
			}
			let touched_at = Self::get_touched_at(db, subspace, transaction, &candidate.node)?;
			if touched_at != Some(candidate.touched_at) {
				Self::delete_clean_key(db, subspace, transaction, candidate)?;
				continue;
			}

			// Keep an unfinished process and delete its clean key, because the put that finishes the process writes a new one.
			if let Node::Process(id) = &candidate.node {
				let process =
					Self::try_get_process_with_transaction(db, subspace, transaction, id)?
						.ok_or_else(
							|| tg::error!(%id, "the clean key referenced a missing process"),
						)?;
				if !process.cleanable() {
					Self::delete_clean_key(db, subspace, transaction, candidate)?;
					continue;
				}
			}

			let reference_count = match &candidate.node {
				Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
				Node::Checkout(id) => {
					Self::compute_checkout_reference_count(db, subspace, transaction, id)?
				},
				Node::Object(id) => {
					Self::compute_object_reference_count(db, subspace, transaction, id)?
				},
				Node::Process(id) => {
					Self::compute_process_reference_count(db, subspace, transaction, id)?
				},
				Node::Sandbox(_) => 0,
			};

			let (node, put) = if reference_count > 0 {
				Self::set_reference_count(
					db,
					subspace,
					transaction,
					&candidate.node,
					reference_count,
				)?;
				(None, None)
			} else {
				let put = match &candidate.node {
					Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
					Node::Checkout(id) => {
						let checkout =
							Self::try_get_checkout_with_transaction(db, subspace, transaction, id)?
								.ok_or_else(
									|| tg::error!(%id, "the clean key referenced a missing checkout"),
								)?;
						Some(checkout.put)
					},
					Node::Object(id) => {
						let object =
							Self::try_get_object_with_transaction(db, subspace, transaction, id)?
								.ok_or_else(
								|| tg::error!(%id, "the clean key referenced a missing object"),
							)?;
						Some(object.put)
					},
					Node::Process(_) | Node::Sandbox(_) => None,
				};
				Self::delete_node(db, subspace, transaction, &candidate.node)?;
				(Some(candidate.node.clone()), put)
			};

			Self::delete_clean_key(db, subspace, transaction, candidate)?;

			if let Some(node) = node {
				match node {
					Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
					Node::Checkout(id) => output.checkouts.push(tangram_index::clean::Checkout {
						id,
						put: put.unwrap(),
					}),
					Node::Object(id) => output.objects.push(tangram_index::clean::Object {
						id,
						put: put.unwrap(),
						touched_at: candidate.touched_at,
					}),
					Node::Process(id) => output.processes.push(id),
					Node::Sandbox(id) => output.sandboxes.push(id),
				}
			}
		}

		let remaining_batch_size = remaining_batch_size.saturating_sub(candidates.len());
		let propagated_versions = Self::clean_update_propagated_versions(
			db,
			subspace,
			transaction,
			remaining_batch_size,
		)?;
		let remaining_batch_size = remaining_batch_size.saturating_sub(propagated_versions);
		output.done = checkout_tokens == 0
			&& process_tokens == 0
			&& delegations == 0
			&& permissions == 0
			&& scheduler_processes == 0
			&& syncs == 0
			&& candidates.is_empty()
			&& propagated_versions == 0;

		// Expire the usage with the remaining batch size, and leave the clean undone if the batch size is exhausted, because usage may remain to expire.
		if let Some(usage) = usage {
			if remaining_batch_size == 0 {
				output.done = false;
			} else {
				let arg = tangram_index::usage::expire::Arg::with_clean(
					remaining_batch_size,
					now,
					usage,
				)?;
				let expired = Self::expire_usage_with_transaction(
					db,
					subspace,
					transaction,
					&arg,
					usage_aggregation_partition_total,
				)?;
				output.done &= expired.done;
				output.usage = expired.deleted;
			}
		}

		Ok(output)
	}

	fn try_get_oldest_unfinished_process_created_at(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
	) -> tg::Result<Option<i64>> {
		let prefix = (Kind::UnfinishedProcess.to_i32().unwrap(),);
		let prefix = Self::pack(subspace, &prefix);
		let entry = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to get the unfinished processes"))?
			.next()
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to read an unfinished process"))?;
		let Some((key, _)) = entry else {
			return Ok(None);
		};
		let crate::Key::Process(crate::process::Key::UnfinishedProcess { created_at, .. }) =
			Self::unpack(subspace, key)?
		else {
			return Err(tg::error!("expected an unfinished process key"));
		};
		Ok(Some(created_at))
	}

	fn clean_candidates(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
		cutoffs: &[(NodeKind, i64)],
		batch_size: usize,
	) -> tg::Result<Vec<Candidate>> {
		if batch_size == 0 {
			return Ok(Vec::new());
		}

		// Bound each kind's scan by its own expiration cutoff.
		let kind = Kind::Clean.to_i32().unwrap();
		let mut iterators = Vec::new();
		for &(node_kind, max_touched_at) in cutoffs {
			let node_kind = node_kind.to_i32().unwrap();
			let begin = Self::pack(subspace, &(kind, node_kind));
			let prefix = Self::pack(subspace, &(kind, node_kind, max_touched_at));
			let end = fdbt::Subspace::from_bytes(prefix).range().1;
			let range = (
				Bound::Included(begin.as_slice()),
				Bound::Excluded(end.as_slice()),
			);
			let iterator = db
				.range(transaction, &range)
				.map_err(|error| tg::error!(!error, "failed to iterate clean keys"))?;
			let iterator = iterator.map(|result| {
				let (key, _) =
					result.map_err(|error| tg::error!(!error, "failed to read clean key"))?;
				let key = Self::unpack(subspace, key)?;
				let crate::Key::Clean(key) = key else {
					return Err(tg::error!("expected clean key"));
				};
				let (node, touched_at) = match key {
					Key::AccountObject {
						account,
						object,
						touched_at,
					} => (Node::AccountObject { account, object }, touched_at),
					Key::AccountProcess {
						account,
						process,
						touched_at,
					} => (Node::AccountProcess { account, process }, touched_at),
					Key::Checkout { id, touched_at } => (Node::Checkout(id), touched_at),
					Key::Object { id, touched_at } => (Node::Object(id), touched_at),
					Key::Process { id, touched_at } => (Node::Process(id), touched_at),
					Key::Sandbox { id, touched_at } => (Node::Sandbox(id), touched_at),
				};
				let candidate = Candidate { node, touched_at };
				Ok(candidate)
			});
			iterators.push(iterator);
		}

		// Merge the ranges by timestamp, breaking ties in the numeric kind order.
		let mut heads = iterators
			.iter_mut()
			.map(|iterator| iterator.next().transpose())
			.collect::<tg::Result<Vec<_>>>()?;
		let mut candidates = Vec::new();
		while candidates.len() < batch_size {
			let index = heads
				.iter()
				.enumerate()
				.filter_map(|(index, candidate)| {
					candidate.as_ref().map(|candidate| (index, candidate))
				})
				.min_by_key(|(index, candidate)| (candidate.touched_at, *index))
				.map(|(index, _)| index);
			let Some(index) = index else {
				break;
			};
			candidates.push(heads[index].take().unwrap());
			if candidates.len() < batch_size {
				heads[index] = iterators[index].next().transpose()?;
			}
		}

		Ok(candidates)
	}

	fn delete_expired_permissions(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		now: i64,
		batch_size: usize,
	) -> tg::Result<usize> {
		let prefix = Self::pack(subspace, &(Kind::PermissionExpiresAt.to_i32().unwrap(),));
		let iter = db
			.prefix_iter(&*transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate permission expiration keys"))?;
		let mut args = Vec::new();
		for result in iter {
			if args.len() >= batch_size {
				break;
			}
			let (key, _) = result.map_err(|error| {
				tg::error!(!error, "failed to read the permission expiration key")
			})?;
			let key = Self::unpack(subspace, key)?;
			let crate::Key::Permission(crate::permission::Key::PermissionExpiresAt {
				expires_at,
				resource,
				subject,
				permission,
				source,
			}) = key
			else {
				return Err(tg::error!("expected a permission expiration key"));
			};
			if expires_at > now {
				break;
			}
			args.push((expires_at, permission, resource, source, subject));
		}
		let count = args.len();
		for (expires_at, permission, resource, source, subject) in args {
			let entry = crate::permission::PermissionIndexEntry {
				expires_at: Some(expires_at),
				permission,
				subject: &subject,
				resource: &resource,
			};
			Self::delete_permission_index_entry(db, subspace, transaction, &entry, source)?;
			Self::enqueue_permission_update(
				db,
				subspace,
				transaction,
				&resource,
				&subject,
				permission,
			)?;
		}
		Ok(count)
	}

	fn get_touched_at(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		node: &Node,
	) -> tg::Result<Option<i64>> {
		match node {
			Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
			Node::Checkout(id) => {
				let entry = Self::try_get_checkout_with_transaction(db, subspace, transaction, id)?
					.map(|entry| entry.touched_at);
				Ok(entry)
			},
			Node::Object(id) => {
				let object = Self::try_get_object_with_transaction(db, subspace, transaction, id)?
					.ok_or_else(|| tg::error!(%id, "the clean key referenced a missing object"))?;
				Ok(Some(object.touched_at))
			},
			Node::Process(id) => {
				let process =
					Self::try_get_process_with_transaction(db, subspace, transaction, id)?
						.ok_or_else(
							|| tg::error!(%id, "the clean key referenced a missing process"),
						)?;
				Ok(Some(process.touched_at))
			},
			Node::Sandbox(id) => {
				let sandbox =
					Self::try_get_sandbox_with_transaction(db, subspace, transaction, id)?
						.ok_or_else(
							|| tg::error!(%id, "the clean key referenced a missing sandbox"),
						)?;
				Ok(Some(sandbox.touched_at))
			},
		}
	}

	fn delete_clean_key(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		candidate: &Candidate,
	) -> tg::Result<()> {
		let key = match &candidate.node {
			Node::AccountObject { account, object } => {
				crate::Key::Clean(crate::clean::Key::AccountObject {
					account: account.clone(),
					object: object.clone(),
					touched_at: candidate.touched_at,
				})
			},
			Node::AccountProcess { account, process } => {
				crate::Key::Clean(crate::clean::Key::AccountProcess {
					account: account.clone(),
					process: process.clone(),
					touched_at: candidate.touched_at,
				})
			},
			Node::Checkout(id) => crate::Key::Clean(crate::clean::Key::Checkout {
				id: id.clone(),
				touched_at: candidate.touched_at,
			}),
			Node::Object(id) => crate::Key::Clean(crate::clean::Key::Object {
				id: id.clone(),
				touched_at: candidate.touched_at,
			}),
			Node::Process(id) => crate::Key::Clean(crate::clean::Key::Process {
				id: id.clone(),
				touched_at: candidate.touched_at,
			}),
			Node::Sandbox(id) => crate::Key::Clean(crate::clean::Key::Sandbox {
				id: id.clone(),
				touched_at: candidate.touched_at,
			}),
		};
		let key = Self::pack(subspace, &key);
		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete clean key"))?;
		Ok(())
	}

	fn compute_checkout_reference_count(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
		id: &tg::Id,
	) -> tg::Result<u64> {
		let checkout_object_prefix = Self::pack(
			subspace,
			&(
				Kind::CheckoutObject.to_i32().unwrap(),
				id.to_bytes().as_ref(),
			),
		);
		let checkout_object_count =
			Self::count_keys_with_prefix(db, transaction, &checkout_object_prefix)?;

		let dependency_checkout_prefix = Self::pack(
			subspace,
			&(
				Kind::DependencyCheckout.to_i32().unwrap(),
				id.to_bytes().as_ref(),
			),
		);
		let dependency_checkout_count =
			Self::count_keys_with_prefix(db, transaction, &dependency_checkout_prefix)?;

		Ok(checkout_object_count + dependency_checkout_count)
	}

	fn compute_object_reference_count(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
		id: &tg::object::Id,
	) -> tg::Result<u64> {
		let child_object_prefix = Self::pack(
			subspace,
			&(Kind::ChildObject.to_i32().unwrap(), id.to_bytes().as_ref()),
		);
		let child_object_count =
			Self::count_keys_with_prefix(db, transaction, &child_object_prefix)?;

		let object_process_prefix = Self::pack(
			subspace,
			&(
				Kind::ObjectProcess.to_i32().unwrap(),
				id.to_bytes().as_ref(),
			),
		);
		let object_process_count =
			Self::count_keys_with_prefix(db, transaction, &object_process_prefix)?;

		// Count tags referencing this object.
		let target_tag_prefix = Self::pack(
			subspace,
			&(Kind::TargetTag.to_i32().unwrap(), id.to_bytes().as_ref()),
		);
		let target_tag_count = Self::count_keys_with_prefix(db, transaction, &target_tag_prefix)?;
		let object_account_prefix = Self::pack(
			subspace,
			&(
				Kind::ObjectAccount.to_i32().unwrap(),
				id.to_bytes().as_ref(),
			),
		);
		let object_account_count =
			Self::count_keys_with_prefix(db, transaction, &object_account_prefix)?;

		Ok(child_object_count + object_account_count + object_process_count + target_tag_count)
	}

	fn compute_process_reference_count(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RwTxn<'_>,
		id: &tg::process::Id,
	) -> tg::Result<u64> {
		let child_process_prefix = Self::pack(
			subspace,
			&(Kind::ChildProcess.to_i32().unwrap(), id.to_bytes().as_ref()),
		);
		let child_process_count =
			Self::count_keys_with_prefix(db, transaction, &child_process_prefix)?;

		let process_sandbox_prefix = Self::pack(
			subspace,
			&(
				Kind::ProcessSandbox.to_i32().unwrap(),
				id.to_bytes().as_ref(),
			),
		);
		let process_sandbox_count =
			Self::count_keys_with_prefix(db, transaction, &process_sandbox_prefix)?;

		// Count tags referencing this process.
		let target_tag_prefix = Self::pack(
			subspace,
			&(Kind::TargetTag.to_i32().unwrap(), id.to_bytes().as_ref()),
		);
		let target_tag_count = Self::count_keys_with_prefix(db, transaction, &target_tag_prefix)?;
		let process_account_prefix = Self::pack(
			subspace,
			&(
				Kind::ProcessAccount.to_i32().unwrap(),
				id.to_bytes().as_ref(),
			),
		);
		let process_account_count =
			Self::count_keys_with_prefix(db, transaction, &process_account_prefix)?;

		Ok(child_process_count + process_account_count + process_sandbox_count + target_tag_count)
	}

	fn count_keys_with_prefix(
		db: &Db,
		transaction: &lmdb::RwTxn<'_>,
		prefix: &[u8],
	) -> tg::Result<u64> {
		let mut count = 0u64;
		let iter = db
			.prefix_iter(transaction, prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate keys with prefix"))?;
		for result in iter {
			result.map_err(|error| tg::error!(!error, "failed to read key"))?;
			count += 1;
		}
		Ok(count)
	}

	fn set_reference_count(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		node: &Node,
		reference_count: u64,
	) -> tg::Result<()> {
		match node {
			Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
			Node::Checkout(id) => {
				let key = crate::Key::Checkout(crate::checkout::Key::Checkout(id.clone()));
				let key = Self::pack(subspace, &key);
				if let Some(bytes) = db
					.get(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to get checkout"))?
				{
					let mut entry = tangram_index::checkout::Checkout::deserialize(bytes)?;
					entry.reference_count = reference_count;
					let bytes = entry.serialize()?;
					db.put(transaction, &key, &bytes)
						.map_err(|error| tg::error!(!error, "failed to put checkout"))?;
				}
			},
			Node::Object(id) => {
				let key = crate::Key::Object(crate::object::Key::Object(id.clone()));
				let key = Self::pack(subspace, &key);
				if let Some(bytes) = db
					.get(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to get object"))?
				{
					let mut object = tangram_index::object::Object::deserialize(bytes)?;
					object.reference_count = reference_count;
					let bytes = object.serialize()?;
					db.put(transaction, &key, &bytes)
						.map_err(|error| tg::error!(!error, "failed to put object"))?;
				}
			},
			Node::Process(id) => {
				let key = crate::Key::Process(crate::process::Key::Process(id.clone()));
				let key = Self::pack(subspace, &key);
				if let Some(bytes) = db
					.get(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to get process"))?
				{
					let mut process = tangram_index::process::Process::deserialize(bytes)?;
					process.reference_count = reference_count;
					let bytes = process.serialize()?;
					db.put(transaction, &key, &bytes)
						.map_err(|error| tg::error!(!error, "failed to put process"))?;
				}
			},
			Node::Sandbox(id) => {
				let key = crate::Key::Sandbox(crate::sandbox::Key::Sandbox(id.clone()));
				let key = Self::pack(subspace, &key);
				if let Some(bytes) = db
					.get(transaction, &key)
					.map_err(|error| tg::error!(!error, "failed to get sandbox"))?
				{
					let mut sandbox = tangram_index::sandbox::Sandbox::deserialize(bytes)?;
					sandbox.reference_count = reference_count;
					let bytes = sandbox.serialize()?;
					db.put(transaction, &key, &bytes)
						.map_err(|error| tg::error!(!error, "failed to put sandbox"))?;
				}
			},
		}
		Ok(())
	}

	fn delete_node(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		node: &Node,
	) -> tg::Result<()> {
		match node {
			Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
			Node::Checkout(id) => Self::delete_checkout(db, subspace, transaction, id),
			Node::Object(id) => Self::delete_object(db, subspace, transaction, id),
			Node::Process(id) => Self::delete_process(db, subspace, transaction, id),
			Node::Sandbox(id) => Self::delete_sandbox(db, subspace, transaction, id),
		}
	}

	pub(crate) fn delete_checkout(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::Id,
	) -> tg::Result<()> {
		Self::update_checkout_tokens(
			db,
			subspace,
			transaction,
			id,
			tangram_index::checkout::tokens::Update::Delete,
		)?;
		let key = crate::Key::Checkout(crate::checkout::Key::Checkout(id.clone()));
		let key = Self::pack(subspace, &key);
		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete checkout"))?;

		let id_bytes = id.to_bytes();
		let prefix = &(
			Kind::CheckoutDependency.to_i32().unwrap(),
			id_bytes.as_ref(),
		);
		let prefix = Self::pack(subspace, prefix);
		let iter = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate checkout dependency keys"))?;
		let mut entries = Vec::new();
		for result in iter {
			let (key, _) = result
				.map_err(|error| tg::error!(!error, "failed to read checkout dependency key"))?;
			let key = Self::unpack(subspace, key)?;
			let crate::Key::Checkout(crate::checkout::Key::CheckoutDependency {
				dependency, ..
			}) = &key
			else {
				return Err(tg::error!("expected checkout dependency key"));
			};
			let packed = Self::pack(subspace, &key);
			entries.push((packed, dependency.clone()));
		}

		for (key, _) in &entries {
			db.delete(transaction, key)
				.map_err(|error| tg::error!(!error, "failed to delete checkout dependency key"))?;
		}

		for (_, dependency) in entries {
			let key = crate::Key::Checkout(crate::checkout::Key::DependencyCheckout {
				checkout: id.clone(),
				dependency: dependency.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete dependency checkout key"))?;

			Self::decrement_checkout_reference_count(db, subspace, transaction, &dependency)?;
		}

		Ok(())
	}

	fn delete_object(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::object::Id,
	) -> tg::Result<()> {
		let resource = id.clone().into();
		Self::delete_materialized_permissions_for_resource(db, subspace, transaction, &resource)?;

		let key = crate::Key::Object(crate::object::Key::Object(id.clone()));
		let key = Self::pack(subspace, &key);
		let checkout = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get object"))?
			.and_then(|bytes| tangram_index::object::Object::deserialize(bytes).ok())
			.and_then(|obj| obj.checkout);

		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete object"))?;

		let id_bytes = id.to_bytes();
		Self::clear_update_propagated_versions(db, subspace, transaction, id_bytes.as_ref())?;
		let prefix = &(Kind::ObjectChild.to_i32().unwrap(), id_bytes.as_ref());
		let prefix = Self::pack(subspace, prefix);
		let iter = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate object child keys"))?;
		let mut entries = Vec::new();
		for result in iter {
			let (key, _) =
				result.map_err(|error| tg::error!(!error, "failed to read object child key"))?;
			let key = Self::unpack(subspace, key)?;
			let crate::Key::Object(crate::object::Key::ObjectChild { child, .. }) = &key else {
				return Err(tg::error!("expected object child key"));
			};
			let packed = Self::pack(subspace, &key);
			entries.push((packed, child.clone()));
		}
		for (key, _) in &entries {
			db.delete(transaction, key)
				.map_err(|error| tg::error!(!error, "failed to delete object child key"))?;
		}

		for (_, child) in &entries {
			let key = crate::Key::Object(crate::object::Key::ChildObject {
				child: child.clone(),
				object: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete child object key"))?;
			let key = crate::Key::Update(crate::update::Key::Propagation {
				child: tg::Either::Left(child.clone()),
				parent: tg::Either::Left(id.clone()),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the propagation"))?;
		}
		for (_, child) in entries {
			Self::decrement_object_reference_count(db, subspace, transaction, &child)?;
		}

		if let Some(checkout) = &checkout {
			let key = crate::Key::Object(crate::object::Key::ObjectCheckout {
				object: id.clone(),
				checkout: checkout.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete object checkout"))?;

			let key = crate::Key::Object(crate::object::Key::CheckoutObject {
				checkout: checkout.clone(),
				object: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete checkout object"))?;

			Self::decrement_checkout_reference_count(db, subspace, transaction, checkout)?;
		}

		Ok(())
	}

	fn delete_process(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::process::Id,
	) -> tg::Result<()> {
		let resource = id.clone().into();
		Self::delete_materialized_permissions_for_resource(db, subspace, transaction, &resource)?;
		let subject = tg::authorization::Subject::Process(id.clone());
		Self::delete_permissions_for_subject(db, subspace, transaction, &subject)?;

		let key = crate::Key::Process(crate::process::Key::Process(id.clone()));
		let key = Self::pack(subspace, &key);
		let process = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get process"))?
			.map(tangram_index::process::Process::deserialize)
			.transpose()?;
		if let Some(process) = &process {
			let key = crate::Key::Process(crate::process::Key::CommandCacheableProcess {
				command: process.command_id.clone(),
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key).map_err(|error| {
				tg::error!(!error, "failed to delete the command cacheable process key")
			})?;

			// Delete the creator and owner keys.
			if let Some(status) = process.status {
				for key in
					crate::process::Key::principals(&process.creator, &process.owner, status, id)
				{
					let key = Self::pack(subspace, &crate::Key::Process(key));
					db.delete(transaction, &key).map_err(|error| {
						tg::error!(!error, "failed to delete a process principal key")
					})?;
				}
			}

			// Delete the key of an unfinished process of its sandbox's boot.
			if let (Some(boot), Some(sandbox)) = (process.boot, &process.sandbox) {
				let key = crate::Key::Sandbox(crate::sandbox::Key::SandboxBootProcess {
					boot,
					process: id.clone(),
					sandbox: sandbox.clone(),
				});
				let key = Self::pack(subspace, &key);
				db.delete(transaction, &key).map_err(|error| {
					tg::error!(!error, "failed to delete the sandbox boot process key")
				})?;
			}

			// Delete the key that lists the process as unfinished.
			if let Some(created_at) = process.unfinished() {
				let key = crate::Key::Process(crate::process::Key::UnfinishedProcess {
					created_at,
					process: id.clone(),
				});
				let key = Self::pack(subspace, &key);
				db.delete(transaction, &key).map_err(|error| {
					tg::error!(!error, "failed to delete the unfinished process key")
				})?;
			}
		}
		db.delete(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to delete process"))?;
		Self::delete_process_data(db, subspace, transaction, id)?;
		let id_bytes = id.to_bytes();
		Self::clear_update_propagated_versions(db, subspace, transaction, id_bytes.as_ref())?;
		let prefix = &(Kind::ProcessChild.to_i32().unwrap(), id_bytes.as_ref());
		let prefix = Self::pack(subspace, prefix);
		let iter = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate process child keys"))?;
		let mut entries = Vec::new();
		for result in iter {
			let (key, _) =
				result.map_err(|error| tg::error!(!error, "failed to read process child key"))?;
			let key = Self::unpack(subspace, key)?;
			let crate::Key::Process(crate::process::Key::ProcessChild { child, .. }) = &key else {
				return Err(tg::error!("expected process child key"));
			};
			let packed = Self::pack(subspace, &key);
			entries.push((packed, child.clone()));
		}
		for (key, _) in &entries {
			db.delete(transaction, key)
				.map_err(|error| tg::error!(!error, "failed to delete process child key"))?;
		}

		for (_, child) in &entries {
			let key = crate::Key::Process(crate::process::Key::ChildProcess {
				child: child.clone(),
				parent: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete child process key"))?;
			let key = crate::Key::Update(crate::update::Key::Propagation {
				child: tg::Either::Right(child.clone()),
				parent: tg::Either::Right(id.clone()),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the propagation"))?;
		}
		for (_, child) in entries {
			Self::decrement_process_reference_count(db, subspace, transaction, &child)?;
		}

		let id_bytes = id.to_bytes();
		let prefix = &(Kind::ProcessObject.to_i32().unwrap(), id_bytes.as_ref());
		let prefix = Self::pack(subspace, prefix);
		let iter = db
			.prefix_iter(transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate process object keys"))?;
		let mut object_entries: Vec<(
			Vec<u8>,
			tg::object::Id,
			tangram_index::process::object::Kind,
		)> = Vec::new();
		for result in iter {
			let (key, _) =
				result.map_err(|error| tg::error!(!error, "failed to read process object key"))?;
			let key = Self::unpack(subspace, key)?;
			let crate::Key::Process(crate::process::Key::ProcessObject { kind, object, .. }) = &key
			else {
				return Err(tg::error!("expected process object key"));
			};
			let packed = Self::pack(subspace, &key);
			object_entries.push((packed, object.clone(), *kind));
		}
		for (key, _, _) in &object_entries {
			db.delete(transaction, key)
				.map_err(|error| tg::error!(!error, "failed to delete process object key"))?;
		}

		for (_, object, kind) in &object_entries {
			let key = crate::Key::Object(crate::object::Key::ObjectProcess {
				object: object.clone(),
				kind: *kind,
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete object process key"))?;
			let key = crate::Key::Update(crate::update::Key::Propagation {
				child: tg::Either::Left(object.clone()),
				parent: tg::Either::Right(id.clone()),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the propagation"))?;
		}
		for (_, object, _) in object_entries {
			Self::decrement_object_reference_count(db, subspace, transaction, &object)?;
		}

		Ok(())
	}

	fn delete_permissions_for_subject(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		subject: &tg::authorization::Subject,
	) -> tg::Result<()> {
		let prefix = &(
			Kind::SubjectPermission.to_i32().unwrap(),
			subject.to_string(),
		);
		let prefix = Self::pack(subspace, prefix);
		let iter = db
			.prefix_iter(&*transaction, &prefix)
			.map_err(|error| tg::error!(!error, "failed to iterate the subject permission keys"))?;
		let mut entries = Vec::new();
		for result in iter {
			let (key, value) = result
				.map_err(|error| tg::error!(!error, "failed to read the subject permission key"))?;
			let key = Self::unpack(subspace, key)?;
			let crate::Key::Permission(crate::permission::Key::SubjectPermission {
				resource, ..
			}) = key
			else {
				return Err(tg::error!("expected a subject permission key"));
			};
			let value = crate::permission::PermissionValue::deserialize(value)?;
			for (permission, source, expires_at) in value.source_expirations() {
				entries.push((expires_at, permission, resource.clone(), source));
			}
		}

		for (expires_at, permission, resource, source) in entries {
			let entry = crate::permission::PermissionIndexEntry {
				expires_at,
				permission,
				resource: &resource,
				subject,
			};
			Self::delete_permission_index_entry(db, subspace, transaction, &entry, source)?;
		}

		Ok(())
	}

	fn delete_sandbox(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::sandbox::Id,
	) -> tg::Result<()> {
		Self::delete_sandboxes_with_transaction(db, subspace, transaction, std::slice::from_ref(id))
	}

	fn delete_materialized_permissions_for_resource(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		resource: &tg::Id,
	) -> tg::Result<()> {
		// Collect the materialized permissions.
		let resource_bytes = resource.to_bytes();
		let prefix = &(
			Kind::ResourcePermission.to_i32().unwrap(),
			resource_bytes.as_ref(),
		);
		let prefix = Self::pack(subspace, prefix);
		let iter = db.prefix_iter(&*transaction, &prefix).map_err(|error| {
			tg::error!(!error, "failed to iterate the resource permission keys")
		})?;
		let mut entries = Vec::new();
		for result in iter {
			let (key, value) = result.map_err(|error| {
				tg::error!(!error, "failed to read the resource permission key")
			})?;
			let key = Self::unpack(subspace, key)?;
			let crate::Key::Permission(crate::permission::Key::ResourcePermission {
				subject, ..
			}) = key
			else {
				return Err(tg::error!("expected a resource permission key"));
			};
			let value = crate::permission::PermissionValue::deserialize(value)?;
			for (permission, source, expires_at) in value.source_expirations() {
				if source == crate::permission::PermissionSource::Materialized {
					entries.push((expires_at, permission, subject.clone()));
				}
			}
		}

		// Delete the materialized permissions.
		for (expires_at, permission, subject) in entries {
			let entry = crate::permission::PermissionIndexEntry {
				expires_at,
				permission,
				subject: &subject,
				resource,
			};
			Self::delete_permission_index_entry(
				db,
				subspace,
				transaction,
				&entry,
				crate::permission::PermissionSource::Materialized,
			)?;
		}

		Ok(())
	}

	pub(super) fn decrement_checkout_reference_count(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::Id,
	) -> tg::Result<()> {
		let key = crate::Key::Checkout(crate::checkout::Key::Checkout(id.clone()));
		let key = Self::pack(subspace, &key);
		if let Some(bytes) = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get checkout"))?
		{
			let mut entry = tangram_index::checkout::Checkout::deserialize(bytes)?;
			let reference_count = entry.reference_count;
			if reference_count > 1 {
				entry.reference_count = reference_count - 1;
				let bytes = entry.serialize()?;
				db.put(transaction, &key, &bytes)
					.map_err(|error| tg::error!(!error, "failed to put checkout"))?;
			} else {
				entry.reference_count = 0;
				let bytes = entry.serialize()?;
				db.put(transaction, &key, &bytes)
					.map_err(|error| tg::error!(!error, "failed to put checkout"))?;

				let key = crate::Key::Clean(crate::clean::Key::Checkout {
					id: id.clone(),
					touched_at: entry.touched_at,
				});
				let key = Self::pack(subspace, &key);
				db.put(transaction, &key, &[])
					.map_err(|error| tg::error!(!error, "failed to put clean key"))?;
			}
		}
		Ok(())
	}

	pub(super) fn decrement_object_reference_count(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::object::Id,
	) -> tg::Result<()> {
		let key = crate::Key::Object(crate::object::Key::Object(id.clone()));
		let key = Self::pack(subspace, &key);
		if let Some(bytes) = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get object"))?
		{
			let mut object = tangram_index::object::Object::deserialize(bytes)?;
			let reference_count = object.reference_count;
			if reference_count > 1 {
				object.reference_count = reference_count - 1;
				let bytes = object.serialize()?;
				db.put(transaction, &key, &bytes)
					.map_err(|error| tg::error!(!error, "failed to put object"))?;
			} else {
				object.reference_count = 0;
				let bytes = object.serialize()?;
				db.put(transaction, &key, &bytes)
					.map_err(|error| tg::error!(!error, "failed to put object"))?;

				let key = crate::Key::Clean(crate::clean::Key::Object {
					id: id.clone(),
					touched_at: object.touched_at,
				});
				let key = Self::pack(subspace, &key);
				db.put(transaction, &key, &[])
					.map_err(|error| tg::error!(!error, "failed to put clean key"))?;
			}
		}
		Ok(())
	}

	pub(super) fn decrement_process_reference_count(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		id: &tg::process::Id,
	) -> tg::Result<()> {
		let key = crate::Key::Process(crate::process::Key::Process(id.clone()));
		let key = Self::pack(subspace, &key);
		if let Some(bytes) = db
			.get(transaction, &key)
			.map_err(|error| tg::error!(!error, "failed to get process"))?
		{
			let mut process = tangram_index::process::Process::deserialize(bytes)?;
			let reference_count = process.reference_count;
			if reference_count > 1 {
				process.reference_count = reference_count - 1;
				let bytes = process.serialize()?;
				db.put(transaction, &key, &bytes)
					.map_err(|error| tg::error!(!error, "failed to put process"))?;
			} else {
				process.reference_count = 0;
				let bytes = process.serialize()?;
				db.put(transaction, &key, &bytes)
					.map_err(|error| tg::error!(!error, "failed to put process"))?;

				let key = crate::Key::Clean(crate::clean::Key::Process {
					id: id.clone(),
					touched_at: process.touched_at,
				});
				let key = Self::pack(subspace, &key);
				db.put(transaction, &key, &[])
					.map_err(|error| tg::error!(!error, "failed to put clean key"))?;
			}
		}
		Ok(())
	}
}
