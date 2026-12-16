mod key;
mod update;
pub(super) use key::{Key, NodeKind};

use {
	super::{Index, Kind},
	foundationdb as fdb,
	foundationdb_tuple::Subspace,
	futures::{StreamExt as _, TryStreamExt as _, future},
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

struct Candidate {
	node: Node,
	partition: u64,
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

pub(super) struct TransactionArg<'a> {
	pub batch_size: usize,
	pub max_object_touched_at: i64,
	pub max_process_touched_at: i64,
	pub max_sandbox_touched_at: i64,
	pub now: i64,
	pub partition_end: u64,
	pub partition_start: u64,
	pub partition_totals: crate::PartitionTotals,
	pub subspace: &'a Subspace,
	pub time_to_touch: std::time::Duration,
	pub txn: &'a fdb::Transaction,
	pub usage: Option<&'a tangram_index::clean::Usage>,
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
			partition_end,
			partition_start,
			time_to_touch,
			usage,
		} = arg;

		// Clean.
		let options = crate::transaction::Options {
			batch_priority: true,
			metrics: &self.metrics,
		};
		let subspace = self.subspace.clone();
		let partition_totals = self.partition_totals;
		let operation = async move |txn: &fdb::Transaction, batch_size: usize| {
			let arg = TransactionArg {
				batch_size,
				max_object_touched_at,
				max_process_touched_at,
				max_sandbox_touched_at,
				now,
				partition_end,
				partition_start,
				partition_totals,
				subspace: &subspace,
				time_to_touch,
				txn,
				usage: usage.as_ref(),
			};
			Self::clean_with_transaction(arg).await
		};
		let merge = |output: &mut tangram_index::clean::Output, next| output.merge(next);
		let output = crate::transaction::run_with_batch_size(
			&self.database,
			options,
			batch_size,
			operation,
			merge,
		)
		.await?;

		Ok(output)
	}

	pub(super) async fn clean_with_transaction(
		arg: TransactionArg<'_>,
	) -> tg::Result<ControlFlow<tangram_index::clean::Output, fdb::FdbError>> {
		let TransactionArg {
			batch_size,
			max_object_touched_at,
			max_process_touched_at,
			max_sandbox_touched_at,
			now,
			partition_end,
			partition_start,
			partition_totals,
			subspace,
			time_to_touch,
			txn,
			usage,
		} = arg;
		let partition_total = partition_totals.cleaning;

		// Read the oldest updates before writing, because reading an update queue fails after the transaction enqueues an update. An older update in any partition can still propagate to or from a node in this partition.
		let kind = tangram_index::update::Kind::Permission;
		let oldest_permission_update = Self::try_get_oldest_update_transaction_id_with_transaction(
			txn,
			subspace,
			kind,
			partition_totals.update(kind),
		);
		let kind = tangram_index::update::Kind::StorageAndMetadata;
		let oldest_storage_and_metadata_update =
			Self::try_get_oldest_update_transaction_id_with_transaction(
				txn,
				subspace,
				kind,
				partition_totals.update(kind),
			);
		let oldest_unfinished_process_created_at =
			Self::try_get_oldest_unfinished_process_created_at(txn, subspace);
		let oldest_runner_push_created_at =
			Self::try_get_oldest_runner_push_created_at(txn, subspace);
		let (
			oldest_permission_update,
			oldest_storage_and_metadata_update,
			oldest_unfinished_process_created_at,
			oldest_runner_push_created_at,
		) = futures::join!(
			oldest_permission_update,
			oldest_storage_and_metadata_update,
			oldest_unfinished_process_created_at,
			oldest_runner_push_created_at,
		);
		let oldest_permission_update = crate::propagate!(oldest_permission_update);
		let oldest_storage_and_metadata_update =
			crate::propagate!(oldest_storage_and_metadata_update);
		let oldest_unfinished_process_created_at =
			crate::propagate!(oldest_unfinished_process_created_at);
		let oldest_runner_push_created_at = crate::propagate!(oldest_runner_push_created_at);
		let oldest_unfinished_created_at = match (
			oldest_unfinished_process_created_at,
			oldest_runner_push_created_at,
		) {
			(Some(a), Some(b)) => Some(a.min(b)),
			(a, b) => a.or(b),
		};

		// Lower the cutoffs to the creation time of the oldest unfinished process or pending runner push, less the time to touch, so that the clean keeps every node that an unfinished process or pending runner push may use.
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

		let permissions = crate::propagate!(
			Self::delete_expired_permissions(
				txn,
				subspace,
				now,
				batch_size,
				partition_start,
				partition_end,
				partition_totals,
			)
			.await
		);
		let mut output = tangram_index::clean::Output {
			permissions,
			unfinished_cutoff,
			..Default::default()
		};
		let delegations = crate::propagate!(
			Self::delete_expired_delegations(
				txn,
				subspace,
				now,
				batch_size.saturating_sub(permissions),
				partition_total
			)
			.await
		);
		let syncs = crate::propagate!(
			Self::delete_expired_syncs(
				txn,
				subspace,
				now,
				batch_size.saturating_sub(permissions + delegations),
			)
			.await
		);
		let scheduler_processes = crate::propagate!(
			Self::delete_expired_scheduler_processes(
				txn,
				subspace,
				max_process_touched_at,
				batch_size.saturating_sub(permissions + delegations + syncs),
			)
			.await
		);
		let remaining_batch_size =
			batch_size.saturating_sub(permissions + delegations + syncs + scheduler_processes);
		let checkout_tokens = crate::propagate!(
			Self::delete_expired_checkout_tokens(txn, subspace, now, remaining_batch_size).await
		);
		let remaining_batch_size = remaining_batch_size.saturating_sub(checkout_tokens);
		let process_tokens = crate::propagate!(
			Self::delete_expired_process_tokens(txn, subspace, now, remaining_batch_size).await
		);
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
		let candidates = crate::propagate!(
			Self::clean_candidates(
				txn,
				subspace,
				&cutoffs,
				remaining_batch_size,
				partition_start,
				partition_end,
			)
			.await
		);

		for candidate in &candidates {
			match &candidate.node {
				Node::AccountObject { account, object } => {
					crate::propagate!(
						Self::clean_account_object_entry(
							txn,
							subspace,
							account,
							object,
							now,
							candidate.partition,
							candidate.touched_at,
							partition_totals,
						)
						.await
					);
					continue;
				},
				Node::AccountProcess { account, process } => {
					crate::propagate!(
						Self::clean_account_process_entry(
							txn,
							subspace,
							account,
							process,
							now,
							candidate.partition,
							candidate.touched_at,
							partition_totals,
						)
						.await
					);
					continue;
				},
				Node::Checkout(_) | Node::Object(_) | Node::Process(_) | Node::Sandbox(_) => {},
			}
			let touched_at =
				crate::propagate!(Self::get_touched_at(txn, subspace, &candidate.node).await);
			if touched_at != Some(candidate.touched_at) {
				Self::delete_clean_key(txn, subspace, candidate);
				continue;
			}

			// Keep an unfinished process and delete its clean key, because the put that finishes the process writes a new one.
			if let Node::Process(id) = &candidate.node {
				let process = crate::propagate!(
					Self::try_get_process_with_transaction(txn, subspace, id).await
				)
				.ok_or_else(|| tg::error!(%id, "the clean key referenced a missing process"))?;
				if !process.cleanable() {
					Self::delete_clean_key(txn, subspace, candidate);
					continue;
				}
			}

			let reference_count = match &candidate.node {
				Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
				Node::Checkout(id) => {
					crate::propagate!(
						Self::compute_checkout_reference_count(txn, subspace, id).await
					)
				},
				Node::Object(id) => {
					crate::propagate!(Self::compute_object_reference_count(txn, subspace, id).await)
				},
				Node::Process(id) => {
					crate::propagate!(
						Self::compute_process_reference_count(txn, subspace, id).await
					)
				},
				Node::Sandbox(_) => 0,
			};

			let (node, put) = if reference_count > 0 {
				crate::propagate!(
					Self::set_reference_count(txn, subspace, &candidate.node, reference_count)
						.await
				);
				(None, None)
			} else {
				let put = match &candidate.node {
					Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
					Node::Checkout(id) => {
						let checkout = crate::propagate!(
							Self::try_get_checkout_with_transaction(txn, subspace, id).await
						)
						.ok_or_else(
							|| tg::error!(%id, "the clean key referenced a missing checkout"),
						)?;
						Some(checkout.put)
					},
					Node::Object(id) => {
						let object = crate::propagate!(
							Self::try_get_object_with_transaction(txn, subspace, id).await
						)
						.ok_or_else(
							|| tg::error!(%id, "the clean key referenced a missing object"),
						)?;
						Some(object.put)
					},
					Node::Process(_) | Node::Sandbox(_) => None,
				};
				crate::propagate!(
					Self::delete_node(txn, subspace, &candidate.node, partition_total).await
				);
				(Some(candidate.node.clone()), put)
			};

			Self::delete_clean_key(txn, subspace, candidate);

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
		let propagated_versions = crate::propagate!(
			Self::clean_update_propagated_versions(
				txn,
				subspace,
				remaining_batch_size,
				partition_start,
				partition_end,
				oldest_permission_update,
			)
			.await
		);
		let remaining_batch_size = remaining_batch_size.saturating_sub(propagated_versions);
		let propagations = crate::propagate!(
			Self::clean_update_propagations(
				txn,
				subspace,
				remaining_batch_size,
				partition_start,
				partition_end,
				oldest_storage_and_metadata_update,
			)
			.await
		);
		let remaining_batch_size = remaining_batch_size.saturating_sub(propagations);
		output.done = checkout_tokens == 0
			&& process_tokens == 0
			&& delegations == 0
			&& permissions == 0
			&& scheduler_processes == 0
			&& syncs == 0
			&& candidates.is_empty()
			&& propagated_versions == 0
			&& propagations == 0;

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
				let expired = crate::propagate!(
					Self::expire_usage_with_transaction(
						txn,
						subspace,
						&arg,
						partition_totals.usage_aggregation
					)
					.await
				);
				output.done &= expired.done;
				output.usage = expired.deleted;
			}
		}

		Ok(ControlFlow::Break(output))
	}

	async fn try_get_oldest_unfinished_process_created_at(
		txn: &fdb::Transaction,
		subspace: &Subspace,
	) -> tg::Result<ControlFlow<Option<i64>, fdb::FdbError>> {
		let kind = Kind::UnfinishedProcess.to_i32().unwrap();
		let begin = Self::pack(subspace, &(kind,));
		let end = Self::pack(subspace, &(kind.saturating_add(1),));
		let range = fdb::RangeOption {
			begin: fdb::KeySelector::first_greater_or_equal(begin),
			end: fdb::KeySelector::first_greater_or_equal(end),
			limit: Some(1),
			mode: fdb::options::StreamingMode::WantAll,
			..Default::default()
		};

		// Read without a snapshot, so that a process that becomes unfinished before the oldest one during the clean conflicts with the clean.
		let result = txn.get_range(&range, 1, false).await;
		let entries = crate::retry!(result);
		let Some(entry) = entries.first() else {
			return Ok(ControlFlow::Break(None));
		};
		let crate::Key::Process(crate::process::Key::UnfinishedProcess { created_at, .. }) =
			Self::unpack(subspace, entry.key())?
		else {
			return Err(tg::error!("expected an unfinished process key"));
		};

		Ok(ControlFlow::Break(Some(created_at)))
	}

	async fn clean_candidates(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		cutoffs: &[(NodeKind, i64)],
		batch_size: usize,
		partition_start: u64,
		partition_end: u64,
	) -> tg::Result<ControlFlow<Vec<Candidate>, fdb::FdbError>> {
		let key_kind = Kind::Clean.to_i32().unwrap();
		let mut candidates = Vec::new();
		for partition in partition_start..partition_end {
			let remaining = batch_size.saturating_sub(candidates.len());
			if remaining == 0 {
				break;
			}

			// Bound each kind's scan by its own expiration cutoff.
			let mut streams = Vec::new();
			for &(node_kind, max_touched_at) in cutoffs {
				let node_kind = node_kind.to_i32().unwrap();
				let begin = Self::pack(subspace, &(key_kind, partition, node_kind));
				let prefix =
					Self::pack(subspace, &(key_kind, partition, node_kind, max_touched_at));
				let end = Subspace::from_bytes(prefix).range().1;
				let range = fdb::RangeOption {
					begin: fdb::KeySelector::first_greater_or_equal(begin),
					end: fdb::KeySelector::first_greater_or_equal(end),
					limit: Some(remaining),
					mode: fdb::options::StreamingMode::Iterator,
					..Default::default()
				};
				let stream = txn.get_ranges_keyvalues(range, false);
				streams.push(stream);
			}

			// Read the range heads together and preserve transaction retry errors.
			let futures = streams
				.iter_mut()
				.map(|stream| async move { stream.next().await.transpose() });
			let result = future::try_join_all(futures).await;
			let entries = crate::retry!(result);
			let mut heads = entries
				.into_iter()
				.map(|entry| {
					entry
						.map(|entry| Self::clean_candidate(subspace, entry.key()))
						.transpose()
				})
				.collect::<tg::Result<Vec<_>>>()?;

			// Merge the ranges by timestamp, breaking ties in the numeric kind order.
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
					let result = streams[index].next().await.transpose();
					let entry = crate::retry!(result);
					heads[index] = entry
						.map(|entry| Self::clean_candidate(subspace, entry.key()))
						.transpose()?;
				}
			}
		}

		Ok(ControlFlow::Break(candidates))
	}

	fn clean_candidate(subspace: &Subspace, key: &[u8]) -> tg::Result<Candidate> {
		let key = Self::unpack(subspace, key)?;
		let crate::Key::Clean(key) = key else {
			return Err(tg::error!("expected clean key"));
		};
		let (node, partition, touched_at) = match key {
			Key::AccountObject {
				account,
				object,
				partition,
				touched_at,
			} => (
				Node::AccountObject { account, object },
				partition,
				touched_at,
			),
			Key::AccountProcess {
				account,
				partition,
				process,
				touched_at,
			} => (
				Node::AccountProcess { account, process },
				partition,
				touched_at,
			),
			Key::Checkout {
				id,
				partition,
				touched_at,
			} => (Node::Checkout(id), partition, touched_at),
			Key::Object {
				id,
				partition,
				touched_at,
			} => (Node::Object(id), partition, touched_at),
			Key::Process {
				id,
				partition,
				touched_at,
			} => (Node::Process(id), partition, touched_at),
			Key::Sandbox {
				id,
				partition,
				touched_at,
			} => (Node::Sandbox(id), partition, touched_at),
		};
		let candidate = Candidate {
			node,
			partition,
			touched_at,
		};

		Ok(candidate)
	}

	async fn delete_expired_permissions(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		now: i64,
		batch_size: usize,
		partition_start: u64,
		partition_end: u64,
		partition_totals: crate::PartitionTotals,
	) -> tg::Result<ControlFlow<usize, fdb::FdbError>> {
		let partition_total = partition_totals.cleaning;
		let key_kind = Kind::PermissionExpiresAt.to_i32().unwrap();
		let mut args = Vec::new();
		for partition in partition_start..partition_end {
			if args.len() >= batch_size {
				break;
			}
			let begin = Self::pack(subspace, &(key_kind, partition, i64::MIN));
			let end = Self::pack(subspace, &(key_kind, partition, now.saturating_add(1)));
			let range = fdb::RangeOption {
				begin: fdb::KeySelector::first_greater_or_equal(&begin),
				end: fdb::KeySelector::first_greater_or_equal(&end),
				mode: fdb::options::StreamingMode::Iterator,
				..Default::default()
			};
			let mut entries = txn.get_ranges_keyvalues(range, false);
			while args.len() < batch_size {
				let result = entries.next().await.transpose();
				let Some(entry) = crate::retry!(result) else {
					break;
				};
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Permission(crate::permission::Key::PermissionExpiresAt {
					expires_at,
					resource,
					subject,
					permission,
					source,
					..
				}) = key
				else {
					return Err(tg::error!("expected a permission expiration key"));
				};
				args.push((expires_at, permission, resource, source, subject));
			}
		}
		let count = args.len();
		for (expires_at, permission, resource, source, subject) in args {
			let entry = crate::permission::PermissionIndexEntry {
				expires_at: Some(expires_at),
				permission,
				subject: &subject,
				resource: &resource,
			};
			crate::propagate!(
				Self::delete_permission_index_entry(
					txn,
					subspace,
					&entry,
					source,
					partition_total,
				)
				.await
			);
			Self::enqueue_permission_update(
				txn,
				subspace,
				&resource,
				&subject,
				permission,
				partition_totals.permissions,
			);
		}
		Ok(ControlFlow::Break(count))
	}

	async fn get_touched_at(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		node: &Node,
	) -> tg::Result<ControlFlow<Option<i64>, fdb::FdbError>> {
		let touched_at = match node {
			Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
			Node::Checkout(id) => {
				let entry = crate::propagate!(
					Self::try_get_checkout_with_transaction(txn, subspace, id).await
				);
				entry.map(|entry| entry.touched_at)
			},
			Node::Object(id) => {
				let object = crate::propagate!(
					Self::try_get_object_with_transaction(txn, subspace, id).await
				)
				.ok_or_else(|| tg::error!(%id, "the clean key referenced a missing object"))?;
				Some(object.touched_at)
			},
			Node::Process(id) => {
				let process = crate::propagate!(
					Self::try_get_process_with_transaction(txn, subspace, id).await
				)
				.ok_or_else(|| tg::error!(%id, "the clean key referenced a missing process"))?;
				Some(process.touched_at)
			},
			Node::Sandbox(id) => {
				let sandbox = crate::propagate!(
					Self::try_get_sandbox_with_transaction(txn, subspace, id).await
				)
				.ok_or_else(|| tg::error!(%id, "the clean key referenced a missing sandbox"))?;
				Some(sandbox.touched_at)
			},
		};

		Ok(ControlFlow::Break(touched_at))
	}

	fn delete_clean_key(txn: &fdb::Transaction, subspace: &Subspace, candidate: &Candidate) {
		let key = match &candidate.node {
			Node::AccountObject { account, object } => {
				crate::Key::Clean(crate::clean::Key::AccountObject {
					account: account.clone(),
					object: object.clone(),
					partition: candidate.partition,
					touched_at: candidate.touched_at,
				})
			},
			Node::AccountProcess { account, process } => {
				crate::Key::Clean(crate::clean::Key::AccountProcess {
					account: account.clone(),
					partition: candidate.partition,
					process: process.clone(),
					touched_at: candidate.touched_at,
				})
			},
			Node::Checkout(id) => crate::Key::Clean(crate::clean::Key::Checkout {
				id: id.clone(),
				partition: candidate.partition,
				touched_at: candidate.touched_at,
			}),
			Node::Object(id) => crate::Key::Clean(crate::clean::Key::Object {
				id: id.clone(),
				partition: candidate.partition,
				touched_at: candidate.touched_at,
			}),
			Node::Process(id) => crate::Key::Clean(crate::clean::Key::Process {
				id: id.clone(),
				partition: candidate.partition,
				touched_at: candidate.touched_at,
			}),
			Node::Sandbox(id) => crate::Key::Clean(crate::clean::Key::Sandbox {
				id: id.clone(),
				partition: candidate.partition,
				touched_at: candidate.touched_at,
			}),
		};
		let key = Self::pack(subspace, &key);
		txn.clear(&key);
	}

	async fn compute_checkout_reference_count(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Id,
	) -> tg::Result<ControlFlow<u64, fdb::FdbError>> {
		let id = id.to_bytes();
		let result = futures::try_join!(
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::CheckoutObject, id.as_ref()),
			Self::count_entries_for_kind_and_id(
				txn,
				subspace,
				Kind::DependencyCheckout,
				id.as_ref(),
			),
		);
		let (checkout_object_count, dependency_checkout_count) = crate::retry!(result);
		let count = checkout_object_count + dependency_checkout_count;

		Ok(ControlFlow::Break(count))
	}

	async fn compute_object_reference_count(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
	) -> tg::Result<ControlFlow<u64, fdb::FdbError>> {
		let id = id.to_bytes();
		let result = futures::try_join!(
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::ChildObject, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::PermissionUpdate, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::ObjectAccount, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::ObjectProcess, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::UsageUpdate, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::TargetTag, id.as_ref()),
		);
		let (
			child_object_count,
			permission_update_count,
			object_account_count,
			object_process_count,
			usage_update_count,
			target_tag_count,
		) = crate::retry!(result);
		let count = child_object_count
			+ permission_update_count
			+ object_account_count
			+ object_process_count
			+ usage_update_count
			+ target_tag_count;

		Ok(ControlFlow::Break(count))
	}

	async fn compute_process_reference_count(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
	) -> tg::Result<ControlFlow<u64, fdb::FdbError>> {
		let id = id.to_bytes();
		let result = futures::try_join!(
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::ChildProcess, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::PermissionUpdate, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::ProcessAccount, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::ProcessSandbox, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::UsageUpdate, id.as_ref()),
			Self::count_entries_for_kind_and_id(txn, subspace, Kind::TargetTag, id.as_ref()),
		);
		let (
			child_process_count,
			permission_update_count,
			process_account_count,
			process_sandbox_count,
			usage_update_count,
			target_tag_count,
		) = crate::retry!(result);
		let count = child_process_count
			+ permission_update_count
			+ process_account_count
			+ process_sandbox_count
			+ usage_update_count
			+ target_tag_count;

		Ok(ControlFlow::Break(count))
	}

	async fn count_entries_for_kind_and_id(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		kind: Kind,
		id: &[u8],
	) -> Result<u64, fdb::FdbError> {
		let prefix = (kind.to_i32().unwrap(), id);
		let prefix = Self::pack(subspace, &prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		let count = txn
			.get_ranges_keyvalues(range, false)
			.try_fold(0u64, |count, _| future::ready(Ok(count + 1)))
			.await?;

		Ok(count)
	}

	async fn set_reference_count(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		node: &Node,
		reference_count: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		match node {
			Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
			Node::Checkout(id) => {
				let key = crate::Key::Checkout(crate::checkout::Key::Checkout(id.clone()));
				let key = Self::pack(subspace, &key);
				let result = txn.get(&key, false).await;
				if let Some(bytes) = crate::retry!(result) {
					let mut entry = tangram_index::checkout::Checkout::deserialize(&bytes)?;
					entry.reference_count = reference_count;
					let bytes = entry.serialize()?;
					txn.set(&key, &bytes);
				}
			},
			Node::Object(id) => {
				let key = crate::Key::Object(crate::object::Key::Object(id.clone()));
				let key = Self::pack(subspace, &key);
				let result = txn.get(&key, false).await;
				if let Some(bytes) = crate::retry!(result) {
					let mut object = tangram_index::object::Object::deserialize(&bytes)?;
					object.reference_count = reference_count;
					let bytes = object.serialize()?;
					txn.set(&key, &bytes);
				}
			},
			Node::Process(id) => {
				let key = crate::Key::Process(crate::process::Key::Process(id.clone()));
				let key = Self::pack(subspace, &key);
				let result = txn.get(&key, false).await;
				if let Some(bytes) = crate::retry!(result) {
					let mut process = tangram_index::process::Process::deserialize(&bytes)?;
					process.reference_count = reference_count;
					let bytes = process.serialize()?;
					txn.set(&key, &bytes);
				}
			},
			Node::Sandbox(id) => {
				let key = crate::Key::Sandbox(crate::sandbox::Key::Sandbox(id.clone()));
				let key = Self::pack(subspace, &key);
				let result = txn.get(&key, false).await;
				if let Some(bytes) = crate::retry!(result) {
					let mut sandbox = tangram_index::sandbox::Sandbox::deserialize(&bytes)?;
					sandbox.reference_count = reference_count;
					let bytes = sandbox.serialize()?;
					txn.set(&key, &bytes);
				}
			},
		}
		Ok(ControlFlow::Break(()))
	}

	async fn delete_node(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		node: &Node,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		match node {
			Node::AccountObject { .. } | Node::AccountProcess { .. } => unreachable!(),
			Node::Checkout(id) => Self::delete_checkout(txn, subspace, id, partition_total).await,
			Node::Object(id) => Self::delete_object(txn, subspace, id, partition_total).await,
			Node::Process(id) => Self::delete_process(txn, subspace, id, partition_total).await,
			Node::Sandbox(id) => Self::delete_sandbox(txn, subspace, id, partition_total).await,
		}
	}

	pub(crate) async fn delete_checkout(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		crate::propagate!(
			Self::update_checkout_tokens(
				txn,
				subspace,
				id,
				tangram_index::checkout::tokens::Update::Delete
			)
			.await
		);
		let key = crate::Key::Checkout(crate::checkout::Key::Checkout(id.clone()));
		let key = Self::pack(subspace, &key);
		txn.clear(&key);

		let id_bytes = id.to_bytes();
		let prefix = (
			Kind::CheckoutDependency.to_i32().unwrap(),
			id_bytes.as_ref(),
		);
		let prefix = Self::pack(subspace, &prefix);
		let range_subspace = Subspace::from_bytes(prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&range_subspace)
		};
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let dependencies = entries
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Checkout(crate::checkout::Key::CheckoutDependency {
					dependency,
					..
				}) = key
				else {
					return Err(tg::error!("expected a checkout dependency key"));
				};
				Ok(dependency)
			})
			.collect::<tg::Result<Vec<_>>>()?;

		let (begin, end) = range_subspace.range();
		txn.clear_range(&begin, &end);

		for dependency in dependencies {
			let key = crate::Key::Checkout(crate::checkout::Key::DependencyCheckout {
				checkout: id.clone(),
				dependency: dependency.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);

			crate::propagate!(
				Self::decrement_checkout_reference_count(
					txn,
					subspace,
					&dependency,
					partition_total,
				)
				.await
			);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn delete_object(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let resource = id.clone().into();
		crate::propagate!(
			Self::delete_materialized_permissions_for_resource(
				txn,
				subspace,
				&resource,
				partition_total,
			)
			.await
		);

		// Read the object and its children.
		let key = crate::Key::Object(crate::object::Key::Object(id.clone()));
		let key = Self::pack(subspace, &key);
		let id_bytes = id.to_bytes();
		let prefix = (Kind::ObjectChild.to_i32().unwrap(), id_bytes.as_ref());
		let prefix = Self::pack(subspace, &prefix);
		let range_subspace = Subspace::from_bytes(prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&range_subspace)
		};
		let (object, entries) = futures::join!(
			txn.get(&key, false),
			txn.get_ranges_keyvalues(range, false)
				.try_collect::<Vec<_>>(),
		);
		let checkout = crate::retry!(object)
			.and_then(|bytes| tangram_index::object::Object::deserialize(&bytes).ok())
			.and_then(|obj| obj.checkout);
		let entries = crate::retry!(entries);

		// Delete the object.
		txn.clear(&key);
		Self::clear_update_propagated_versions(txn, subspace, id_bytes.as_ref());

		// Delete the children.
		let children = entries
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Object(crate::object::Key::ObjectChild { child, .. }) = key else {
					return Err(tg::error!("expected object child key"));
				};
				Ok(child)
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let (begin, end) = range_subspace.range();
		txn.clear_range(&begin, &end);
		for child in &children {
			let key = crate::Key::Object(crate::object::Key::ChildObject {
				child: child.clone(),
				object: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);
			let key = crate::Key::Update(crate::update::Key::Propagation {
				child: tg::Either::Left(child.clone()),
				parent: tg::Either::Left(id.clone()),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);
		}
		let results = future::try_join_all(children.iter().map(|child| {
			Self::decrement_object_reference_count(txn, subspace, child, partition_total)
		}))
		.await?;
		for result in results {
			match result {
				ControlFlow::Break(()) => (),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}

		// Delete the checkout.
		if let Some(checkout) = &checkout {
			let key = crate::Key::Object(crate::object::Key::ObjectCheckout {
				object: id.clone(),
				checkout: checkout.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);

			let key = crate::Key::Object(crate::object::Key::CheckoutObject {
				checkout: checkout.clone(),
				object: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);

			crate::propagate!(
				Self::decrement_checkout_reference_count(txn, subspace, checkout, partition_total,)
					.await
			);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn delete_process(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let resource = id.clone().into();
		crate::propagate!(
			Self::delete_materialized_permissions_for_resource(
				txn,
				subspace,
				&resource,
				partition_total,
			)
			.await
		);
		let subject = tg::authorization::Subject::Process(id.clone());
		crate::propagate!(
			Self::delete_permissions_for_subject(txn, subspace, &subject, partition_total).await
		);

		// Read the process, its children, and its objects.
		let key = crate::Key::Process(crate::process::Key::Process(id.clone()));
		let key = Self::pack(subspace, &key);
		let id_bytes = id.to_bytes();
		let prefix = (Kind::ProcessChild.to_i32().unwrap(), id_bytes.as_ref());
		let prefix = Self::pack(subspace, &prefix);
		let children_subspace = Subspace::from_bytes(prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&children_subspace)
		};
		let children_future = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>();
		let prefix = (Kind::ProcessObject.to_i32().unwrap(), id_bytes.as_ref());
		let prefix = Self::pack(subspace, &prefix);
		let objects_subspace = Subspace::from_bytes(prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&objects_subspace)
		};
		let objects_future = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>();
		let (process, child_entries, object_entries) =
			futures::join!(txn.get(&key, false), children_future, objects_future);
		let process = crate::retry!(process)
			.map(|bytes| tangram_index::process::Process::deserialize(&bytes))
			.transpose()?;
		let child_entries = crate::retry!(child_entries);
		let object_entries = crate::retry!(object_entries);

		// Delete the process.
		if let Some(process) = &process {
			let key = crate::Key::Process(crate::process::Key::CommandCacheableProcess {
				command: process.command_id.clone(),
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);

			// Clear the creator and owner keys.
			if let Some(status) = process.status {
				for key in
					crate::process::Key::principals(&process.creator, &process.owner, status, id)
				{
					let key = Self::pack(subspace, &crate::Key::Process(key));
					txn.clear(&key);
				}
			}

			// Clear the key of an unfinished process of its sandbox's boot.
			if let (Some(boot), Some(sandbox)) = (process.boot, &process.sandbox) {
				let key = crate::Key::Sandbox(crate::sandbox::Key::SandboxBootProcess {
					boot,
					process: id.clone(),
					sandbox: sandbox.clone(),
				});
				let key = Self::pack(subspace, &key);
				txn.clear(&key);
			}

			// Clear the key that lists the process as unfinished.
			if let Some(created_at) = process.unfinished() {
				let key = crate::Key::Process(crate::process::Key::UnfinishedProcess {
					created_at,
					process: id.clone(),
				});
				let key = Self::pack(subspace, &key);
				txn.clear(&key);
			}
		}
		txn.clear(&key);
		Self::delete_process_data(txn, subspace, id);
		Self::clear_update_propagated_versions(txn, subspace, id_bytes.as_ref());

		// Delete the children.
		let children = child_entries
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Process(crate::process::Key::ProcessChild { child, .. }) = key
				else {
					return Err(tg::error!("expected process child key"));
				};
				Ok(child)
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let (begin, end) = children_subspace.range();
		txn.clear_range(&begin, &end);
		for child in &children {
			let key = crate::Key::Process(crate::process::Key::ChildProcess {
				child: child.clone(),
				parent: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);
			let key = crate::Key::Update(crate::update::Key::Propagation {
				child: tg::Either::Right(child.clone()),
				parent: tg::Either::Right(id.clone()),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);
		}
		for child in children {
			crate::propagate!(
				Self::decrement_process_reference_count(txn, subspace, &child, partition_total)
					.await
			);
		}

		// Delete the objects.
		let object_processes = object_entries
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Process(crate::process::Key::ProcessObject {
					kind, object, ..
				}) = key
				else {
					return Err(tg::error!("expected process object key"));
				};
				Ok((object, kind))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let (begin, end) = objects_subspace.range();
		txn.clear_range(&begin, &end);
		for (object, kind) in &object_processes {
			let key = crate::Key::Object(crate::object::Key::ObjectProcess {
				object: object.clone(),
				kind: *kind,
				process: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);
			let key = crate::Key::Update(crate::update::Key::Propagation {
				child: tg::Either::Left(object.clone()),
				parent: tg::Either::Right(id.clone()),
			});
			let key = Self::pack(subspace, &key);
			txn.clear(&key);
		}
		for (object, _) in object_processes {
			crate::propagate!(
				Self::decrement_object_reference_count(txn, subspace, &object, partition_total)
					.await
			);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn delete_permissions_for_subject(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		subject: &tg::authorization::Subject,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let prefix = (
			Kind::SubjectPermission.to_i32().unwrap(),
			subject.to_string(),
		);
		let prefix = Self::pack(subspace, &prefix);
		let range_subspace = Subspace::from_bytes(prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&range_subspace)
		};
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let values = crate::retry!(result);
		let entries = values
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Permission(crate::permission::Key::SubjectPermission {
					resource,
					..
				}) = key
				else {
					return Err(tg::error!("expected a subject permission key"));
				};
				let value = crate::permission::PermissionValue::deserialize(entry.value())?;
				let entries = value
					.source_expirations()
					.into_iter()
					.map(|(permission, source, expires_at)| {
						(expires_at, permission, resource.clone(), source)
					})
					.collect::<Vec<_>>();
				Ok(entries)
			})
			.collect::<tg::Result<Vec<_>>>()?
			.into_iter()
			.flatten()
			.collect::<Vec<_>>();

		for (expires_at, permission, resource, source) in entries {
			crate::propagate!(
				Self::delete_permission_index_entry(
					txn,
					subspace,
					&crate::permission::PermissionIndexEntry {
						expires_at,
						permission,
						resource: &resource,
						subject,
					},
					source,
					partition_total,
				)
				.await
			);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn delete_sandbox(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::sandbox::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		Self::delete_sandboxes_with_transaction(
			txn,
			subspace,
			std::slice::from_ref(id),
			partition_total,
		)
		.await
	}

	async fn delete_materialized_permissions_for_resource(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		resource: &tg::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Collect the materialized permissions.
		let resource_bytes = resource.to_bytes();
		let prefix = (
			Kind::ResourcePermission.to_i32().unwrap(),
			resource_bytes.as_ref(),
		);
		let prefix = Self::pack(subspace, &prefix);
		let range_subspace = Subspace::from_bytes(prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&range_subspace)
		};
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let values = crate::retry!(result);
		let entries = values
			.iter()
			.map(|entry| {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Permission(crate::permission::Key::ResourcePermission {
					subject,
					..
				}) = key
				else {
					return Err(tg::error!("expected a resource permission key"));
				};
				let value = crate::permission::PermissionValue::deserialize(entry.value())?;
				let entries = value
					.source_expirations()
					.into_iter()
					.filter(|(_, source, _)| {
						*source == crate::permission::PermissionSource::Materialized
					})
					.map(|(permission, _, expires_at)| (expires_at, permission, subject.clone()))
					.collect::<Vec<_>>();
				Ok(entries)
			})
			.collect::<tg::Result<Vec<_>>>()?
			.into_iter()
			.flatten()
			.collect::<Vec<_>>();

		// Delete the materialized permissions.
		for (expires_at, permission, subject) in entries {
			crate::propagate!(
				Self::delete_permission_index_entry(
					txn,
					subspace,
					&crate::permission::PermissionIndexEntry {
						expires_at,
						permission,
						subject: &subject,
						resource,
					},
					crate::permission::PermissionSource::Materialized,
					partition_total,
				)
				.await
			);
		}

		Ok(ControlFlow::Break(()))
	}

	async fn decrement_checkout_reference_count(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let key = crate::Key::Checkout(crate::checkout::Key::Checkout(id.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let Some(bytes) = crate::retry!(result) else {
			return Ok(ControlFlow::Break(()));
		};
		let mut entry = tangram_index::checkout::Checkout::deserialize(&bytes)?;
		let reference_count = entry.reference_count;
		if reference_count > 1 {
			entry.reference_count = reference_count - 1;
			let bytes = entry.serialize()?;
			txn.set(&key, &bytes);
		} else {
			entry.reference_count = 0;
			let bytes = entry.serialize()?;
			txn.set(&key, &bytes);

			let id_bytes = id.to_bytes();
			let partition = Self::partition_for_id(id_bytes.as_ref(), partition_total);
			let key = crate::Key::Clean(crate::clean::Key::Checkout {
				id: id.clone(),
				partition,
				touched_at: entry.touched_at,
			});
			let clean_key = Self::pack(subspace, &key);
			txn.set(&clean_key, &[]);
		}
		Ok(ControlFlow::Break(()))
	}

	pub(super) async fn decrement_object_reference_count(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let key = crate::Key::Object(crate::object::Key::Object(id.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let Some(bytes) = crate::retry!(result) else {
			return Ok(ControlFlow::Break(()));
		};
		let mut object = tangram_index::object::Object::deserialize(&bytes)?;
		let reference_count = object.reference_count;
		if reference_count > 1 {
			object.reference_count = reference_count - 1;
			let bytes = object.serialize()?;
			txn.set(&key, &bytes);
		} else {
			object.reference_count = 0;
			let bytes = object.serialize()?;
			txn.set(&key, &bytes);

			let id_bytes = id.to_bytes();
			let partition = Self::partition_for_id(id_bytes.as_ref(), partition_total);
			let key = crate::Key::Clean(crate::clean::Key::Object {
				id: id.clone(),
				partition,
				touched_at: object.touched_at,
			});
			let clean_key = Self::pack(subspace, &key);
			txn.set(&clean_key, &[]);
		}
		Ok(ControlFlow::Break(()))
	}

	pub(super) async fn decrement_process_reference_count(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let key = crate::Key::Process(crate::process::Key::Process(id.clone()));
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let Some(bytes) = crate::retry!(result) else {
			return Ok(ControlFlow::Break(()));
		};
		let mut process = tangram_index::process::Process::deserialize(&bytes)?;
		let reference_count = process.reference_count;
		if reference_count > 1 {
			process.reference_count = reference_count - 1;
			let bytes = process.serialize()?;
			txn.set(&key, &bytes);
		} else {
			process.reference_count = 0;
			let bytes = process.serialize()?;
			txn.set(&key, &bytes);

			let id_bytes = id.to_bytes();
			let partition = Self::partition_for_id(id_bytes.as_ref(), partition_total);
			let key = crate::Key::Clean(crate::clean::Key::Process {
				id: id.clone(),
				partition,
				touched_at: process.touched_at,
			});
			let clean_key = Self::pack(subspace, &key);
			txn.set(&clean_key, &[]);
		}
		Ok(ControlFlow::Break(()))
	}
}
