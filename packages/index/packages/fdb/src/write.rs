use {
	super::Index, foundationdb as fdb, foundationdb_tuple as fdbt, std::ops::ControlFlow,
	tangram_client::prelude::*,
};

pub(crate) mod queue;
pub(crate) mod size;
pub(crate) mod task;

impl Index {
	pub async fn write(
		&self,
		arg: tangram_index::write::Arg,
	) -> tg::Result<tg::Result<Vec<tangram_index::write::Output>>> {
		if arg.is_empty() {
			return Ok(Ok(Vec::new()));
		}
		let receiver = self.write_queue.0.push(arg).await?;
		let output = receiver
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the write output"))??;

		Ok(output)
	}

	pub(crate) async fn write_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		writes: &[tangram_index::Write],
		partition_totals: crate::PartitionTotals,
		fragment_size: usize,
		maybe_committed: bool,
	) -> tg::Result<ControlFlow<tg::Result<Vec<tangram_index::write::Output>>, fdb::FdbError>> {
		let partition_total = partition_totals.cleaning;

		let mut outputs = Vec::new();
		let mut rejection = None;
		let mut accepted = std::collections::BTreeMap::new();
		for write in writes {
			// Reuse checks across standalone delegations and enqueues until a write can change a child list.
			if let Some(pair) = write.process_grant() {
				let accepts = match accepted.entry(pair) {
					std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
					std::collections::btree_map::Entry::Vacant(entry) => {
						let pair = entry.key();
						let value = crate::propagate!(
							Self::try_get_process_accepts_child_with_transaction(
								txn, subspace, &pair.0, &pair.1
							)
							.await
						) != Some(false);
						*entry.insert(value)
					},
				};
				if !accepts {
					continue;
				}
			} else if matches!(
				write,
				tangram_index::Write::PutProcess(_) | tangram_index::Write::PutSandbox(_)
			) {
				accepted.clear();
			}
			match write {
				tangram_index::Write::DeleteCapture(arg) => {
					Self::delete_capture_with_transaction(txn, subspace, arg);
				},
				tangram_index::Write::DeleteDelegations(arg) => {
					crate::propagate!(
						Self::delete_delegations_for_subject_with_transaction(
							txn,
							subspace,
							&arg.subject,
							partition_totals.permissions
						)
						.await
					);
				},

				tangram_index::Write::EnqueueCapture(arg) => {
					crate::propagate!(
						Self::enqueue_capture_with_transaction(
							txn,
							subspace,
							arg,
							partition_totals.permissions
						)
						.await
					);
				},

				tangram_index::Write::DeleteCheckout(arg) => {
					crate::propagate!(
						Self::delete_checkout(txn, subspace, &arg.id, partition_total).await
					);
				},
				tangram_index::Write::DeletePermission(arg) => {
					crate::propagate!(
						Self::delete_permissions_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
						)
						.await
					);
				},
				tangram_index::Write::DeleteGroup(arg) => {
					crate::propagate!(
						Self::delete_groups_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Write::DeleteGroupMember(arg) => {
					crate::propagate!(Self::delete_group_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Write::DeleteOrganization(arg) => {
					crate::propagate!(
						Self::delete_organizations_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Write::DeleteOrganizationMember(arg) => {
					crate::propagate!(Self::delete_organization_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Write::DeleteRunnerPush(arg) => {
					crate::propagate!(
						Self::delete_runner_push_with_transaction(txn, subspace, arg).await
					);
				},
				tangram_index::Write::DeleteSandbox(arg) => {
					crate::propagate!(
						Self::delete_sandboxes_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
							partition_totals.cleaning,
						)
						.await
					);
				},
				tangram_index::Write::DeleteSchedulerProcess(arg) => {
					crate::propagate!(
						Self::delete_scheduler_process_with_transaction(
							txn,
							subspace,
							arg,
							fragment_size
						)
						.await
					);
				},
				tangram_index::Write::DeleteSchedulerSandbox(arg) => {
					crate::propagate!(
						Self::delete_scheduler_sandbox_with_transaction(txn, subspace, arg).await
					);
				},
				tangram_index::Write::DeleteSecret(arg) => {
					crate::propagate!(
						Self::delete_secrets_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Write::DeleteTag(arg) => {
					crate::propagate!(
						Self::delete_tags_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
							partition_totals,
						)
						.await
					);
				},
				tangram_index::Write::DeleteUser(arg) => {
					crate::propagate!(
						Self::delete_users_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Write::PutCheckout(arg) => {
					crate::propagate!(
						Self::put_checkouts_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_total,
						)
						.await
					);
				},
				tangram_index::Write::PutDelegation(arg) => {
					crate::propagate!(
						Self::put_delegation_with_transaction(
							txn,
							subspace,
							arg,
							partition_totals.permissions
						)
						.await
					);
				},
				tangram_index::Write::PutPermission(arg) => {
					crate::propagate!(
						Self::put_permissions_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
						)
						.await
					);
				},
				tangram_index::Write::PutGroup(arg) => {
					crate::propagate!(
						Self::put_groups_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
						)
						.await
					);
				},
				tangram_index::Write::PutGroupMember(arg) => {
					crate::propagate!(Self::put_group_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Write::PutIndexer(arg) => {
					crate::propagate!(Self::put_indexer_with_transaction(txn, subspace, arg).await);
				},
				tangram_index::Write::PutObject(arg) => {
					if let Err(error) = arg.validate() {
						rejection.get_or_insert(error);
						continue;
					}
					crate::propagate!(
						Self::put_objects_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
						)
						.await
					);
				},
				tangram_index::Write::PutAccountObject(arg) => {
					crate::propagate!(
						Self::put_account_object(
							txn,
							subspace,
							arg,
							partition_totals,
							None,
							None,
							None
						)
						.await
					);
				},
				tangram_index::Write::PutAccountProcess(arg) => {
					crate::propagate!(
						Self::put_account_process(
							txn,
							subspace,
							arg,
							partition_totals,
							None,
							None,
						)
						.await
					);
				},
				tangram_index::Write::PutOrganization(arg) => {
					crate::propagate!(
						Self::put_organizations_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
						)
						.await
					);
				},
				tangram_index::Write::PutOrganizationMember(arg) => {
					crate::propagate!(Self::put_organization_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Write::PutProcess(arg) => {
					let result = crate::propagate!(
						Self::put_processes_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
							fragment_size,
						)
						.await
					);
					if let Err(error) = result {
						rejection.get_or_insert(error);
					}
				},
				tangram_index::Write::PutRunner(arg) => {
					let result = crate::propagate!(
						Self::put_runner_with_transaction(txn, subspace, arg, fragment_size).await
					);
					if let Err(error) = result {
						return Ok(ControlFlow::Break(Err(error)));
					}
				},
				tangram_index::Write::PutRunnerScheduler(arg) => {
					let result = crate::propagate!(
						Self::put_runner_scheduler_with_transaction(txn, subspace, arg).await
					);
					if let Err(error) = result {
						return Ok(ControlFlow::Break(Err(error)));
					}
				},
				tangram_index::Write::PutRunnerPush(arg) => {
					crate::propagate!(
						Self::put_runner_push_with_transaction(txn, subspace, arg, fragment_size)
							.await
					);
				},
				tangram_index::Write::PutSandbox(arg) => {
					let result = crate::propagate!(
						Self::put_sandboxes_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							maybe_committed,
							partition_totals,
							fragment_size,
						)
						.await
					);
					if let Err(error) = result {
						rejection.get_or_insert(error);
					}
				},
				tangram_index::Write::PutScheduler(arg) => {
					crate::propagate!(
						Self::put_scheduler_with_transaction(txn, subspace, arg).await
					);
				},
				tangram_index::Write::PutSchedulerSandbox(arg) => {
					crate::propagate!(
						Self::put_scheduler_sandbox_with_transaction(
							txn,
							subspace,
							arg,
							fragment_size
						)
						.await
					);
				},
				tangram_index::Write::PutSecret(arg) => {
					crate::propagate!(
						Self::put_secrets_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
						)
						.await
					);
				},
				tangram_index::Write::PutTag(arg) => {
					crate::propagate!(
						Self::put_tags_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
						)
						.await
					);
				},
				tangram_index::Write::PutUser(arg) => {
					crate::propagate!(
						Self::put_users_with_transaction(txn, subspace, std::slice::from_ref(arg),)
							.await
					);
				},
				tangram_index::Write::TouchCheckouts(arg) => {
					let output = crate::propagate!(
						Self::touch_checkouts_with_transaction(
							txn,
							subspace,
							&arg.ids,
							arg.touched_at,
							arg.time_to_touch,
							partition_total,
						)
						.await
					);
					outputs.push(tangram_index::write::Output::Checkouts(output));
				},
				tangram_index::Write::TouchObjects(arg) => {
					arg.validate()?;
					let output = crate::propagate!(
						Self::touch_objects_with_account_with_transaction(
							txn,
							subspace,
							arg,
							partition_totals,
						)
						.await
					);
					outputs.push(tangram_index::write::Output::Objects(output));
				},
				tangram_index::Write::TouchProcesses(arg) => {
					arg.validate()?;
					let output = crate::propagate!(
						Self::touch_processes_with_account_with_transaction(
							txn,
							subspace,
							arg,
							partition_totals,
						)
						.await
					);
					outputs.push(tangram_index::write::Output::Processes(output));
				},
				tangram_index::Write::UpdateIndexer(arg) => {
					crate::propagate!(
						Self::update_indexer_with_transaction(txn, subspace, arg).await
					);
				},
			}
		}

		// Return the first rejection, since a rejected write does not affect the other writes.
		let result = rejection.map_or(Ok(outputs), Err);

		Ok(ControlFlow::Break(result))
	}
}
