use {
	super::{Index, Request, Response},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::{collections::BTreeMap, ops::ControlFlow},
	tangram_client::prelude::*,
};

impl Index {
	pub async fn write(&self, arg: tangram_index::write::Arg) -> tg::Result<tg::Result<()>> {
		if arg.is_empty() {
			return Ok(Ok(()));
		}
		let request = Request::Write(arg);
		let response = self.send_write_request(request).await?;
		let Response::Mutation(result) = response else {
			return Err(tg::error!("unexpected write response"));
		};

		Ok(result)
	}

	pub(crate) async fn write_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		items: &[tangram_index::Item],
		partition_totals: crate::PartitionTotals,
		process_data_fragment_size: usize,
		maybe_committed: bool,
	) -> tg::Result<ControlFlow<tg::Result<()>, fdb::FdbError>> {
		let partition_total = partition_totals.cleaning;

		// Read the records of the sandboxes that the write's conditional puts change.
		let mut sandboxes = BTreeMap::new();
		for put in tangram_index::write::conditional_sandbox_puts(items) {
			let key = crate::Key::Sandbox(crate::sandbox::Key::Sandbox(put.id.clone()));
			let key = Self::pack(subspace, &key);
			let result = txn.get(&key, false).await;
			let existing = crate::retry!(result)
				.map(|bytes| tangram_index::sandbox::Sandbox::deserialize(&bytes))
				.transpose()?;
			sandboxes.insert(put.id.clone(), existing);
		}

		// Reject the whole write if it changes a stopped sandbox that is no longer stopped at the boot that the change names. Accept it as applied if an earlier attempt of this transaction may have committed and the index has what the write produces.
		let result = tangram_index::write::check_conditions(items, |id| {
			Ok(sandboxes.get(id).cloned().flatten())
		})?;
		if let Err(error) = result {
			if maybe_committed {
				let applied = crate::propagate!(
					Self::is_write_applied_with_transaction(txn, subspace, items).await
				);
				if applied {
					return Ok(ControlFlow::Break(Ok(())));
				}
			}
			return Ok(ControlFlow::Break(Err(error)));
		}

		let mut rejection = None;
		for item in items {
			// Skip a grant from a finished process to a process that it does not list as a child.
			if let Some((source, destination)) = item.process_grant() {
				let accepts = crate::propagate!(
					Self::try_get_process_accepts_child_with_transaction(
						txn,
						subspace,
						&source,
						&destination
					)
					.await
				);
				if accepts == Some(false) {
					continue;
				}
			}

			match item {
				tangram_index::Item::DeleteDelegations(arg) => {
					crate::propagate!(
						Self::delete_delegations_for_subject_with_transaction(
							txn,
							subspace,
							&arg.subject,
							partition_totals.cleaning
						)
						.await
					);
				},

				tangram_index::Item::EnqueuePermissionCapture(arg) => {
					crate::propagate!(
						Self::enqueue_permission_capture_with_transaction(
							txn,
							subspace,
							arg,
							partition_totals.permission_update
						)
						.await
					);
				},

				tangram_index::Item::DeleteCheckout(arg) => {
					crate::propagate!(
						Self::delete_checkout(txn, subspace, &arg.id, partition_total).await
					);
				},
				tangram_index::Item::DeletePermission(arg) => {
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
				tangram_index::Item::DeleteSecret(arg) => {
					crate::propagate!(
						Self::delete_secrets_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Item::DeleteGroup(arg) => {
					crate::propagate!(
						Self::delete_groups_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Item::DeleteGroupMember(arg) => {
					crate::propagate!(Self::delete_group_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Item::DeleteOrganization(arg) => {
					crate::propagate!(
						Self::delete_organizations_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Item::DeleteOrganizationMember(arg) => {
					crate::propagate!(Self::delete_organization_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Item::DeleteSandbox(arg) => {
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
				tangram_index::Item::DeleteSchedulerProcess(arg) => {
					crate::propagate!(
						Self::delete_scheduler_process_with_transaction(txn, subspace, arg).await
					);
				},
				tangram_index::Item::DeleteSchedulerSandbox(arg) => {
					crate::propagate!(
						Self::delete_scheduler_sandbox_with_transaction(txn, subspace, arg).await
					);
				},
				tangram_index::Item::DeleteTag(arg) => {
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
				tangram_index::Item::DeleteUser(arg) => {
					crate::propagate!(
						Self::delete_users_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(&arg.id),
						)
						.await
					);
				},
				tangram_index::Item::PutCheckout(arg) => {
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
				tangram_index::Item::PutDelegation(arg) => {
					crate::propagate!(
						Self::put_delegation_with_transaction(
							txn,
							subspace,
							arg,
							partition_totals.cleaning
						)
						.await
					);
				},
				tangram_index::Item::PutPermission(arg) => {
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
				tangram_index::Item::PutSecret(arg) => {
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
				tangram_index::Item::PutGroup(arg) => {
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
				tangram_index::Item::PutGroupMember(arg) => {
					crate::propagate!(Self::put_group_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Item::PutObject(arg) => {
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
				tangram_index::Item::PutAccountObject(arg) => {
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
				tangram_index::Item::PutAccountProcess(arg) => {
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
				tangram_index::Item::PutOrganization(arg) => {
					crate::propagate!(
						Self::put_organizations_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
						)
						.await
					);
				},
				tangram_index::Item::PutOrganizationMember(arg) => {
					crate::propagate!(Self::put_organization_members_with_transaction(
						txn,
						subspace,
						std::slice::from_ref(arg),
					));
				},
				tangram_index::Item::PutProcess(arg) => {
					let result = crate::propagate!(
						Self::put_processes_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
							process_data_fragment_size,
						)
						.await
					);
					if let Err(error) = result {
						rejection.get_or_insert(error);
					}
				},
				tangram_index::Item::PutRunner(arg) => {
					let result = crate::propagate!(
						Self::put_runner_with_transaction(txn, subspace, arg).await
					);
					if let Err(error) = result {
						return Ok(ControlFlow::Break(Err(error)));
					}
				},
				tangram_index::Item::PutSandbox(arg) => {
					let result = crate::propagate!(
						Self::put_sandboxes_with_transaction(
							txn,
							subspace,
							std::slice::from_ref(arg),
							partition_totals,
							process_data_fragment_size,
						)
						.await
					);
					if let Err(error) = result {
						rejection.get_or_insert(error);
					}
				},
				tangram_index::Item::PutSchedulerProcess(arg) => {
					crate::propagate!(
						Self::put_scheduler_process_with_transaction(txn, subspace, arg).await
					);
				},
				tangram_index::Item::PutSchedulerSandbox(arg) => {
					crate::propagate!(
						Self::put_scheduler_sandbox_with_transaction(txn, subspace, arg).await
					);
				},
				tangram_index::Item::PutSync(arg) => {
					crate::propagate!(Self::put_sync_with_transaction(txn, subspace, arg).await);
				},
				tangram_index::Item::PutTag(arg) => {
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
				tangram_index::Item::PutUser(arg) => {
					crate::propagate!(
						Self::put_users_with_transaction(txn, subspace, std::slice::from_ref(arg),)
							.await
					);
				},
			}
		}

		// Return the first rejection, since a rejected item does not affect the other items.
		let result = rejection.map_or(Ok(()), Err);

		Ok(ControlFlow::Break(result))
	}

	/// Whether the index has everything that a write of a stopped sandbox produces, which is the record of each stopped sandbox that the write puts and the request of each boot that it puts in a scheduler's queue.
	async fn is_write_applied_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		items: &[tangram_index::Item],
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		for item in items {
			match item {
				tangram_index::Item::PutSandbox(put) if put.stopped_boot.is_some() => {
					let key = crate::Key::Sandbox(crate::sandbox::Key::Sandbox(put.id.clone()));
					let key = Self::pack(subspace, &key);
					let result = txn.get(&key, false).await;
					let existing = crate::retry!(result)
						.map(|bytes| tangram_index::sandbox::Sandbox::deserialize(&bytes))
						.transpose()?;
					if !put.is_applied(existing.as_ref()) {
						return Ok(ControlFlow::Break(false));
					}
				},
				tangram_index::Item::PutSchedulerSandbox(put) => {
					let record = crate::propagate!(
						Self::try_get_sandbox_scheduler_record_with_transaction(
							txn,
							subspace,
							&put.sandbox
						)
						.await
					);
					let key = crate::Key::Runner(crate::runner::Key::SchedulerSandbox {
						sandbox: put.sandbox.clone(),
						scheduler: put.scheduler.clone(),
					});
					let result = txn.get(&Self::pack(subspace, &key), false).await;
					let request = crate::retry!(result);
					if !put.is_applied(record.as_ref(), request.as_deref()) {
						return Ok(ControlFlow::Break(false));
					}
				},
				_ => (),
			}
		}

		Ok(ControlFlow::Break(true))
	}
}
