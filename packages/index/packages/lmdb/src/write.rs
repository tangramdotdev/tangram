use {
	super::{Db, Index, Request},
	foundationdb_tuple as fdbt, heed as lmdb,
	tangram_client::prelude::*,
};

pub(crate) mod size;

impl Index {
	pub async fn write(
		&self,
		arg: tangram_index::write::Arg,
	) -> tg::Result<tg::Result<Vec<tangram_index::write::Output>>> {
		if arg.is_empty() {
			return Ok(Ok(Vec::new()));
		}
		let output = self
			.send_writer_request(|sender| Request::Write(arg, sender))
			.await?;

		Ok(output)
	}

	pub(crate) fn write_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::write::Arg,
		process_data_fragment_size: usize,
		usage_aggregation_partition_total: u64,
	) -> tg::Result<tg::Result<Vec<tangram_index::write::Output>>> {
		let mut outputs = Vec::new();
		let mut rejection = None;
		let mut accepted = std::collections::BTreeMap::new();
		for write in &arg.writes {
			// Reuse checks across standalone delegations and enqueues until a write can change a child list.
			if let Some(pair) = write.process_grant() {
				let accepts = match accepted.entry(pair) {
					std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
					std::collections::btree_map::Entry::Vacant(entry) => {
						let pair = entry.key();
						let value = Self::try_get_process_accepts_child_with_transaction(
							db,
							subspace,
							transaction,
							&pair.0,
							&pair.1,
						)? != Some(false);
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
					Self::delete_capture_with_transaction(db, subspace, transaction, arg)?;
				},
				tangram_index::Write::DeleteDelegations(arg) => {
					Self::delete_delegations_for_subject_with_transaction(
						db,
						subspace,
						transaction,
						&arg.subject,
					)?;
				},

				tangram_index::Write::EnqueueCapture(arg) => {
					Self::enqueue_capture_with_transaction(db, subspace, transaction, arg)?;
				},

				tangram_index::Write::DeleteCheckout(arg) => {
					Self::delete_checkout(db, subspace, transaction, &arg.id)?;
				},
				tangram_index::Write::DeletePermission(arg) => {
					Self::delete_permissions_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::DeleteGroup(arg) => {
					Self::delete_groups_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(&arg.id),
					)?;
				},
				tangram_index::Write::DeleteGroupMember(arg) => {
					Self::delete_group_members_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::DeleteOrganization(arg) => {
					Self::delete_organizations_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(&arg.id),
					)?;
				},
				tangram_index::Write::DeleteOrganizationMember(arg) => {
					Self::delete_organization_members_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::DeleteRunnerPush(arg) => {
					Self::delete_runner_push_with_transaction(db, subspace, transaction, arg)?;
				},
				tangram_index::Write::DeleteSandbox(arg) => {
					Self::delete_sandboxes_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(&arg.id),
					)?;
				},
				tangram_index::Write::DeleteSchedulerProcess(arg) => {
					Self::delete_scheduler_process_with_transaction(
						db,
						subspace,
						transaction,
						arg,
					)?;
				},
				tangram_index::Write::DeleteSchedulerSandbox(arg) => {
					Self::delete_scheduler_sandbox_with_transaction(
						db,
						subspace,
						transaction,
						arg,
					)?;
				},
				tangram_index::Write::DeleteSecret(arg) => {
					Self::delete_secrets_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(&arg.id),
					)?;
				},
				tangram_index::Write::DeleteTag(arg) => {
					Self::delete_tags_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(&arg.id),
					)?;
				},
				tangram_index::Write::DeleteUser(arg) => {
					Self::delete_users_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(&arg.id),
					)?;
				},
				tangram_index::Write::PutCheckout(arg) => {
					Self::put_checkouts_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutDelegation(arg) => {
					Self::put_delegation_with_transaction(db, subspace, transaction, arg)?;
				},
				tangram_index::Write::PutPermission(arg) => {
					Self::put_permissions_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutGroup(arg) => {
					Self::put_groups_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutGroupMember(arg) => {
					Self::put_group_members_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutIndexer(arg) => {
					Self::put_indexer_with_transaction(db, subspace, transaction, arg)?;
				},
				tangram_index::Write::PutObject(arg) => {
					if let Err(error) = arg.validate() {
						rejection.get_or_insert(error);
						continue;
					}
					Self::put_objects_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
						usage_aggregation_partition_total,
					)?;
				},
				tangram_index::Write::PutAccountObject(arg) => {
					Self::put_account_object(
						db,
						subspace,
						transaction,
						arg,
						usage_aggregation_partition_total,
						None,
						None,
						None,
					)?;
				},
				tangram_index::Write::PutAccountProcess(arg) => {
					Self::put_account_process(
						db,
						subspace,
						transaction,
						arg,
						usage_aggregation_partition_total,
						None,
						None,
					)?;
				},
				tangram_index::Write::PutOrganization(arg) => {
					Self::put_organizations_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutOrganizationMember(arg) => {
					Self::put_organization_members_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutProcess(arg) => {
					let result = Self::put_processes_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
						process_data_fragment_size,
						usage_aggregation_partition_total,
					)?;
					if let Err(error) = result {
						rejection.get_or_insert(error);
					}
				},
				tangram_index::Write::PutRunner(arg) => {
					let result = Self::put_runner_with_transaction(db, subspace, transaction, arg)?;
					if let Err(error) = result {
						return Ok(Err(error));
					}
				},
				tangram_index::Write::PutRunnerScheduler(arg) => {
					let result = Self::put_runner_scheduler_with_transaction(
						db,
						subspace,
						transaction,
						arg,
					)?;
					if let Err(error) = result {
						return Ok(Err(error));
					}
				},
				tangram_index::Write::PutRunnerPush(arg) => {
					Self::put_runner_push_with_transaction(db, subspace, transaction, arg)?;
				},
				tangram_index::Write::PutSandbox(arg) => {
					let result = Self::put_sandboxes_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
						process_data_fragment_size,
						usage_aggregation_partition_total,
					)?;
					if let Err(error) = result {
						rejection.get_or_insert(error);
					}
				},
				tangram_index::Write::PutScheduler(arg) => {
					Self::put_scheduler_with_transaction(db, subspace, transaction, arg)?;
				},
				tangram_index::Write::PutSchedulerSandbox(arg) => {
					Self::put_scheduler_sandbox_with_transaction(db, subspace, transaction, arg)?;
				},
				tangram_index::Write::PutSecret(arg) => {
					Self::put_secrets_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutTag(arg) => {
					Self::put_tags_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::PutUser(arg) => {
					Self::put_users_with_transaction(
						db,
						subspace,
						transaction,
						std::slice::from_ref(arg),
					)?;
				},
				tangram_index::Write::TouchCheckouts(arg) => {
					let output = Self::touch_checkouts_with_transaction(
						db,
						subspace,
						transaction,
						&arg.ids,
						arg.touched_at,
						arg.time_to_touch,
					)?;
					outputs.push(tangram_index::write::Output::Checkouts(output));
				},
				tangram_index::Write::TouchObjects(arg) => {
					arg.validate()?;
					let output = Self::touch_objects_with_account_with_transaction(
						db,
						subspace,
						transaction,
						arg,
						usage_aggregation_partition_total,
					)?;
					outputs.push(tangram_index::write::Output::Objects(output));
				},
				tangram_index::Write::TouchProcesses(arg) => {
					arg.validate()?;
					let output = Self::touch_processes_with_account_with_transaction(
						db,
						subspace,
						transaction,
						arg,
						usage_aggregation_partition_total,
					)?;
					outputs.push(tangram_index::write::Output::Processes(output));
				},
				tangram_index::Write::UpdateIndexer(arg) => {
					Self::update_indexer_with_transaction(db, subspace, transaction, arg)?;
				},
			}
		}

		// Return the first rejection, since a rejected write does not affect the other writes.
		let result = rejection.map_or(Ok(outputs), Err);

		Ok(result)
	}
}
