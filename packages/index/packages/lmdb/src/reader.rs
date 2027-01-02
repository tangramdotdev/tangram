use {
	super::{Db, Index},
	foundationdb_tuple as fdbt, heed as lmdb,
	std::sync::{Arc, Mutex},
	tangram_client::prelude::*,
};

#[cfg(test)]
pub(super) struct TestHook {
	pub continue_receiver: std::sync::mpsc::Receiver<()>,
	pub started_sender: std::sync::mpsc::Sender<()>,
	pub transactions: Arc<std::sync::atomic::AtomicUsize>,
}

pub(super) struct Arg {
	pub db: Db,
	pub env: lmdb::Env,
	pub read_request_batch_size: usize,
	pub receiver: Arc<Mutex<tangram_index::read::Receiver>>,
	pub subspace: fdbt::Subspace,
	#[cfg(test)]
	pub test_hook: Option<TestHook>,
}

impl Index {
	pub(super) fn reader_task(arg: &Arg) {
		loop {
			// Freeze the batch before opening its transaction.
			let Some(requests) =
				Self::receive_read_batch(&arg.receiver, arg.read_request_batch_size)
			else {
				break;
			};
			let requests = requests
				.into_iter()
				.filter(|(_, sender)| !sender.is_closed())
				.collect::<Vec<_>>();
			if requests.is_empty() {
				continue;
			}

			// Open one transaction for the entire batch.
			let transaction = arg
				.env
				.read_txn()
				.map_err(|error| tg::error!(!error, "failed to begin a transaction"));
			let transaction = match transaction {
				Ok(transaction) => transaction,
				Err(error) => {
					for (_, sender) in requests {
						sender.send(Err(error.clone())).ok();
					}
					continue;
				},
			};
			#[cfg(test)]
			if let Some(test_hook) = &arg.test_hook {
				let transaction_index = test_hook
					.transactions
					.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				if transaction_index == 0 {
					test_hook.started_sender.send(()).unwrap();
					test_hook.continue_receiver.recv().unwrap();
				}
			}

			// Execute the requests sequentially against the shared snapshot.
			for (request, sender) in requests {
				let response =
					Self::execute_read_request(&arg.db, &arg.subspace, &transaction, request);
				sender.send(response).ok();
			}
		}
	}

	pub(super) async fn send_read_request(
		&self,
		request: tangram_index::read::Request,
	) -> tg::Result<tangram_index::read::Response> {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		self.reader_sender
			.as_ref()
			.unwrap()
			.send((request, sender))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the read request"))?;
		let response = receiver
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the read response"))??;

		Ok(response)
	}

	fn receive_read_batch(
		receiver: &Mutex<tangram_index::read::Receiver>,
		read_request_batch_size: usize,
	) -> Option<
		Vec<(
			tangram_index::read::Request,
			tangram_index::read::ResponseSender,
		)>,
	> {
		let mut receiver = receiver.lock().unwrap();
		let request = receiver.blocking_recv()?;
		let mut requests = Vec::with_capacity(read_request_batch_size);
		requests.push(request);
		while requests.len() < read_request_batch_size {
			let Ok(request) = receiver.try_recv() else {
				break;
			};
			requests.push(request);
		}

		Some(requests)
	}

	fn execute_read_request(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &lmdb::RoTxn<'_>,
		request: tangram_index::read::Request,
	) -> tg::Result<tangram_index::read::Response> {
		let response = match request {
			tangram_index::read::Request::AncestorPaths(mut paths) => {
				let keys = tangram_index::ancestors::Keys {
					child_object: crate::Kind::ChildObject as i32,
					child_process: crate::Kind::ChildProcess as i32,
					object_process: crate::Kind::ObjectProcess as i32,
					subspace,
					target_tag: crate::Kind::TargetTag as i32,
				};
				for _ in 0..tangram_index::ancestors::STEPS_PER_READ {
					let Some(requests) = paths.requests(&keys)? else {
						break;
					};
					let facts = requests
						.iter()
						.map(|request| {
							Self::execute_verification_fact_with_transaction(
								db,
								subspace,
								transaction,
								request,
							)
						})
						.collect::<tg::Result<Vec<_>>>()?;
					paths.advance(facts)?;
				}
				tangram_index::read::Response::AncestorPaths(paths)
			},
			tangram_index::read::Request::VerificationFacts(requests) => {
				let output = requests
					.iter()
					.map(|request| {
						Self::execute_verification_fact_with_transaction(
							db,
							subspace,
							transaction,
							request,
						)
					})
					.collect::<tg::Result<Vec<_>>>()?;
				tangram_index::read::Response::VerificationFacts(output)
			},
			tangram_index::read::Request::CaptureBatch {
				batch_size,
				partition_end,
				partition_start,
			} => {
				let entries = Self::capture_batch_with_transaction(
					db,
					subspace,
					transaction,
					batch_size,
					partition_start,
					partition_end,
				)?;
				tangram_index::read::Response::CaptureBatch(entries)
			},
			tangram_index::read::Request::ContainsIds { ids } => {
				let output = Self::contains_ids_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::ContainsIds(output)
			},
			tangram_index::read::Request::GetIndexers => {
				let output = Self::get_indexers_with_transaction(db, subspace, transaction)?;
				tangram_index::read::Response::GetIndexers(output)
			},
			tangram_index::read::Request::GetSchedulers => {
				let output = Self::get_schedulers_with_transaction(db, subspace, transaction)?;
				tangram_index::read::Response::GetSchedulers(output)
			},
			tangram_index::read::Request::GetPermissions { args } => {
				let output =
					Self::get_permissions_with_transaction(db, subspace, transaction, &args)?;
				tangram_index::read::Response::GetPermissions(output)
			},
			tangram_index::read::Request::TryGetProcessChildrenCount { id } => {
				let output = Self::try_get_process_children_count_with_transaction(
					db,
					subspace,
					transaction,
					&id,
				)?;
				tangram_index::read::Response::TryGetProcessChildrenCount(output)
			},
			tangram_index::read::Request::TryGetSandboxProcessesCount { id } => {
				let output = Self::try_get_sandbox_processes_count_with_transaction(
					db,
					subspace,
					transaction,
					&id,
				)?;
				tangram_index::read::Response::TryGetSandboxProcessesCount(output)
			},
			tangram_index::read::Request::TryGetProcessChildren {
				id,
				length,
				position,
			} => {
				let output = Self::try_get_process_children_page_with_transaction(
					db,
					subspace,
					transaction,
					&id,
					position,
					length,
				)?;
				tangram_index::read::Response::TryGetProcessChildren(output)
			},
			tangram_index::read::Request::TryGetSandboxProcesses {
				id,
				length,
				position,
			} => {
				let output = Self::try_get_sandbox_processes_page_with_transaction(
					db,
					subspace,
					transaction,
					&id,
					position,
					length,
				)?;
				tangram_index::read::Response::TryGetSandboxProcesses(output)
			},
			tangram_index::read::Request::TryGetProcessChildrenAndObjects { id } => {
				let output = Self::try_get_process_children_and_objects_with_transaction(
					db,
					subspace,
					transaction,
					&id,
				)?;
				tangram_index::read::Response::TryGetProcessChildrenAndObjects(output)
			},
			tangram_index::read::Request::TryGetRunner { runner } => {
				let output =
					Self::try_get_runner_with_transaction(db, subspace, transaction, &runner)?;
				tangram_index::read::Response::TryGetRunner(output)
			},
			tangram_index::read::Request::TryGetRunnerScheduler { runner } => {
				let output = Self::try_get_runner_scheduler_with_transaction(
					db,
					subspace,
					transaction,
					&runner,
				)?;
				tangram_index::read::Response::TryGetRunnerScheduler(output)
			},
			tangram_index::read::Request::GetRunnerPushes { runner } => {
				let output =
					Self::get_runner_pushes_with_transaction(db, subspace, transaction, &runner)?;
				tangram_index::read::Response::GetRunnerPushes(output)
			},
			tangram_index::read::Request::GetRunnerSandboxes { runner } => {
				let output = Self::get_runner_sandboxes_with_transaction(
					db,
					subspace,
					transaction,
					&runner,
				)?;
				tangram_index::read::Response::GetRunnerSandboxes(output)
			},
			tangram_index::read::Request::GetSchedulerProcesses { scheduler } => {
				let output = Self::get_scheduler_processes_with_transaction(
					db,
					subspace,
					transaction,
					&scheduler,
				)?;
				tangram_index::read::Response::GetSchedulerProcesses(output)
			},
			tangram_index::read::Request::GetSchedulerRunners { scheduler } => {
				let output = Self::get_scheduler_runners_with_transaction(
					db,
					subspace,
					transaction,
					&scheduler,
				)?;
				tangram_index::read::Response::GetSchedulerRunners(output)
			},
			tangram_index::read::Request::GetSchedulerSandboxes { scheduler } => {
				let output = Self::get_scheduler_sandboxes_with_transaction(
					db,
					subspace,
					transaction,
					&scheduler,
				)?;
				tangram_index::read::Response::GetSchedulerSandboxes(output)
			},
			tangram_index::read::Request::GetSubjectsForPrincipal { principal } => {
				let output = Self::get_subjects_for_principal_with_transaction(
					db,
					subspace,
					transaction,
					&principal,
				)?;
				tangram_index::read::Response::GetSubjectsForPrincipal(output)
			},

			tangram_index::read::Request::GetTransactionId => {
				tangram_index::read::Response::GetTransactionId(transaction.id() as u64)
			},
			tangram_index::read::Request::ListChildren { args, principal } => {
				let nodes = Self::list_children_with_transaction(
					db,
					subspace,
					transaction,
					&args,
					&principal,
				)?;
				tangram_index::read::Response::ListChildren(nodes)
			},
			tangram_index::read::Request::ListProcessesForCreator { arg } => {
				let output = Self::list_processes_for_principal_with_transaction(
					db,
					subspace,
					transaction,
					&arg,
					super::Kind::CreatorProcess,
				)?;
				tangram_index::read::Response::ListProcesses(output)
			},
			tangram_index::read::Request::ListProcessesForOwner { arg } => {
				let output = Self::list_processes_for_principal_with_transaction(
					db,
					subspace,
					transaction,
					&arg,
					super::Kind::OwnerProcess,
				)?;
				tangram_index::read::Response::ListProcesses(output)
			},
			tangram_index::read::Request::ListSandboxIds { after, limit } => {
				let output = Self::list_sandbox_ids_with_transaction(
					db,
					subspace,
					transaction,
					after.as_ref(),
					limit,
				)?;
				tangram_index::read::Response::ListSandboxIds(output)
			},
			tangram_index::read::Request::ListSandboxesForCreator { arg } => {
				let output = Self::list_sandboxes_for_principal_with_transaction(
					db,
					subspace,
					transaction,
					&arg,
					super::Kind::CreatorSandbox,
				)?;
				tangram_index::read::Response::ListSandboxes(output)
			},
			tangram_index::read::Request::ListSandboxesForOwner { arg } => {
				let output = Self::list_sandboxes_for_principal_with_transaction(
					db,
					subspace,
					transaction,
					&arg,
					super::Kind::OwnerSandbox,
				)?;
				tangram_index::read::Response::ListSandboxes(output)
			},
			tangram_index::read::Request::ProcessHasAncestor { ancestor, process } => {
				let output = Self::process_has_ancestor_with_transaction(
					db,
					subspace,
					transaction,
					&process,
					&ancestor,
				)?;
				tangram_index::read::Response::ProcessHasAncestor(output)
			},
			tangram_index::read::Request::TryGetAncestors { id } => {
				let output =
					Self::try_get_ancestors_with_transaction(db, subspace, transaction, &id)?;
				tangram_index::read::Response::TryGetAncestors(output)
			},

			tangram_index::read::Request::TryGetCheckouts { ids } => {
				let output =
					Self::try_get_checkouts_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetCheckouts(output)
			},
			tangram_index::read::Request::TryGetCachedProcesses { command } => {
				let output = Self::try_get_cached_processes_with_transaction(
					db,
					subspace,
					transaction,
					&command,
				)?;
				tangram_index::read::Response::TryGetCachedProcesses(output)
			},
			tangram_index::read::Request::TryGetGroups { ids } => {
				let output =
					Self::try_get_groups_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetGroups(output)
			},
			tangram_index::read::Request::TryGetIdsForSpecifiers { specifiers } => {
				let output = Self::try_get_ids_for_specifiers_with_transaction(
					db,
					subspace,
					transaction,
					&specifiers,
				)?;
				tangram_index::read::Response::TryGetIdsForSpecifiers(output)
			},
			tangram_index::read::Request::TryGetIndexer(arg) => {
				let output =
					Self::try_get_indexer_with_transaction(db, subspace, transaction, &arg)?;
				tangram_index::read::Response::TryGetIndexer(output)
			},
			tangram_index::read::Request::TryGetSandboxScheduler { sandbox } => {
				let output = Self::try_get_sandbox_scheduler_with_transaction(
					db,
					subspace,
					transaction,
					&sandbox,
				)?;
				tangram_index::read::Response::TryGetSandboxScheduler(output)
			},
			tangram_index::read::Request::TryGetScheduler(arg) => {
				let output =
					Self::try_get_scheduler_with_transaction(db, subspace, transaction, &arg)?;
				tangram_index::read::Response::TryGetScheduler(output)
			},
			tangram_index::read::Request::TryGetObjectChildren { id } => {
				let output =
					Self::try_get_object_record_with_transaction(db, subspace, transaction, &id)?
						.map(|_| {
							crate::page::collect(|after| {
								Self::get_object_children_page_with_transaction(
									db,
									subspace,
									transaction,
									&id,
									after,
									crate::page::PAGE_SIZE,
								)
							})
						})
						.transpose()?;
				tangram_index::read::Response::TryGetObjectChildren(output)
			},
			tangram_index::read::Request::TryGetObjects { ids } => {
				let output =
					Self::try_get_objects_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetObjects(output)
			},
			tangram_index::read::Request::TryGetOldestUpdateTransactionId {
				kind: tangram_index::update::Kind::UsageAggregation,
				now,
			} => {
				// A usage aggregation's entries have no transaction ID, so it is as old as possible while an entry remains for an hour that ended.
				let output = Self::contains_ended_usage_aggregation_with_transaction(
					db,
					subspace,
					transaction,
					now,
				)?
				.then_some(0);
				tangram_index::read::Response::TryGetOldestUpdateTransactionId(output)
			},
			tangram_index::read::Request::TryGetOldestUpdateTransactionId { kind, now: _ } => {
				let output = Self::try_get_oldest_update_transaction_id_with_transaction(
					db,
					subspace,
					transaction,
					kind,
				)?;
				tangram_index::read::Response::TryGetOldestUpdateTransactionId(output)
			},
			tangram_index::read::Request::TryGetOrganizations { ids } => {
				let output =
					Self::try_get_organizations_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetOrganizations(output)
			},
			tangram_index::read::Request::TryGetProcesses { ids } => {
				let output =
					Self::try_get_processes_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetProcesses(output)
			},
			tangram_index::read::Request::TryGetProcessesWithData { ids } => {
				let output = Self::try_get_processes_with_data_with_transaction(
					db,
					subspace,
					transaction,
					&ids,
				)?;
				tangram_index::read::Response::TryGetProcessesWithData(output)
			},
			tangram_index::read::Request::TryGetSandboxes { ids } => {
				let output =
					Self::try_get_sandboxes_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetSandboxes(output)
			},
			tangram_index::read::Request::TryGetSecrets { ids } => {
				let output =
					Self::try_get_secrets_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetSecrets(output)
			},
			tangram_index::read::Request::TryGetSpecifiersForIds { ids } => {
				let output = Self::try_get_specifiers_for_ids_with_transaction(
					db,
					subspace,
					transaction,
					&ids,
				)?;
				tangram_index::read::Response::TryGetSpecifiersForIds(output)
			},
			tangram_index::read::Request::TryGetTags { ids } => {
				let output = Self::try_get_tags_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetTags(output)
			},
			tangram_index::read::Request::TryGetUsers { ids } => {
				let output = Self::try_get_users_with_transaction(db, subspace, transaction, &ids)?;
				tangram_index::read::Response::TryGetUsers(output)
			},
			tangram_index::read::Request::Visible { ids, principal } => {
				let output =
					Self::visible_with_transaction(db, subspace, transaction, &ids, &principal)?;
				tangram_index::read::Response::Visible(output)
			},
		};

		Ok(response)
	}
}
