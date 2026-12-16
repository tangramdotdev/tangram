use {
	super::Index,
	foundationdb as fdb, foundationdb_tuple as fdbt,
	futures::{StreamExt as _, stream::FuturesUnordered},
	std::{ops::ControlFlow, sync::Arc},
	tangram_client::prelude::*,
};

#[cfg(test)]
mod tests;

type Batch = Vec<(
	tangram_index::read::Request,
	tangram_index::read::ResponseSender,
)>;

pub(super) struct Arg {
	/// The maximum number of requests that a read task reads in one transaction.
	pub batch_size: usize,
	pub database: Arc<fdb::Database>,
	pub partition_totals: crate::PartitionTotals,
	pub receiver: tokio::sync::Mutex<tangram_index::read::Receiver>,
	pub subspace: fdbt::Subspace,
	pub verification_concurrency: usize,
}

impl Index {
	/// Take the requests that wait and read them in one transaction, until the requests end.
	pub(super) async fn read_task(arg: Arc<Arg>) {
		while let Some(requests) = Self::take_read_requests(&arg.receiver, arg.batch_size).await {
			Self::execute_read_batch(
				arg.verification_concurrency,
				&arg.database,
				arg.partition_totals,
				&arg.subspace,
				requests,
			)
			.await;
		}
	}

	/// Wait for a request, and then take the requests that wait, up to the batch size, so that the batch is fixed before its transaction opens.
	async fn take_read_requests(
		receiver: &tokio::sync::Mutex<tangram_index::read::Receiver>,
		batch_size: usize,
	) -> Option<Batch> {
		let mut receiver = receiver.lock().await;
		let request = receiver.recv().await?;
		let mut requests = Vec::with_capacity(batch_size);
		requests.push(request);
		while requests.len() < batch_size {
			let Ok(request) = receiver.try_recv() else {
				break;
			};
			requests.push(request);
		}

		Some(requests)
	}

	pub(super) async fn send_read_request(
		&self,
		request: tangram_index::read::Request,
	) -> tg::Result<tangram_index::read::Response> {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		self.read_sender
			.send((request, sender))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the read request"))?;
		let response = receiver
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the read response"))??;

		Ok(response)
	}

	async fn execute_read_batch(
		verification_concurrency: usize,
		database: &fdb::Database,
		partition_totals: crate::PartitionTotals,
		subspace: &fdbt::Subspace,
		requests: Vec<(
			tangram_index::read::Request,
			tangram_index::read::ResponseSender,
		)>,
	) {
		// Remove the closed requests.
		let mut requests = requests
			.into_iter()
			.filter(|(_, sender)| !sender.is_closed())
			.map(|(request, sender)| (request, sender, None::<tangram_index_verify::Batch>))
			.collect::<Vec<_>>();
		if requests.is_empty() {
			return;
		}

		// Create the transaction.
		let mut transaction = match database.create_trx() {
			Err(error) => {
				let error = tg::error!(!error, "failed to create a read transaction");
				for (_, sender, _) in requests {
					sender.send(Err(error.clone())).ok();
				}

				return;
			},
			Ok(transaction) => transaction,
		};
		loop {
			let started = std::time::Instant::now();
			let request_count = requests.len();
			tracing::debug!(request_count, "starting an index read transaction");
			let verification_fact_cache = tangram_index_verify::facts::Cache::new();
			let (retry_error, mut retry_requests) = {
				// Execute the pending requests concurrently.
				let transaction = &transaction;
				let request_count = requests.len();
				let mut futures = requests
					.into_iter()
					.map(|(request, sender, mut batch)| {
						let verification_fact_cache = verification_fact_cache.clone();
						async move {
							let result = Self::execute_read_request(
								verification_fact_cache,
								verification_concurrency,
								partition_totals,
								transaction,
								subspace,
								&request,
								&mut batch,
							)
							.await;

							(result, request, sender, batch)
						}
					})
					.collect::<FuturesUnordered<_>>();

				// Send each completed response and collect the retryable requests.
				let mut retry_error = None;
				let mut retry_requests = Vec::with_capacity(request_count);
				while let Some((result, request, sender, batch)) = futures.next().await {
					match result {
						Err(error) => {
							sender.send(Err(error)).ok();
						},
						Ok(ControlFlow::Break(response)) => {
							sender.send(Ok(response)).ok();
						},
						Ok(ControlFlow::Continue(error)) if error.is_retryable() => {
							if !sender.is_closed() {
								retry_error.get_or_insert(error);
								retry_requests.push((request, sender, batch));
							}
						},
						Ok(ControlFlow::Continue(error)) => {
							let error = tg::error!(!error, "failed to execute a read request");
							sender.send(Err(error)).ok();
						},
					}
				}

				(retry_error, retry_requests)
			};
			let Some(error) = retry_error else {
				tracing::debug!(
					request_count,
					elapsed_ms = started.elapsed().as_millis(),
					"finished an index read transaction"
				);
				return;
			};
			retry_requests.retain(|(_, sender, _)| !sender.is_closed());
			if retry_requests.is_empty() {
				return;
			}

			tracing::warn!(
				code = error.code(),
				request_count,
				retry_requests = retry_requests.len(),
				elapsed_ms = started.elapsed().as_millis(),
				"retrying an index read transaction"
			);

			// Reset the transaction for the retryable requests.
			transaction = match transaction.on_error(error).await {
				Err(error) => {
					let error = tg::error!(!error, "failed to retry a read transaction");
					for (_, sender, _) in retry_requests {
						sender.send(Err(error.clone())).ok();
					}

					return;
				},
				Ok(transaction) => transaction,
			};
			requests = retry_requests;
		}
	}

	async fn execute_read_request(
		verification_fact_cache: tangram_index_verify::facts::Cache<fdb::FdbError>,
		verification_concurrency: usize,
		partition_totals: crate::PartitionTotals,
		transaction: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		request: &tangram_index::read::Request,
		batch: &mut Option<tangram_index_verify::Batch>,
	) -> tg::Result<ControlFlow<tangram_index::read::Response, fdb::FdbError>> {
		let response = match request {
			tangram_index::read::Request::VerifyBatch { args, config } => {
				let batch = match batch {
					Some(batch) => batch,
					None => batch.insert(tangram_index_verify::Batch::with_principals(
						args.clone(),
						*config,
					)?),
				};
				let result = Self::verify_batch_with_transaction(
					verification_fact_cache,
					verification_concurrency,
					transaction,
					subspace,
					batch,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::VerifyBatch(output)
			},
			tangram_index::read::Request::CaptureBatch {
				batch_size,
				partition_end,
				partition_start,
			} => {
				let entries = crate::propagate!(
					Self::capture_batch_with_transaction(
						transaction,
						subspace,
						*batch_size,
						*partition_start,
						*partition_end,
					)
					.await
				);
				tangram_index::read::Response::CaptureBatch(entries)
			},
			tangram_index::read::Request::ContainsIds { ids } => {
				let result = Self::contains_ids_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::ContainsIds(output)
			},
			tangram_index::read::Request::GetIndexers => {
				let result = Self::get_indexers_with_transaction(transaction, subspace).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetIndexers(output)
			},
			tangram_index::read::Request::GetSchedulers => {
				let result = Self::get_schedulers_with_transaction(transaction, subspace).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetSchedulers(output)
			},
			tangram_index::read::Request::GetPermissions { args } => {
				let result =
					Self::get_permissions_with_transaction(transaction, subspace, args).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetPermissions(output)
			},
			tangram_index::read::Request::TryGetProcessChildrenCount { id } => {
				let result = Self::try_get_process_children_count_with_transaction(
					transaction,
					subspace,
					id,
				)
				.await?;
				let output = match result {
					ControlFlow::Break(output) => output,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				tangram_index::read::Response::TryGetProcessChildrenCount(output)
			},
			tangram_index::read::Request::TryGetSandboxProcessesCount { id } => {
				let result = Self::try_get_sandbox_processes_count_with_transaction(
					transaction,
					subspace,
					id,
				)
				.await?;
				let output = match result {
					ControlFlow::Break(output) => output,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				tangram_index::read::Response::TryGetSandboxProcessesCount(output)
			},
			tangram_index::read::Request::TryGetProcessChildren {
				id,
				length,
				position,
			} => {
				let result = Self::try_get_process_children_page_with_transaction(
					transaction,
					subspace,
					id,
					*position,
					*length,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetProcessChildren(output)
			},
			tangram_index::read::Request::TryGetSandboxProcesses {
				id,
				length,
				position,
			} => {
				let result = Self::try_get_sandbox_processes_page_with_transaction(
					transaction,
					subspace,
					id,
					*position,
					*length,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetSandboxProcesses(output)
			},
			tangram_index::read::Request::TryGetProcessChildrenAndObjects { id } => {
				let result = Self::try_get_process_children_and_objects_with_transaction(
					transaction,
					subspace,
					id,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetProcessChildrenAndObjects(output)
			},
			tangram_index::read::Request::TryGetRunner { runner } => {
				let result =
					Self::try_get_runner_with_transaction(transaction, subspace, runner).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetRunner(output)
			},
			tangram_index::read::Request::GetRunnerPushes { runner } => {
				let result =
					Self::get_runner_pushes_with_transaction(transaction, subspace, runner).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetRunnerPushes(output)
			},
			tangram_index::read::Request::GetRunnerSandboxes { runner } => {
				let result =
					Self::get_runner_sandboxes_with_transaction(transaction, subspace, runner)
						.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetRunnerSandboxes(output)
			},
			tangram_index::read::Request::GetSchedulerProcesses { scheduler } => {
				let result = Self::get_scheduler_processes_with_transaction(
					transaction,
					subspace,
					scheduler,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetSchedulerProcesses(output)
			},
			tangram_index::read::Request::GetSchedulerRunners { scheduler } => {
				let result =
					Self::get_scheduler_runners_with_transaction(transaction, subspace, scheduler)
						.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetSchedulerRunners(output)
			},
			tangram_index::read::Request::GetSchedulerSandboxes { scheduler } => {
				let result = Self::get_scheduler_sandboxes_with_transaction(
					transaction,
					subspace,
					scheduler,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetSchedulerSandboxes(output)
			},
			tangram_index::read::Request::GetSubjectsForPrincipal { principal } => {
				let result = Self::get_subjects_for_principal_with_transaction(
					transaction,
					subspace,
					principal,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::GetSubjectsForPrincipal(output)
			},

			tangram_index::read::Request::GetTransactionId => {
				let result = transaction.get_read_version().await;
				let output = crate::retry!(result).cast_unsigned();
				tangram_index::read::Response::GetTransactionId(output)
			},
			tangram_index::read::Request::ListProcessesForCreator { arg } => {
				let result = Self::list_processes_for_principal_with_transaction(
					transaction,
					subspace,
					arg,
					super::Kind::CreatorProcess,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::ListProcesses(output)
			},
			tangram_index::read::Request::ListProcessesForOwner { arg } => {
				let result = Self::list_processes_for_principal_with_transaction(
					transaction,
					subspace,
					arg,
					super::Kind::OwnerProcess,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::ListProcesses(output)
			},
			tangram_index::read::Request::ListSandboxIds { after, limit } => {
				let result = Self::list_sandbox_ids_with_transaction(
					transaction,
					subspace,
					after.as_ref(),
					*limit,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::ListSandboxIds(output)
			},
			tangram_index::read::Request::ListSandboxesForCreator { arg } => {
				let result = Self::list_sandboxes_for_principal_with_transaction(
					transaction,
					subspace,
					arg,
					super::Kind::CreatorSandbox,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::ListSandboxes(output)
			},
			tangram_index::read::Request::ListSandboxesForOwner { arg } => {
				let result = Self::list_sandboxes_for_principal_with_transaction(
					transaction,
					subspace,
					arg,
					super::Kind::OwnerSandbox,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::ListSandboxes(output)
			},
			tangram_index::read::Request::ProcessHasAncestor { ancestor, process } => {
				let result = Self::process_has_ancestor_with_transaction(
					transaction,
					subspace,
					process,
					ancestor,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::ProcessHasAncestor(output)
			},
			tangram_index::read::Request::TryGetAncestors { id } => {
				let result =
					Self::try_get_ancestors_with_transaction(transaction, subspace, id).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetAncestors(output)
			},
			tangram_index::read::Request::GetProcessTokens(key) => {
				let output =
					crate::propagate!(Self::read_process_tokens(transaction, subspace, key).await);
				tangram_index::read::Response::GetProcessTokens(output)
			},
			tangram_index::read::Request::GetCheckoutTokens { id, now } => {
				let mut output =
					crate::propagate!(Self::read_checkout_tokens(transaction, subspace, id).await);
				output.retain_unexpired(*now);
				tangram_index::read::Response::GetCheckoutTokens(output)
			},
			tangram_index::read::Request::TryGetCheckouts { ids } => {
				let result =
					Self::try_get_checkouts_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetCheckouts(output)
			},
			tangram_index::read::Request::TryGetCachedProcesses { command } => {
				let result =
					Self::try_get_cached_processes_with_transaction(transaction, subspace, command)
						.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetCachedProcesses(output)
			},
			tangram_index::read::Request::TryGetGroups { ids } => {
				let result =
					Self::try_get_groups_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetGroups(output)
			},
			tangram_index::read::Request::TryGetIdsForSpecifiers { specifiers } => {
				let result = Self::try_get_ids_for_specifiers_with_transaction(
					transaction,
					subspace,
					specifiers,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetIdsForSpecifiers(output)
			},
			tangram_index::read::Request::TryGetIndexer(arg) => {
				let result =
					Self::try_get_indexer_with_transaction(transaction, subspace, arg).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetIndexer(output)
			},
			tangram_index::read::Request::TryGetSandboxScheduler { sandbox } => {
				let result = Self::try_get_sandbox_scheduler_with_transaction(
					transaction,
					subspace,
					sandbox,
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetSandboxScheduler(output)
			},
			tangram_index::read::Request::TryGetScheduler(arg) => {
				let result =
					Self::try_get_scheduler_with_transaction(transaction, subspace, arg).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetScheduler(output)
			},
			tangram_index::read::Request::TryGetObjectChildren { id } => {
				let object = crate::propagate!(
					Self::try_get_object_with_transaction(transaction, subspace, id).await
				);
				let output = if object.is_some() {
					let children = crate::propagate!(
						crate::page::collect(|after| async move {
							Self::get_object_children_page_with_transaction(
								transaction,
								subspace,
								id,
								after.as_deref(),
								crate::page::PAGE_SIZE,
							)
							.await
						})
						.await
					);
					Some(children)
				} else {
					None
				};
				tangram_index::read::Response::TryGetObjectChildren(output)
			},
			tangram_index::read::Request::TryGetObjects { ids } => {
				let result =
					Self::try_get_objects_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetObjects(output)
			},
			tangram_index::read::Request::TryGetOldestUpdateTransactionId {
				kind: tangram_index::update::Kind::UsageAggregation,
				now,
			} => {
				// A usage aggregation's entries have no transaction ID, so it is as old as possible while an entry remains for an hour that ended.
				let result = Self::contains_ended_usage_aggregation_with_transaction(
					transaction,
					subspace,
					*now,
					partition_totals.usage_aggregation,
				)
				.await;
				let output = crate::propagate!(result).then_some(0);
				tangram_index::read::Response::TryGetOldestUpdateTransactionId(output)
			},
			tangram_index::read::Request::TryGetOldestUpdateTransactionId { kind, now: _ } => {
				let result = Self::try_get_oldest_update_transaction_id_with_transaction(
					transaction,
					subspace,
					*kind,
					partition_totals.update(*kind),
				)
				.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetOldestUpdateTransactionId(output)
			},
			tangram_index::read::Request::TryGetOrganizations { ids } => {
				let result =
					Self::try_get_organizations_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetOrganizations(output)
			},
			tangram_index::read::Request::TryGetProcesses { ids } => {
				let result =
					Self::try_get_processes_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetProcesses(output)
			},
			tangram_index::read::Request::TryGetProcessesWithData { ids } => {
				let result =
					Self::try_get_processes_with_data_with_transaction(transaction, subspace, ids)
						.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetProcessesWithData(output)
			},
			tangram_index::read::Request::TryGetSandboxes { ids } => {
				let result =
					Self::try_get_sandboxes_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetSandboxes(output)
			},
			tangram_index::read::Request::TryGetSecrets { ids } => {
				let result =
					Self::try_get_secrets_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetSecrets(output)
			},
			tangram_index::read::Request::TryGetSpecifiersForIds { ids } => {
				let result =
					Self::try_get_specifiers_for_ids_with_transaction(transaction, subspace, ids)
						.await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetSpecifiersForIds(output)
			},
			tangram_index::read::Request::TryGetSyncs { ids } => {
				let result = Self::try_get_syncs_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetSyncs(output)
			},
			tangram_index::read::Request::TryGetTags { ids } => {
				let result = Self::try_get_tags_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetTags(output)
			},
			tangram_index::read::Request::TryGetUsers { ids } => {
				let result = Self::try_get_users_with_transaction(transaction, subspace, ids).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::TryGetUsers(output)
			},
			tangram_index::read::Request::Visible { ids, principal } => {
				let result =
					Self::visible_with_transaction(transaction, subspace, ids, principal).await;
				let output = crate::propagate!(result);
				tangram_index::read::Response::Visible(output)
			},
		};

		Ok(ControlFlow::Break(response))
	}
}
