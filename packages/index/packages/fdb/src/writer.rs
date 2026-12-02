use {
	self::lanes::Lanes,
	super::{
		Index, Request, Response,
		request::{Kind, Operation, Priority},
	},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	futures::{FutureExt as _, StreamExt as _, stream},
	opentelemetry as otel,
	std::{
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
};

mod lanes;

pub(super) type RequestReceiver = tokio::sync::mpsc::UnboundedReceiver<(Request, ResponseSender)>;
pub(super) type RequestSender = tokio::sync::mpsc::UnboundedSender<(Request, ResponseSender)>;
pub(super) type ResponseSender = tokio::sync::oneshot::Sender<tg::Result<Response>>;

#[derive(Clone)]
pub struct Metrics {
	commit_duration: otel::metrics::Histogram<f64>,
	transaction_conflict_retry: otel::metrics::Counter<u64>,
	transaction_too_large: otel::metrics::Counter<u64>,
	transactions: otel::metrics::Counter<u64>,
}

pub(super) struct Arg {
	pub database: Arc<fdb::Database>,
	pub max_process_depth: Option<u64>,
	pub max_write_operation_batch_size: usize,
	pub metrics: Metrics,
	pub object_permission_time_to_touch: std::time::Duration,
	pub partition_totals: crate::PartitionTotals,
	pub process_data_fragment_size: usize,
	pub process_permission_time_to_touch: std::time::Duration,
	pub receiver_high: RequestReceiver,
	pub receiver_low: RequestReceiver,
	pub receiver_medium: RequestReceiver,
	pub storage_relation_batch_size: usize,
	pub subspace: fdbt::Subspace,
	pub write_batch_concurrency: usize,
	pub write_operation_batch_size: usize,
	pub write_transaction_concurrency: usize,
}

struct RequestTracker {
	remaining: usize,
	response: tg::Result<Response>,
	sender: Option<ResponseSender>,
}

struct Batch {
	requests: Vec<Request>,
	trackers: Vec<Arc<Mutex<RequestTracker>>>,
}

#[derive(Clone, Copy)]
struct ExecutionConfig<'a> {
	max_process_depth: Option<u64>,
	metrics: &'a Metrics,
	object_permission_time_to_touch: std::time::Duration,
	partition_totals: crate::PartitionTotals,
	process_data_fragment_size: usize,
	process_permission_time_to_touch: std::time::Duration,
	storage_relation_batch_size: usize,
}

enum TransactionError {
	FoundationDb(fdb::FdbError),
	Tangram(tg::Error),
}

impl Index {
	pub(super) async fn writer_task(arg: Arg) {
		let Arg {
			database,
			max_process_depth,
			max_write_operation_batch_size,
			metrics,
			object_permission_time_to_touch,
			partition_totals,
			process_data_fragment_size,
			process_permission_time_to_touch,
			mut receiver_high,
			mut receiver_low,
			mut receiver_medium,
			storage_relation_batch_size,
			subspace,
			write_batch_concurrency,
			write_operation_batch_size,
			write_transaction_concurrency,
		} = arg;
		let write_batch_semaphore = Arc::new(tokio::sync::Semaphore::new(write_batch_concurrency));
		let config = ExecutionConfig {
			max_process_depth,
			metrics: &metrics,
			object_permission_time_to_touch,
			partition_totals,
			process_data_fragment_size,
			process_permission_time_to_touch,
			storage_relation_batch_size,
		};

		// Run the batches in lanes, which run their transactions one after another and run concurrently with each other, and stop draining requests while the lanes hold two batches of operations per lane, so that a large push does not grow the lanes without bound.
		let mut lanes = Lanes::new(
			write_transaction_concurrency,
			write_operation_batch_size,
			max_write_operation_batch_size,
		);
		let bound = write_transaction_concurrency
			.max(1)
			.saturating_mul(max_write_operation_batch_size.max(1))
			.saturating_mul(2);
		let mut running = stream::FuturesUnordered::new();
		let mut open = [true; 3];
		loop {
			// Drain the high and medium priority channels, and the low priority channel only when they are empty, while the lanes have room.
			if lanes.pending() < bound {
				let high = Self::drain_receiver(&mut receiver_high);
				let medium = Self::drain_receiver(&mut receiver_medium);
				let low = if high.is_empty() && medium.is_empty() {
					Self::drain_receiver(&mut receiver_low)
				} else {
					Vec::new()
				};
				for (request, sender) in high.into_iter().chain(medium).chain(low) {
					lanes.dispatch(request, sender);
				}
			}

			// Start a batch on each idle lane that has operations waiting.
			for (lane, batch) in lanes.next() {
				let database = &database;
				let subspace = &subspace;
				let write_batch_semaphore = write_batch_semaphore.clone();
				let future = async move {
					// Limit the transactions that apply writes, so that a large number of writes cannot flood the database or memory.
					let has_writes = batch
						.requests
						.iter()
						.any(|request| matches!(request, Request::Write(_)));
					let _permit = if has_writes {
						Some(write_batch_semaphore.acquire_owned().await.unwrap())
					} else {
						None
					};

					// Execute the batch.
					Self::execute_batch(database, subspace, batch, config)
						.boxed()
						.await;

					lane
				};
				running.push(future.boxed());
			}

			// Stop once every channel is closed and every lane is done.
			if !open.iter().any(|open| *open) && running.is_empty() && lanes.pending() == 0 {
				break;
			}

			// Wait for a lane to finish its batch or for a request, while the lanes have room.
			let room = lanes.pending() < bound;
			tokio::select! {
				biased;
				Some(lane) = running.next(), if !running.is_empty() => {
					lanes.complete(lane);
				},
				result = receiver_high.recv(), if room && open[0] => {
					match result {
						Some((request, sender)) => lanes.dispatch(request, sender),
						None => open[0] = false,
					}
				},
				result = receiver_medium.recv(), if room && open[1] => {
					match result {
						Some((request, sender)) => lanes.dispatch(request, sender),
						None => open[1] = false,
					}
				},
				result = receiver_low.recv(), if room && open[2] => {
					match result {
						Some((request, sender)) => lanes.dispatch(request, sender),
						None => open[2] = false,
					}
				},
				else => break,
			}
		}
	}

	pub(super) async fn send_write_request(&self, request: Request) -> tg::Result<Response> {
		let sender = match request.priority() {
			Priority::High => &self.writer_sender_high,
			Priority::Low => &self.writer_sender_low,
			Priority::Medium => &self.writer_sender_medium,
		};
		let (response_sender, response_receiver) = tokio::sync::oneshot::channel();
		sender
			.send((request, response_sender))
			.map_err(|error| tg::error!(!error, "failed to send the write request"))?;
		let response = response_receiver
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the write response"))??;

		Ok(response)
	}

	fn drain_receiver(receiver: &mut RequestReceiver) -> Vec<(Request, ResponseSender)> {
		let mut requests = Vec::new();
		while let Ok(item) = receiver.try_recv() {
			requests.push(item);
		}
		requests
	}

	fn create_initial_response(request: &Request) -> Response {
		match request {
			Request::AggregateUsage(_) => {
				Response::AggregateUsageOutput(tangram_index::usage::aggregate::Output::default())
			},
			Request::Clean(_) => Response::CleanOutput(tangram_index::clean::Output::default()),
			Request::ExpireUsage(_) => {
				Response::ExpireUsageOutput(tangram_index::usage::expire::Output::default())
			},
			Request::Write(_) => Response::Mutation(Ok(())),
			Request::CompletePermissionCapture(_)
			| Request::PutIndexer(_)
			| Request::PutScheduler(_)
			| Request::UpdateIndexer(_) => Response::Unit,
			Request::GetUsage { .. } => Response::Usage(tangram_index::usage::Aggregate::default()),
			Request::TouchCheckouts(_) => Response::Checkouts(Vec::new()),
			Request::TouchObjects(_) => Response::Objects(Vec::new()),
			Request::TouchProcesses(_) => Response::Processes(Vec::new()),
			Request::Update(_) => Response::UpdateOutput(tangram_index::update::Output::default()),
		}
	}

	fn request_into_operations(request: Request) -> (Vec<Operation>, Kind) {
		match request {
			Request::AggregateUsage(arg) => {
				(vec![Operation::AggregateUsage], Kind::AggregateUsage(arg))
			},
			Request::Write(arg) => {
				let operations = arg.writes.into_iter().map(Operation::Write).collect();
				(operations, Kind::Write)
			},
			Request::CompletePermissionCapture(_)
			| Request::PutIndexer(_)
			| Request::PutScheduler(_)
			| Request::UpdateIndexer(_) => unreachable!(),
			Request::Clean(crate::Clean {
				batch_size,
				max_object_touched_at,
				max_process_touched_at,
				max_sandbox_touched_at,
				now,
				partition_end,
				partition_start,
				time_to_touch,
			}) => {
				let operations = Vec::from_fn(batch_size, |_| Operation::Clean);
				(
					operations,
					Kind::Clean {
						max_object_touched_at,
						max_process_touched_at,
						max_sandbox_touched_at,
						now,
						partition_end,
						partition_start,
						time_to_touch,
					},
				)
			},
			Request::ExpireUsage(arg) => (vec![Operation::ExpireUsage], Kind::ExpireUsage(arg)),
			Request::GetUsage {
				account,
				delta_time_to_live,
				now,
				period,
			} => (
				vec![Operation::GetUsage],
				Kind::GetUsage {
					account,
					delta_time_to_live,
					now,
					period,
				},
			),
			Request::TouchCheckouts(crate::TouchCheckouts {
				ids,
				time_to_touch,
				touched_at,
			}) => {
				let operations = ids.into_iter().map(Operation::TouchCheckout).collect();
				(
					operations,
					Kind::TouchCheckouts {
						time_to_touch,
						touched_at,
					},
				)
			},
			Request::TouchObjects(crate::TouchObjects {
				account,
				ids,
				permissions,
				time_to_touch,
				touched_at,
			}) => {
				let permissions = Self::operation_permissions(permissions, ids.len());
				let operations = std::iter::zip(ids, permissions)
					.map(|(id, permissions)| Operation::TouchObject(id, permissions))
					.collect();
				(
					operations,
					Kind::TouchObjects {
						account,
						time_to_touch,
						touched_at,
					},
				)
			},
			Request::TouchProcesses(crate::TouchProcesses {
				account,
				data,
				ids,
				permissions,
				put_account,
				time_to_touch,
				touched_at,
			}) => {
				let permissions = Self::operation_permissions(permissions, ids.len());
				let operations = std::iter::zip(ids, permissions)
					.map(|(id, permissions)| Operation::TouchProcess(id, permissions))
					.collect();
				(
					operations,
					Kind::TouchProcesses {
						account,
						data,
						put_account,
						time_to_touch,
						touched_at,
					},
				)
			},
			Request::Update(crate::Update {
				batch_size,
				kind,
				partition_start,
				partition_end,
			}) => {
				let operations = Vec::from_fn(batch_size, |_| Operation::Update);
				(
					operations,
					Kind::Update {
						kind,
						partition_start,
						partition_end,
					},
				)
			},
		}
	}

	fn request_from_operations(operations: Vec<Operation>, kind: &Kind) -> Request {
		match kind {
			Kind::AggregateUsage(arg) => {
				let operations: [Operation; 1] = operations.try_into().ok().unwrap();
				let [Operation::AggregateUsage] = operations else {
					unreachable!();
				};
				Request::AggregateUsage(arg.clone())
			},
			Kind::Write => {
				let writes = operations
					.into_iter()
					.map(|operation| match operation {
						Operation::Write(write) => write,
						_ => unreachable!(),
					})
					.collect();
				Request::Write(tangram_index::write::Arg { writes })
			},
			Kind::Clean {
				max_object_touched_at,
				max_process_touched_at,
				max_sandbox_touched_at,
				now,
				partition_end,
				partition_start,
				time_to_touch,
			} => Request::Clean(crate::Clean {
				batch_size: operations.len(),
				max_object_touched_at: *max_object_touched_at,
				max_process_touched_at: *max_process_touched_at,
				max_sandbox_touched_at: *max_sandbox_touched_at,
				now: *now,
				partition_end: *partition_end,
				partition_start: *partition_start,
				time_to_touch: *time_to_touch,
			}),
			Kind::ExpireUsage(arg) => {
				let operations: [Operation; 1] = operations.try_into().ok().unwrap();
				let [Operation::ExpireUsage] = operations else {
					unreachable!();
				};
				Request::ExpireUsage(arg.clone())
			},
			Kind::GetUsage {
				account,
				delta_time_to_live,
				now,
				period,
			} => {
				let operations: [Operation; 1] = operations.try_into().ok().unwrap();
				let [Operation::GetUsage] = operations else {
					unreachable!();
				};
				Request::GetUsage {
					account: account.clone(),
					delta_time_to_live: *delta_time_to_live,
					now: *now,
					period: *period,
				}
			},
			Kind::TouchCheckouts {
				time_to_touch,
				touched_at,
			} => {
				let ids = operations
					.into_iter()
					.map(|operation| match operation {
						Operation::TouchCheckout(id) => id,
						_ => unreachable!(),
					})
					.collect();
				Request::TouchCheckouts(crate::TouchCheckouts {
					ids,
					time_to_touch: *time_to_touch,
					touched_at: *touched_at,
				})
			},
			Kind::TouchObjects {
				account,
				time_to_touch,
				touched_at,
			} => {
				let (ids, permissions): (Vec<_>, Vec<_>) = operations
					.into_iter()
					.map(|operation| match operation {
						Operation::TouchObject(id, permissions) => (id, permissions),
						_ => unreachable!(),
					})
					.unzip();
				let permissions = permissions.into_iter().collect();
				Request::TouchObjects(crate::TouchObjects {
					account: account.clone(),
					ids,
					permissions,
					time_to_touch: *time_to_touch,
					touched_at: *touched_at,
				})
			},
			Kind::TouchProcesses {
				account,
				data,
				put_account,
				time_to_touch,
				touched_at,
			} => {
				let (ids, permissions): (Vec<_>, Vec<_>) = operations
					.into_iter()
					.map(|operation| match operation {
						Operation::TouchProcess(id, permissions) => (id, permissions),
						_ => unreachable!(),
					})
					.unzip();
				let permissions = permissions.into_iter().collect();
				Request::TouchProcesses(crate::TouchProcesses {
					account: account.clone(),
					data: *data,
					ids,
					permissions,
					put_account: *put_account,
					time_to_touch: *time_to_touch,
					touched_at: *touched_at,
				})
			},
			Kind::Update {
				kind,
				partition_start,
				partition_end,
			} => Request::Update(crate::Update {
				batch_size: operations.len(),
				kind: *kind,
				partition_start: *partition_start,
				partition_end: *partition_end,
			}),
		}
	}

	fn operation_permissions(
		permissions: Option<Vec<tg::authorization::permission::Set>>,
		length: usize,
	) -> Vec<Option<tg::authorization::permission::Set>> {
		match permissions {
			Some(permissions) => permissions.into_iter().map(Some).collect(),
			None => vec![None; length],
		}
	}

	fn merge_response(target: &mut tg::Result<Response>, source: Response) {
		let Ok(target) = target else {
			return;
		};
		match (target, source) {
			(Response::AggregateUsageOutput(existing), Response::AggregateUsageOutput(new)) => {
				existing.count += new.count;
			},
			(Response::Checkouts(existing), Response::Checkouts(new)) => {
				existing.extend(new);
			},
			(Response::Mutation(existing), Response::Mutation(new)) => {
				if existing.is_ok() {
					*existing = new;
				}
			},
			(Response::Objects(existing), Response::Objects(new)) => {
				existing.extend(new);
			},
			(Response::Processes(existing), Response::Processes(new)) => {
				existing.extend(new);
			},
			(Response::CleanOutput(existing), Response::CleanOutput(new)) => {
				existing.checkout_bytes += new.checkout_bytes;
				existing.checkout_files += new.checkout_files;
				existing.checkouts.extend(new.checkouts);
				existing.object_bytes += new.object_bytes;
				existing.objects.extend(new.objects);
				existing.processes.extend(new.processes);
				existing.sandboxes.extend(new.sandboxes);
				existing.merge_unfinished_cutoff(new.unfinished_cutoff);
				existing.done = new.done;
			},
			(Response::ExpireUsageOutput(existing), Response::ExpireUsageOutput(new)) => {
				*existing = new;
			},
			(Response::UpdateOutput(existing), Response::UpdateOutput(new)) => {
				existing.merge(new);
			},
			(Response::Usage(existing), Response::Usage(new)) => {
				*existing = new;
			},
			_ => {},
		}
	}

	async fn execute_batch(
		database: &fdb::Database,
		subspace: &fdbt::Subspace,
		batch: Batch,
		config: ExecutionConfig<'_>,
	) {
		let result = Self::execute_transaction(database, subspace, &batch.requests, config).await;

		match result {
			Ok(responses) => {
				for (response, tracker) in std::iter::zip(responses, &batch.trackers) {
					Self::complete_tracker(tracker, Ok(response));
				}
			},
			Err(TransactionError::FoundationDb(error)) if Self::is_split_error(error) => {
				if batch.requests.len() > 1 {
					let mid = batch.requests.len() / 2;
					let mut requests = batch.requests;
					let mut trackers = batch.trackers;
					let right_requests = requests.split_off(mid);
					let right_trackers = trackers.split_off(mid);
					let left = Batch { requests, trackers };
					let right = Batch {
						requests: right_requests,
						trackers: right_trackers,
					};
					// Execute the halves one after another, because a lane's transactions must not overlap.
					Box::pin(Self::execute_batch(database, subspace, left, config)).await;
					Box::pin(Self::execute_batch(database, subspace, right, config)).await;
					return;
				}

				let request = batch.requests.into_iter().next().unwrap();
				let tracker = batch.trackers.into_iter().next().unwrap();
				let result = match request {
					request if !request.splittable() => Err(tg::error!(
						!error,
						"failed to execute a request that cannot be split"
					)),
					request => {
						// Split the request in half, and execute the halves one after another, because the halves of a clean or an update read the same queue and a lane's transactions must not overlap.
						let (mut operations, kind) = Self::request_into_operations(request);
						if operations.len() > 1 {
							let right = operations.split_off(operations.len() / 2);
							tracker.lock().unwrap().remaining += 1;
							let [left, right] = [operations, right].map(|operations| {
								let request = Self::request_from_operations(operations, &kind);
								Batch {
									requests: vec![request],
									trackers: vec![tracker.clone()],
								}
							});
							Box::pin(Self::execute_batch(database, subspace, left, config)).await;
							Box::pin(Self::execute_batch(database, subspace, right, config)).await;
							return;
						}
						Err(tg::error!(
							!error,
							"failed to execute a request that cannot be split"
						))
					},
				};
				match result {
					Ok(result) => Self::complete_tracker(&tracker, Ok(Response::Mutation(result))),
					Err(error) => Self::fail_tracker(&tracker, &error),
				}
			},
			Err(error) => {
				let error = match error {
					TransactionError::FoundationDb(error) => {
						tg::error!(!error, "failed to execute a batch")
					},
					TransactionError::Tangram(error) => error,
				};
				for tracker in &batch.trackers {
					Self::fail_tracker(tracker, &error);
				}
			},
		}
	}

	/// Describe a batch that exceeds the `FoundationDB` key or value size limit, naming its largest write, so that it is clear that indexing cannot proceed until a fix is rolled out.
	fn size_limit_error(error: fdb::FdbError, requests: &[Request]) -> tg::Error {
		let writes = requests
			.iter()
			.filter_map(|request| match request {
				Request::Write(arg) => Some(arg.writes.iter()),
				_ => None,
			})
			.flatten()
			.collect::<Vec<_>>();
		let largest = writes
			.into_iter()
			.filter_map(|write| {
				let size = tangram_serialize::to_vec(write).ok()?.len();
				Some((write, size))
			})
			.max_by_key(|(_, size)| *size);
		let Some((write, size)) = largest else {
			return tg::error!(
				!error,
				"a batch exceeds the FoundationDB key or value size limit, so indexing cannot proceed until a fix is rolled out"
			);
		};
		let kind = write_kind(write);

		tg::error!(
			!error,
			%kind,
			%size,
			"a write exceeds the FoundationDB key or value size limit, so indexing cannot proceed until a fix is rolled out"
		)
	}

	async fn execute_transaction(
		database: &fdb::Database,
		subspace: &fdbt::Subspace,
		requests: &[Request],
		config: ExecutionConfig<'_>,
	) -> Result<Vec<Response>, TransactionError> {
		let priority_batch = requests.iter().all(|request| {
			matches!(
				request,
				Request::AggregateUsage(_)
					| Request::Write(_)
					| Request::CompletePermissionCapture(_)
					| Request::Clean(_)
					| Request::ExpireUsage(_)
					| Request::GetUsage { .. }
					| Request::Update(_)
			)
		});

		let result =
			Self::execute_transaction_inner(database, subspace, requests, config, priority_batch)
				.await;

		// Name the largest write of a batch that exceeds the size limit, so that the indexer's retry logs show what is blocking indexing.
		match result {
			Err(TransactionError::FoundationDb(error)) if Self::is_size_limit(error) => {
				let error = Self::size_limit_error(error, requests);
				Err(TransactionError::Tangram(error))
			},
			result => result,
		}
	}

	async fn execute_transaction_inner(
		database: &fdb::Database,
		subspace: &fdbt::Subspace,
		requests: &[Request],
		config: ExecutionConfig<'_>,
		priority_batch: bool,
	) -> Result<Vec<Response>, TransactionError> {
		let start = std::time::Instant::now();
		let mut attempt_count = 0;
		let mut maybe_committed = false;

		let transaction = database.create_trx();
		let result = match transaction {
			Err(error) => Err(TransactionError::FoundationDb(error)),
			Ok(mut transaction) => loop {
				attempt_count += 1;
				if priority_batch {
					transaction
						.set_option(fdb::options::TransactionOption::PriorityBatch)
						.unwrap();
				}
				let result = Self::execute_requests_with_transaction(
					&transaction,
					subspace,
					requests,
					config,
					maybe_committed,
				)
				.await;
				let responses = match result {
					Err(error) => break Err(TransactionError::Tangram(error)),
					Ok(ControlFlow::Break(responses)) => responses,
					Ok(ControlFlow::Continue(error)) => {
						if Self::is_transaction_too_old(error) {
							break Err(TransactionError::FoundationDb(error));
						}
						match transaction.on_error(error).await {
							Ok(value) => {
								transaction = value;
								continue;
							},
							Err(error) => break Err(TransactionError::FoundationDb(error)),
						}
					},
				};
				match transaction.commit().await {
					Ok(_) => break Ok(responses),
					Err(error) => {
						if Self::is_transaction_too_old(*error) {
							break Err(TransactionError::FoundationDb(error.into()));
						}

						// Remember that a commit may have succeeded, so that the next attempt can recognize its own write.
						maybe_committed |= error.is_maybe_committed();
						match error.on_error().await {
							Ok(value) => {
								transaction = value;
							},
							Err(error) => break Err(TransactionError::FoundationDb(error)),
						}
					},
				}
			},
		};

		let duration = start.elapsed().as_secs_f64();
		config.metrics.commit_duration.record(duration, &[]);
		config.metrics.transactions.add(1, &[]);

		if attempt_count > 1 {
			config
				.metrics
				.transaction_conflict_retry
				.add(attempt_count - 1, &[]);
		}
		if matches!(
			&result,
			Err(TransactionError::FoundationDb(error)) if Self::is_transaction_too_large(*error)
		) {
			config.metrics.transaction_too_large.add(1, &[]);
		}

		result
	}

	async fn execute_requests_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		requests: &[Request],
		config: ExecutionConfig<'_>,
		maybe_committed: bool,
	) -> tg::Result<ControlFlow<Vec<Response>, fdb::FdbError>> {
		let mut responses = Vec::with_capacity(requests.len());
		for request in requests {
			let result =
				Self::execute_request(txn, subspace, request, config, maybe_committed).await;
			let response = crate::propagate!(result);
			responses.push(response);
		}

		Ok(ControlFlow::Break(responses))
	}

	async fn execute_request(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		request: &Request,
		config: ExecutionConfig<'_>,
		maybe_committed: bool,
	) -> tg::Result<ControlFlow<Response, fdb::FdbError>> {
		let ExecutionConfig {
			max_process_depth,
			object_permission_time_to_touch,
			partition_totals,
			process_permission_time_to_touch,
			storage_relation_batch_size,
			..
		} = config;
		let partition_total = partition_totals.cleaning;
		let usage_partition_total = partition_totals.usage;
		let response = match request {
			Request::CompletePermissionCapture(entry) => {
				Self::complete_permission_capture_with_transaction(txn, subspace, entry);
				Response::Unit
			},
			Request::AggregateUsage(arg) => {
				let result = Self::aggregate_usage_with_transaction(txn, subspace, arg).await;
				let output = crate::propagate!(result);
				Response::AggregateUsageOutput(output)
			},
			Request::Write(arg) => {
				let result = Self::write_with_transaction(
					txn,
					subspace,
					&arg.writes,
					config.partition_totals,
					config.process_data_fragment_size,
					maybe_committed,
				)
				.await;
				let result = crate::propagate!(result);
				Response::Mutation(result)
			},
			Request::Clean(crate::Clean {
				batch_size,
				max_object_touched_at,
				max_process_touched_at,
				max_sandbox_touched_at,
				now,
				partition_end,
				partition_start,
				time_to_touch,
			}) => {
				let arg = super::clean::TransactionArg {
					batch_size: *batch_size,
					max_object_touched_at: *max_object_touched_at,
					max_process_touched_at: *max_process_touched_at,
					max_sandbox_touched_at: *max_sandbox_touched_at,
					now: *now,
					partition_end: *partition_end,
					partition_start: *partition_start,
					partition_totals,
					subspace,
					time_to_touch: *time_to_touch,
					txn,
				};
				let result = Self::clean_with_transaction(arg).await;
				let output = crate::propagate!(result);
				Response::CleanOutput(output)
			},
			Request::ExpireUsage(arg) => {
				let result =
					Self::expire_usage_with_transaction(txn, subspace, arg, usage_partition_total)
						.await;
				let output = crate::propagate!(result);
				Response::ExpireUsageOutput(output)
			},
			Request::GetUsage {
				account,
				delta_time_to_live,
				now,
				period,
			} => {
				let result = Self::get_usage_with_transaction(
					txn,
					subspace,
					account,
					*period,
					*now,
					*delta_time_to_live,
					usage_partition_total,
				)
				.await;
				let output = crate::propagate!(result);
				Response::Usage(output)
			},
			Request::PutIndexer(arg) => {
				let result = Self::put_indexer_with_transaction(txn, subspace, arg).await;
				crate::propagate!(result);
				Response::Unit
			},
			Request::PutScheduler(arg) => {
				let result = Self::put_scheduler_with_transaction(txn, subspace, arg).await;
				crate::propagate!(result);
				Response::Unit
			},
			Request::TouchCheckouts(crate::TouchCheckouts {
				ids,
				time_to_touch,
				touched_at,
			}) => {
				let result = Self::touch_checkouts_with_transaction(
					txn,
					subspace,
					ids,
					*touched_at,
					*time_to_touch,
					partition_total,
				)
				.await;
				let output = crate::propagate!(result);
				Response::Checkouts(output)
			},
			Request::TouchObjects(arg) => {
				let result = Self::touch_objects_with_account_with_transaction(
					txn,
					subspace,
					arg,
					partition_totals,
				)
				.await;
				let output = crate::propagate!(result);
				Response::Objects(output)
			},
			Request::TouchProcesses(arg) => {
				let result = Self::touch_processes_with_account_with_transaction(
					txn,
					subspace,
					arg,
					partition_totals,
				)
				.await;
				let output = crate::propagate!(result);
				Response::Processes(output)
			},
			Request::Update(crate::Update {
				batch_size,
				kind,
				partition_start,
				partition_end,
			}) => {
				let result = Self::update_with_transaction(
					txn,
					subspace,
					*batch_size,
					*kind,
					*partition_start,
					*partition_end,
					max_process_depth,
					object_permission_time_to_touch,
					process_permission_time_to_touch,
					partition_totals,
					storage_relation_batch_size,
				)
				.await;
				let output = crate::propagate!(result);
				Response::UpdateOutput(output)
			},
			Request::UpdateIndexer(arg) => {
				let result = Self::update_indexer_with_transaction(txn, subspace, arg).await;
				crate::propagate!(result);
				Response::Unit
			},
		};

		Ok(ControlFlow::Break(response))
	}

	fn is_transaction_too_large(error: fdb::FdbError) -> bool {
		error.code() == 2101
	}

	fn is_transaction_too_old(error: fdb::FdbError) -> bool {
		error.code() == 1007
	}

	fn is_size_limit(error: fdb::FdbError) -> bool {
		matches!(error.code(), 2102 | 2103)
	}

	fn is_split_error(error: fdb::FdbError) -> bool {
		Self::is_transaction_too_large(error) || Self::is_transaction_too_old(error)
	}

	fn complete_tracker(tracker: &Arc<Mutex<RequestTracker>>, result: tg::Result<Response>) {
		let mut state = tracker.lock().unwrap();
		match result {
			Ok(response) => Self::merge_response(&mut state.response, response),
			Err(error) => {
				if state.response.is_ok() {
					state.response = Err(error);
				}
			},
		}
		state.remaining -= 1;
		if state.remaining == 0
			&& let Some(sender) = state.sender.take()
		{
			sender
				.send(std::mem::replace(&mut state.response, Ok(Response::Unit)))
				.ok();
		}
	}

	fn fail_tracker(tracker: &Arc<Mutex<RequestTracker>>, error: &tg::Error) {
		let mut state = tracker.lock().unwrap();
		if state.response.is_ok() {
			state.response = Err(error.clone());
		}
		state.remaining -= 1;
		if state.remaining == 0
			&& let Some(sender) = state.sender.take()
		{
			sender
				.send(std::mem::replace(&mut state.response, Ok(Response::Unit)))
				.ok();
		}
	}
}

impl Metrics {
	pub(super) fn new() -> Self {
		let meter = otel::global::meter("tangram_index_fdb");

		let commit_duration = meter
			.f64_histogram("index.fdb.commit_duration")
			.with_description("FDB transaction commit duration in seconds.")
			.with_unit("s")
			.build();

		let transaction_conflict_retry = meter
			.u64_counter("index.fdb.transaction_conflict_retry")
			.with_description("Number of FDB transaction conflict retries.")
			.build();

		let transaction_too_large = meter
			.u64_counter("index.fdb.transaction_too_large")
			.with_description("Number of FDB transaction too large errors.")
			.build();

		let transactions = meter
			.u64_counter("index.fdb.transactions")
			.with_description("Total number of FDB transactions.")
			.build();

		Self {
			commit_duration,
			transaction_conflict_retry,
			transaction_too_large,
			transactions,
		}
	}
}

fn write_kind(write: &tangram_index::Write) -> &'static str {
	match write {
		tangram_index::Write::PutRunner(_) => "put_runner",
		tangram_index::Write::DeleteCheckout(_) => "delete_checkout",
		tangram_index::Write::DeleteDelegations(_) => "delete_delegations",
		tangram_index::Write::DeleteGroup(_) => "delete_group",
		tangram_index::Write::DeleteGroupMember(_) => "delete_group_member",
		tangram_index::Write::DeleteOrganization(_) => "delete_organization",
		tangram_index::Write::DeleteOrganizationMember(_) => "delete_organization_member",
		tangram_index::Write::DeletePermission(_) => "delete_permission",
		tangram_index::Write::DeleteSandbox(_) => "delete_sandbox",
		tangram_index::Write::DeleteSchedulerProcess(_) => "delete_scheduler_process",
		tangram_index::Write::DeleteSchedulerSandbox(_) => "delete_scheduler_sandbox",
		tangram_index::Write::DeleteSecret(_) => "delete_secret",
		tangram_index::Write::DeleteTag(_) => "delete_tag",
		tangram_index::Write::DeleteUser(_) => "delete_user",
		tangram_index::Write::EnqueuePermissionCapture(_) => "enqueue_permission_capture",
		tangram_index::Write::PutAccountObject(_) => "put_account_object",
		tangram_index::Write::PutAccountProcess(_) => "put_account_process",
		tangram_index::Write::PutCheckout(_) => "put_checkout",
		tangram_index::Write::PutDelegation(_) => "put_delegation",
		tangram_index::Write::PutGroup(_) => "put_group",
		tangram_index::Write::PutGroupMember(_) => "put_group_member",
		tangram_index::Write::PutObject(_) => "put_object",
		tangram_index::Write::PutOrganization(_) => "put_organization",
		tangram_index::Write::PutOrganizationMember(_) => "put_organization_member",
		tangram_index::Write::PutPermission(_) => "put_permission",
		tangram_index::Write::PutProcess(_) => "put_process",
		tangram_index::Write::PutSandbox(_) => "put_sandbox",
		tangram_index::Write::PutSchedulerProcess(_) => "put_scheduler_process",
		tangram_index::Write::PutSchedulerSandbox(_) => "put_scheduler_sandbox",
		tangram_index::Write::PutSecret(_) => "put_secret",
		tangram_index::Write::PutSync(_) => "put_sync",
		tangram_index::Write::PutTag(_) => "put_tag",
		tangram_index::Write::PutUser(_) => "put_user",
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn split_request_preserves_the_first_logic_error() {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let tracker = Arc::new(Mutex::new(RequestTracker {
			remaining: 3,
			response: Ok(Response::Mutation(Ok(()))),
			sender: Some(sender),
		}));
		Index::complete_tracker(
			&tracker,
			Ok(Response::Mutation(Err(tg::error!("first rejection")))),
		);
		Index::complete_tracker(&tracker, Ok(Response::Mutation(Ok(()))));
		Index::complete_tracker(
			&tracker,
			Ok(Response::Mutation(Err(tg::error!("second rejection")))),
		);
		let Response::Mutation(result) = receiver.await.unwrap().unwrap() else {
			panic!()
		};
		assert_eq!(
			result.unwrap_err().message().as_deref(),
			Some("first rejection")
		);
	}

	#[tokio::test]
	async fn transaction_failure_overrides_a_pending_logic_error() {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let tracker = Arc::new(Mutex::new(RequestTracker {
			remaining: 2,
			response: Ok(Response::Mutation(Ok(()))),
			sender: Some(sender),
		}));
		Index::complete_tracker(
			&tracker,
			Ok(Response::Mutation(Err(tg::error!("logic rejection")))),
		);
		Index::fail_tracker(&tracker, &tg::error!("transaction failure"));
		let error = receiver.await.unwrap().err().unwrap();
		assert_eq!(error.message().as_deref(), Some("transaction failure"));
	}
}
