use {
	foundationdb as fdb, opentelemetry as otel, std::ops::ControlFlow, tangram_client::prelude::*,
};

#[derive(Clone)]
pub struct Metrics {
	commit_duration: otel::metrics::Histogram<f64>,
	transaction_conflict_retry: otel::metrics::Counter<u64>,
	transaction_too_large: otel::metrics::Counter<u64>,
	transactions: otel::metrics::Counter<u64>,
}

#[derive(Clone, Copy)]
pub(crate) struct Options<'a> {
	/// Whether to run the transaction at batch priority, which yields to transactions at the default priority.
	pub batch_priority: bool,

	pub metrics: &'a Metrics,
}

#[derive(Debug)]
pub(crate) enum Error {
	FoundationDb(fdb::FdbError),
	Tangram(tg::Error),
}

pub(crate) async fn run<T, F>(database: &fdb::Database, operation: F) -> tg::Result<T>
where
	F: AsyncFn(&fdb::Transaction) -> tg::Result<ControlFlow<T, fdb::FdbError>>,
{
	let mut transaction = database
		.create_trx()
		.map_err(|error| tg::error!(!error, "failed to create a transaction"))?;
	loop {
		let result = operation(&transaction).await?;
		let value = match result {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => {
				transaction = transaction
					.on_error(error)
					.await
					.map_err(|error| tg::error!(!error, "failed to retry a transaction"))?;
				continue;
			},
		};

		match transaction.commit().await {
			Ok(_) => return Ok(value),
			Err(error) => {
				transaction = error
					.on_error()
					.await
					.map_err(|error| tg::error!(!error, "failed to retry a transaction"))?;
			},
		}
	}
}

/// Run an operation in a transaction and record its metrics. The operation runs again after a retryable error, and is told whether an earlier attempt may have committed. A transaction that is too old or too large is not run again, so that the caller can run smaller transactions in its place.
pub(crate) async fn run_with_options<T, F>(
	database: &fdb::Database,
	options: Options<'_>,
	operation: F,
) -> Result<T, Error>
where
	F: AsyncFn(&fdb::Transaction, bool) -> tg::Result<ControlFlow<T, fdb::FdbError>>,
{
	let start = std::time::Instant::now();
	let mut attempt_count = 0;
	let mut maybe_committed = false;

	let transaction = database.create_trx();
	let result = match transaction {
		Err(error) => Err(Error::FoundationDb(error)),
		Ok(mut transaction) => loop {
			attempt_count += 1;
			if options.batch_priority {
				transaction
					.set_option(fdb::options::TransactionOption::PriorityBatch)
					.unwrap();
			}
			let result = operation(&transaction, maybe_committed).await;
			let value = match result {
				Err(error) => break Err(Error::Tangram(error)),
				Ok(ControlFlow::Break(value)) => value,
				Ok(ControlFlow::Continue(error)) => {
					if is_transaction_too_old(error) {
						break Err(Error::FoundationDb(error));
					}
					match transaction.on_error(error).await {
						Ok(value) => {
							transaction = value;
							continue;
						},
						Err(error) => break Err(Error::FoundationDb(error)),
					}
				},
			};
			match transaction.commit().await {
				Ok(_) => break Ok(value),
				Err(error) => {
					if is_transaction_too_old(*error) {
						break Err(Error::FoundationDb(error.into()));
					}

					// Remember that a commit may have succeeded, so that the next attempt can recognize its own write.
					maybe_committed |= error.is_maybe_committed();
					match error.on_error().await {
						Ok(value) => {
							transaction = value;
						},
						Err(error) => break Err(Error::FoundationDb(error)),
					}
				},
			}
		},
	};

	// Record the metrics.
	let duration = start.elapsed().as_secs_f64();
	options.metrics.commit_duration.record(duration, &[]);
	options.metrics.transactions.add(1, &[]);
	if attempt_count > 1 {
		options
			.metrics
			.transaction_conflict_retry
			.add(attempt_count - 1, &[]);
	}
	if matches!(&result, Err(Error::FoundationDb(error)) if is_transaction_too_large(*error)) {
		options.metrics.transaction_too_large.add(1, &[]);
	}

	result
}

/// Run an operation that processes up to a batch size of entries in a transaction, and if the transaction is too old or too large, run it again with half the batch size, one half after the other, because the halves read the same queue.
pub(crate) async fn run_with_batch_size<T, F>(
	database: &fdb::Database,
	options: Options<'_>,
	batch_size: usize,
	operation: F,
	merge: impl Fn(&mut T, T),
) -> tg::Result<T>
where
	F: AsyncFn(&fdb::Transaction, usize) -> tg::Result<ControlFlow<T, fdb::FdbError>> + Clone,
{
	let mut output = None;
	let mut batch_sizes = vec![batch_size];
	while let Some(batch_size) = batch_sizes.pop() {
		let operation = operation.clone();
		let result = run_with_options(database, options, async move |transaction, _| {
			operation(transaction, batch_size).await
		})
		.await;
		match result {
			Ok(next) => match &mut output {
				None => output = Some(next),
				Some(output) => merge(output, next),
			},
			Err(error) if error.is_split() && batch_size > 1 => {
				let right = batch_size / 2;
				let left = batch_size - right;
				batch_sizes.push(right);
				batch_sizes.push(left);
			},
			Err(error) => return Err(error.into_error()),
		}
	}
	let output = output.unwrap();

	Ok(output)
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

impl Error {
	/// Get whether the transaction was too old or too large, so that smaller transactions can run in its place.
	#[must_use]
	pub(crate) fn is_split(&self) -> bool {
		match self {
			Self::FoundationDb(error) => {
				is_transaction_too_large(*error) || is_transaction_too_old(*error)
			},
			Self::Tangram(_) => false,
		}
	}

	/// Get whether a key or a value of the transaction exceeded its size limit.
	#[must_use]
	pub(crate) fn is_size_limit(&self) -> bool {
		match self {
			Self::FoundationDb(error) => matches!(error.code(), 2102 | 2103),
			Self::Tangram(_) => false,
		}
	}

	#[must_use]
	pub(crate) fn into_error(self) -> tg::Error {
		match self {
			Self::FoundationDb(error) => tg::error!(!error, "failed to run a transaction"),
			Self::Tangram(error) => error,
		}
	}
}

fn is_transaction_too_large(error: fdb::FdbError) -> bool {
	error.code() == 2101
}

fn is_transaction_too_old(error: fdb::FdbError) -> bool {
	error.code() == 1007
}
