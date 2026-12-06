use {
	super::queue::{Entry, Queue},
	crate::{Index, transaction},
	foundationdb as fdb, foundationdb_tuple as fdbt,
	std::{ops::ControlFlow, sync::Arc},
	tangram_client::prelude::*,
};

pub(crate) struct Arg {
	pub database: Arc<fdb::Database>,
	pub metrics: crate::Metrics,
	pub partition_totals: crate::PartitionTotals,
	pub process_data_fragment_size: usize,
	pub queue: Arc<Queue>,
	pub subspace: fdbt::Subspace,

	/// The estimated bytes of the keys and values that a transaction sets, at which a write task stops taking writes from the queue.
	pub transaction_size: usize,
}

impl Index {
	/// Take the writes that wait in the queue and apply them in one transaction, until the queue is closed and empty.
	pub(crate) async fn write_task(arg: Arc<Arg>) {
		loop {
			// Listen for a notification before taking from the queue, so that a push between the take and the wait is not missed.
			let notified = arg.queue.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();

			// Take the entries that wait, or wait for a notification.
			let Some(batch) = arg.queue.take(arg.transaction_size) else {
				if arg.queue.closed() {
					break;
				}
				notified.await;
				continue;
			};

			// Apply the entries.
			Self::write_entries(&arg, batch.entries).await;
			arg.queue.release(&batch.affinities);
		}
	}

	/// Apply entries in one transaction and send each its output. If the transaction is too old or too large, then apply each half of the entries in a transaction of its own.
	async fn write_entries(arg: &Arc<Arg>, entries: Vec<Entry>) {
		let writes = entries
			.iter()
			.map(|entry| entry.writes.clone())
			.collect::<Vec<_>>();
		let high = entries.iter().any(|entry| entry.high);
		let result = Self::write_transaction(arg, writes.clone(), high).await;
		match result {
			Ok(outputs) => {
				for (entry, output) in std::iter::zip(entries, outputs) {
					entry.sender.send(Ok(output)).ok();
				}
			},
			Err(error) if error.is_split() && entries.len() > 1 => {
				let mut left = entries;
				let right = left.split_off(left.len() / 2);
				Box::pin(Self::write_entries(arg, left)).await;
				Box::pin(Self::write_entries(arg, right)).await;
			},
			Err(error) if error.is_split() => {
				let entry = entries.into_iter().next().unwrap();
				let output = Self::write_halves(arg, &entry.writes, entry.high, error).await;
				entry.sender.send(output).ok();
			},
			Err(error) => {
				let error = Self::write_error(error, &writes);
				for entry in entries {
					entry.sender.send(Err(error.clone())).ok();
				}
			},
		}
	}

	/// Apply each half of a call's writes in a transaction of its own, one half after the other, after a transaction with all of them was too old or too large. Writes with a conditional put are not split, because they apply whole or not at all.
	async fn write_halves(
		arg: &Arc<Arg>,
		writes: &[tangram_index::Write],
		high: bool,
		error: transaction::Error,
	) -> super::queue::Output {
		let conditional = tangram_index::write::conditional_sandbox_puts(writes)
			.next()
			.is_some();
		if writes.len() < 2 || conditional {
			let error = error.into_error();
			return Err(tg::error!(
				!error,
				"failed to apply writes that cannot be split"
			));
		}
		let (left, right) = writes.split_at(writes.len() / 2);
		let mut outputs = Vec::new();
		let mut rejection = None;
		for writes in [left, right] {
			let half = vec![Arc::new(writes.to_vec())];
			let result = Self::write_transaction(arg, half.clone(), high).await;
			let output = match result {
				Ok(mut outputs) => outputs.pop().unwrap(),
				Err(error) if error.is_split() => {
					Box::pin(Self::write_halves(arg, writes, high, error)).await?
				},
				Err(error) => return Err(Self::write_error(error, &half)),
			};
			match output {
				Ok(output) => outputs.extend(output),
				Err(error) => {
					rejection.get_or_insert(error);
				},
			}
		}

		// Return the first rejection, since a rejected write does not affect the other writes.
		let output = rejection.map_or(Ok(outputs), Err);

		Ok(output)
	}

	/// Apply the writes of each call in one transaction, and return each call's output. The transaction yields to transactions at the default priority unless a caller waits for its writes.
	async fn write_transaction(
		arg: &Arc<Arg>,
		writes: Vec<Arc<Vec<tangram_index::Write>>>,
		high: bool,
	) -> Result<Vec<tg::Result<Vec<tangram_index::write::Output>>>, transaction::Error> {
		let options = transaction::Options {
			batch_priority: !high,
			metrics: &arg.metrics,
		};
		let database = arg.database.clone();
		let arg = arg.clone();
		let operation = async move |txn: &fdb::Transaction, maybe_committed: bool| {
			let mut outputs = Vec::with_capacity(writes.len());
			for writes in &writes {
				let output = crate::propagate!(
					Self::write_with_transaction(
						txn,
						&arg.subspace,
						writes,
						arg.partition_totals,
						arg.process_data_fragment_size,
						maybe_committed,
					)
					.await
				);
				outputs.push(output);
			}

			Ok(ControlFlow::Break(outputs))
		};
		transaction::run_with_options(&database, options, operation).await
	}

	/// Create the error for the writes of a transaction that failed. If a key or a value exceeded its size limit, then name the largest write, so that it is clear that indexing cannot proceed until a fix is rolled out.
	fn write_error(
		error: transaction::Error,
		writes: &[Arc<Vec<tangram_index::Write>>],
	) -> tg::Error {
		if !error.is_size_limit() {
			return match error {
				transaction::Error::FoundationDb(error) => {
					tg::error!(!error, "failed to apply the writes")
				},
				transaction::Error::Tangram(error) => error,
			};
		}
		let error = error.into_error();
		let largest = writes
			.iter()
			.flat_map(|writes| writes.iter())
			.filter_map(|write| {
				let size = tangram_serialize::to_vec(write).ok()?.len();
				Some((write, size))
			})
			.max_by_key(|(_, size)| *size);
		let Some((write, size)) = largest else {
			return tg::error!(
				!error,
				"the writes exceed the FoundationDB key or value size limit, so indexing cannot proceed until a fix is rolled out"
			);
		};
		let kind = write.kind();

		tg::error!(
			!error,
			%kind,
			%size,
			"a write exceeds the FoundationDB key or value size limit, so indexing cannot proceed until a fix is rolled out"
		)
	}
}
