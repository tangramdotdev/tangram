use {
	super::{
		Db, Index, Request,
		request::{Clean, GetUsage, Priority, Sender},
	},
	crossbeam_channel as crossbeam, foundationdb_tuple as fdbt, heed as lmdb,
	std::collections::VecDeque,
	tangram_client::prelude::*,
};

pub(super) type RequestReceiver = crossbeam::Receiver<Request>;
pub(super) type RequestSender = crossbeam::Sender<Request>;

type Write = (
	tangram_index::write::Arg,
	Sender<tg::Result<Vec<tangram_index::write::Output>>>,
);

#[derive(Clone, Copy)]
pub(super) struct Arg<'a> {
	pub db: &'a Db,
	pub env: &'a lmdb::Env,
	pub max_process_depth: Option<u64>,
	pub object_permission_time_to_touch: std::time::Duration,
	pub process_data_fragment_size: usize,
	pub process_permission_time_to_touch: std::time::Duration,
	pub receiver_high: &'a RequestReceiver,
	pub receiver_low: &'a RequestReceiver,
	pub receiver_medium: &'a RequestReceiver,
	pub subspace: &'a fdbt::Subspace,

	/// The estimated bytes of the keys and values that a transaction sets, at which the writer task stops taking writes.
	pub transaction_size: usize,

	pub usage_partition_total: u64,
}

/// The requests that wait for the writer task, by priority.
#[derive(Default)]
struct Queues {
	high: VecDeque<Request>,
	low: VecDeque<Request>,
	medium: VecDeque<Request>,
}

impl Index {
	/// Run the requests in priority order in the only write transaction, until the requests end. Writes share a transaction up to the transaction size, and every other request runs alone in its own transaction.
	pub(super) fn writer_task(arg: Arg<'_>) {
		let mut queues = Queues::default();
		loop {
			// Take the requests that wait, and if there are none, block until one arrives.
			Self::drain_receivers(&arg, &mut queues);
			if queues.is_empty() {
				crossbeam::select! {
					recv(arg.receiver_high) -> result => queues.high.extend(result),
					recv(arg.receiver_medium) -> result => queues.medium.extend(result),
					recv(arg.receiver_low) -> result => queues.low.extend(result),
				}
				Self::drain_receivers(&arg, &mut queues);
			}

			// Take the next request, or stop if the requests ended.
			let Some(request) = queues.pop() else {
				break;
			};

			// Run the request.
			match request {
				Request::Clean(clean, sender) => {
					let result = Self::run_clean(&arg, &clean);
					sender.send(result).ok();
				},
				Request::GetUsage(get, sender) => {
					let GetUsage {
						account,
						delta_time_to_live,
						now,
						period,
					} = get;
					let result = Self::run_transaction(arg.env, |transaction| {
						Self::get_usage_with_transaction(
							arg.db,
							arg.subspace,
							transaction,
							&account,
							period,
							now,
							delta_time_to_live,
							arg.usage_partition_total,
						)
					});
					sender.send(result).ok();
				},
				Request::Update(update, sender) => {
					let result = Self::run_transaction(arg.env, |transaction| {
						Self::run_update(&arg, transaction, &update)
					});
					sender.send(result).ok();
				},
				Request::Write(write, sender) => {
					let writes = queues.take_writes((write, sender), arg.transaction_size);
					Self::run_writes(&arg, writes);
				},
			}
		}
	}

	/// Send a request to the writer task and wait for its output.
	pub(super) async fn send_writer_request<T>(
		&self,
		request: impl FnOnce(Sender<T>) -> Request,
	) -> tg::Result<T> {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let request = request(sender);
		let sender = match request.priority() {
			Priority::High => &self.writer_sender_high,
			Priority::Low => &self.writer_sender_low,
			Priority::Medium => &self.writer_sender_medium,
		};
		let Some(sender) = sender else {
			return Err(tg::error!("the writer is unavailable"));
		};
		sender
			.send(request)
			.map_err(|_| tg::error!("failed to send the request to the writer"))?;
		let output = receiver
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the writer's response"))??;

		Ok(output)
	}

	/// Move the requests that wait in the channels to the queues.
	fn drain_receivers(arg: &Arg<'_>, queues: &mut Queues) {
		queues.high.extend(arg.receiver_high.try_iter());
		queues.medium.extend(arg.receiver_medium.try_iter());
		queues.low.extend(arg.receiver_low.try_iter());
	}

	/// Apply the writes of each call in one transaction, and send each call its output. If one call fails, the transaction is aborted and every call fails.
	fn run_writes(arg: &Arg<'_>, writes: Vec<Write>) {
		let result = Self::run_transaction(arg.env, |transaction| {
			writes
				.iter()
				.map(|(write, _)| {
					Self::write_with_transaction(
						arg.db,
						arg.subspace,
						transaction,
						write,
						arg.process_data_fragment_size,
						arg.usage_partition_total,
					)
				})
				.collect::<tg::Result<Vec<_>>>()
		});
		match result {
			Ok(outputs) => {
				for ((_, sender), output) in std::iter::zip(writes, outputs) {
					sender.send(Ok(output)).ok();
				}
			},
			Err(error) => {
				for (_, sender) in writes {
					sender.send(Err(error.clone())).ok();
				}
			},
		}
	}

	/// Run a clean in one transaction, and then expire the usage in another.
	fn run_clean(arg: &Arg<'_>, clean: &Clean) -> tg::Result<tangram_index::clean::Output> {
		// Clean.
		let mut output = Self::run_transaction(arg.env, |transaction| {
			let arg = crate::clean::TransactionArg {
				batch_size: clean.batch_size,
				db: arg.db,
				max_object_touched_at: clean.max_object_touched_at,
				max_process_touched_at: clean.max_process_touched_at,
				max_sandbox_touched_at: clean.max_sandbox_touched_at,
				now: clean.now,
				subspace: arg.subspace,
				time_to_touch: clean.time_to_touch,
				transaction,
				usage_partition_total: arg.usage_partition_total,
			};
			Self::clean_with_transaction(arg)
		})?;

		// Expire the usage.
		if let Some(usage) = &clean.usage {
			let expire =
				tangram_index::usage::expire::Arg::with_clean(clean.batch_size, clean.now, usage)?;
			let expired = Self::run_transaction(arg.env, |transaction| {
				Self::expire_usage_with_transaction(
					arg.db,
					arg.subspace,
					transaction,
					&expire,
					arg.usage_partition_total,
				)
			})?;
			output.done &= expired.done;
			output.usage = expired.deleted;
		}

		Ok(output)
	}

	fn run_update(
		arg: &Arg<'_>,
		transaction: &mut lmdb::RwTxn<'_>,
		update: &tangram_index::update::Arg,
	) -> tg::Result<tangram_index::update::Output> {
		if update.kind == tangram_index::update::Kind::UsageAggregation {
			return Self::aggregate_usage_with_transaction(
				arg.db,
				arg.subspace,
				transaction,
				update,
			);
		}
		Self::update_with_transaction(
			arg.db,
			arg.subspace,
			transaction,
			update.batch_size,
			update.kind,
			arg.max_process_depth,
			arg.object_permission_time_to_touch,
			arg.process_permission_time_to_touch,
			arg.usage_partition_total,
		)
	}

	/// Run an operation in a write transaction, and commit it if the operation succeeds.
	fn run_transaction<T>(
		env: &lmdb::Env,
		operation: impl FnOnce(&mut lmdb::RwTxn<'_>) -> tg::Result<T>,
	) -> tg::Result<T> {
		let mut transaction = env
			.write_txn()
			.map_err(|error| tg::error!(!error, "failed to begin a transaction"))?;
		let output = operation(&mut transaction)?;
		transaction
			.commit()
			.map_err(|error| tg::error!(!error, "failed to commit the transaction"))?;

		Ok(output)
	}
}

impl Queues {
	fn is_empty(&self) -> bool {
		self.high.is_empty() && self.medium.is_empty() && self.low.is_empty()
	}

	/// Take the next request in priority order.
	fn pop(&mut self) -> Option<Request> {
		self.high
			.pop_front()
			.or_else(|| self.medium.pop_front())
			.or_else(|| self.low.pop_front())
	}

	/// Take the writes that follow a write in priority order, until their estimated size reaches the transaction size or a queue's next request is not a write.
	fn take_writes(&mut self, write: Write, transaction_size: usize) -> Vec<Write> {
		let mut size = crate::write::size::arg(&write.0);
		let mut writes = vec![write];
		for queue in [&mut self.high, &mut self.medium, &mut self.low] {
			while size < transaction_size && matches!(queue.front(), Some(Request::Write(..))) {
				let Some(Request::Write(write, sender)) = queue.pop_front() else {
					unreachable!();
				};
				size += crate::write::size::arg(&write);
				writes.push((write, sender));
			}
		}

		writes
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn write() -> Write {
		let arg = tangram_index::sync::put::Arg {
			expires_at: 0,
			id: tg::sync::Id::new(),
		};
		let write = tangram_index::Write::PutSync(Box::new(arg));
		let arg = tangram_index::write::Arg {
			writes: vec![write],
		};
		let (sender, _) = tokio::sync::oneshot::channel();
		(arg, sender)
	}

	fn request() -> Request {
		let (arg, sender) = write();
		Request::Write(arg, sender)
	}

	#[test]
	fn writes_share_a_transaction_up_to_the_transaction_size() {
		let mut queues = Queues::default();
		queues.medium.extend([request(), request(), request()]);
		let size = crate::write::size::arg(&write().0);
		let writes = queues.take_writes(write(), 2 * size);
		assert_eq!(writes.len(), 2);
		assert_eq!(queues.medium.len(), 2);
	}

	#[test]
	fn writes_are_not_taken_past_another_request() {
		let mut queues = Queues::default();
		let update = tangram_index::update::Arg {
			batch_size: 1,
			delta_time_to_live: std::time::Duration::ZERO,
			kind: tangram_index::update::Kind::Permission,
			now: jiff::Timestamp::UNIX_EPOCH,
			partition_end: 1,
			partition_start: 0,
		};
		let (sender, _) = tokio::sync::oneshot::channel();
		queues.high.extend([request()]);
		queues
			.low
			.extend([request(), Request::Update(update, sender), request()]);
		let writes = queues.take_writes(write(), usize::MAX);
		assert_eq!(writes.len(), 3);
		assert!(matches!(queues.pop(), Some(Request::Update(..))));
	}
}
