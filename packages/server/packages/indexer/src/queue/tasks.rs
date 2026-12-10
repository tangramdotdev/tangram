use {
	crate::{Indexer, IndexerState, queue},
	futures::{StreamExt as _, future},
	std::{ops::ControlFlow, sync::Mutex},
	tangram_client::prelude::*,
	tangram_server_core::indexer::EnqueueArg,
};

#[cfg(test)]
mod tests;

type AssignOutput = (
	Vec<(queue::Kind, u64)>,
	Vec<(queue::Kind, u64, bytes::Bytes)>,
);

struct Assigned {
	entries: Vec<(queue::Kind, u64, bytes::Bytes)>,
	written: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

impl Indexer {
	pub(crate) async fn queue_task(
		&self,
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		receiver: queue::Receiver,
	) -> tg::Result<()> {
		// Assign sequences in the order the requests arrive, and write the assigned requests' queue items concurrently, which stops reading the channel while the queue item writes are at the concurrency.
		let concurrency = self.server.config.indexer.queue.concurrency;
		tokio_stream::wrappers::ReceiverStream::new(receiver)
			.filter_map(|request| self.assign_sequences(state, changed, request))
			.for_each_concurrent(concurrency, |assigned| {
				self.write_queue_items(state, changed, assigned)
			})
			.await;

		Ok(())
	}

	async fn assign_sequences(
		&self,
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		request: queue::Request,
	) -> Option<Assigned> {
		let queue::Request {
			arg,
			assigned,
			written,
		} = request;

		// Assign each entry's sequence and record the entry, so that it can be processed before its queue item write finishes. A durable queue records serialized entries, which it writes to the cache, and an in-memory queue records the typed writes.
		let durable = state.lock().unwrap().queues.durable();
		let result = if durable {
			self.assign_serialized_sequences(state, changed, arg).await
		} else {
			Self::assign_writes_sequences(state, changed, arg).await
		};
		changed.notify_waiters();
		let (sequences, entries) = match result {
			Ok(output) => output,
			Err(error) => {
				assigned.send(Err(error)).ok();
				return None;
			},
		};

		// Send the assigned sequences, so that the request can be accepted once they are processed.
		assigned.send(Ok(sequences)).ok();

		Some(Assigned { entries, written })
	}

	async fn assign_serialized_sequences(
		&self,
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		arg: EnqueueArg,
	) -> tg::Result<AssignOutput> {
		// Split the writes into entries no larger than an enqueue request, and encode each entry to write it as a queue item, so that a queue item is no larger than a request over NATS.
		let args = crate::enqueue::split(arg, self.server.config.indexer.enqueue.request_size)?;
		let mut sequences = Vec::new();
		let mut entries = Vec::new();
		for arg in args {
			let EnqueueArg { archive, index } = arg;
			let archive = (!archive.is_empty())
				.then(|| archive.serialize())
				.transpose()?;
			let index = (!index.is_empty()).then(|| index.serialize()).transpose()?;
			let payloads = [(queue::Kind::Archive, archive), (queue::Kind::Index, index)];
			for (kind, payload) in payloads {
				let Some(payload) = payload else {
					continue;
				};
				let payload = bytes::Bytes::from(payload);
				let sequence = Self::allocate_sequence(state, changed, kind).await;
				state.lock().unwrap().queues.insert_serialized_entry(
					kind,
					sequence,
					payload.clone(),
				);
				sequences.push((kind, sequence));
				entries.push((kind, sequence, payload));
			}
		}
		let output = (sequences, entries);

		Ok(output)
	}

	async fn assign_writes_sequences(
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		arg: EnqueueArg,
	) -> tg::Result<AssignOutput> {
		// Move the typed writes into the entries.
		let EnqueueArg { archive, index } = arg;
		let archive = (!archive.is_empty()).then_some(queue::Writes::Archive(archive));
		let index = (!index.is_empty()).then_some(queue::Writes::Index(index));
		let writes = archive.into_iter().chain(index).collect::<Vec<_>>();
		let mut sequences = Vec::new();
		for writes in writes {
			let kind = writes.kind();
			let sequence = Self::allocate_sequence(state, changed, kind).await;
			state
				.lock()
				.unwrap()
				.queues
				.insert_writes_entry(sequence, writes);
			sequences.push((kind, sequence));
		}
		let output = (sequences, Vec::new());

		Ok(output)
	}

	async fn allocate_sequence(
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		kind: queue::Kind,
	) -> u64 {
		loop {
			let notified = changed.notified();
			let sequence = state.lock().unwrap().queues.try_allocate_sequence(kind);
			if let Some(sequence) = sequence {
				changed.notify_waiters();
				return sequence;
			}
			notified.await;
		}
	}

	async fn write_queue_items(
		&self,
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		assigned: Assigned,
	) {
		let Assigned { entries, written } = assigned;

		// Respond at once when there are no queue items to write, which is always the case for an in-memory queue.
		if entries.is_empty() {
			written.send(Ok(())).ok();
			return;
		}

		// Write each entry as its own queue item.
		tangram_server_core::checkpoint!(self.server, "indexer.queue.write").await;
		let results = future::join_all(
			entries
				.iter()
				.map(|(kind, sequence, payload)| self.put_queue_item(*kind, *sequence, payload)),
		)
		.await;

		// Finish the queue item writes.
		let mut state = state.lock().unwrap();
		for ((kind, sequence, _), result) in entries.iter().zip(&results) {
			state
				.queues
				.finish_queue_item_write(*kind, *sequence, result.is_ok());
		}
		drop(state);
		changed.notify_waiters();

		// Respond.
		let result = results.into_iter().collect::<tg::Result<()>>();
		written.send(result).ok();
	}

	pub(crate) async fn sequence_reservations_task(
		&self,
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		kind: queue::Kind,
	) -> tg::Result<()> {
		loop {
			let notified = changed.notified();
			let reservation = {
				let mut state = state.lock().unwrap();
				if state.available || state.enqueues > 0 {
					state.queues.start_reservation(self, kind)?
				} else {
					None
				}
			};
			if let Some(reservation) = reservation {
				self.persist_reservation_with_retry(reservation).await?;
				state.lock().unwrap().queues.finish_reservation(reservation);
				changed.notify_waiters();
			} else {
				notified.await;
			}
		}
	}

	pub(crate) async fn queue_checkpoints_task(
		&self,
		state: &Mutex<IndexerState>,
		mut checkpoints: tokio::sync::mpsc::UnboundedReceiver<
			tokio::sync::oneshot::Sender<tg::Result<()>>,
		>,
	) -> tg::Result<()> {
		let mut interval =
			tokio::time::interval(self.server.config.object.queue_checkpoint_interval);
		interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		let mut periodic = true;
		loop {
			let sender = tokio::select! {
				sender = checkpoints.recv() => {
					periodic = false;
					Some(sender.ok_or_else(|| tg::error!("the queue checkpoint request channel closed"))?)
				},
				_ = interval.tick(), if periodic => None,
			};
			let result = self.checkpoint_queues(state).await;
			if let Some(sender) = sender {
				sender.send(result).ok();
			} else if let Err(error) = result {
				tracing::error!(error = %error.trace(), "failed to checkpoint the queues");
			}
		}
	}

	pub(crate) async fn checkpoint_queues(&self, state: &Mutex<IndexerState>) -> tg::Result<()> {
		let (archive, index) = state.lock().unwrap().queues.read_sequences();
		self.checkpoint_read_sequences(archive, index).await?;
		Ok(())
	}

	pub(crate) async fn checkpoint_queues_with_retry(
		&self,
		checkpoints: &queue::CheckpointSender,
	) -> tg::Result<()> {
		tangram_futures::retry(&self.retry_options(), || async {
			let (sender, receiver) = tokio::sync::oneshot::channel();
			let result = match checkpoints.send(sender) {
				Ok(()) => receiver
					.await
					.map_err(|_| tg::error!("the queue checkpoint task stopped"))?,
				Err(_) => Err(tg::error!("the queue checkpoint task stopped")),
			};
			match result {
				Ok(()) => Ok(ControlFlow::Break(())),
				Err(error) => {
					tracing::error!(error = %error.trace(), "failed to checkpoint the queues");

					Ok(ControlFlow::Continue(error))
				},
			}
		})
		.await?;

		Ok(())
	}
}
