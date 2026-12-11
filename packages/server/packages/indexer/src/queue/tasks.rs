use {
	crate::{Indexer, IndexerState, queue, request},
	futures::{StreamExt as _, future},
	std::{ops::ControlFlow, sync::Mutex},
	tangram_client::prelude::*,
};

#[cfg(test)]
mod tests;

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
			.then(|request| Self::assign_sequences(state, changed, request))
			.for_each_concurrent(concurrency, |assigned| {
				self.write_queue_items(state, changed, assigned)
			})
			.await;

		Ok(())
	}

	async fn assign_sequences(
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		request: queue::Request,
	) -> Assigned {
		let queue::Request {
			arg,
			assigned,
			written,
		} = request;
		let request::EnqueueRequestArg { archive, index } = arg;
		let mut entries = Vec::with_capacity(2);
		let payloads = [(queue::Kind::Archive, archive), (queue::Kind::Index, index)];
		for (kind, payload) in payloads {
			let Some(payload) = payload else {
				continue;
			};

			// Assign the sequence and record the entry, so that it can be processed before its queue item write finishes.
			let sequence = Self::allocate_sequence(state, changed, kind).await;
			state
				.lock()
				.unwrap()
				.queues
				.insert_entry(kind, sequence, payload.clone());
			entries.push((kind, sequence, payload));
		}
		changed.notify_waiters();

		// Send the assigned sequences, so that the request can be accepted once they are processed.
		let sequences = entries
			.iter()
			.map(|(kind, sequence, _)| (*kind, *sequence))
			.collect();
		assigned.send(sequences).ok();

		Assigned { entries, written }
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
		tangram_server_core::checkpoint!(self.server, "indexer.queue.write").await;

		// Write each entry as its own queue item.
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
