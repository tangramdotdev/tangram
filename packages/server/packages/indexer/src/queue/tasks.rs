use {
	crate::{Indexer, IndexerState, queue},
	futures::{StreamExt as _, future},
	std::{ops::ControlFlow, sync::Mutex},
	tangram_client::prelude::*,
	tangram_server_core::indexer::EnqueueArg,
};

#[cfg(test)]
mod tests;

struct Assigned {
	items: Vec<(queue::Kind, u64, bytes::Bytes)>,
	written: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

/// A part of a request's writes of one kind, which is assigned one sequence.
struct Part {
	kind: queue::Kind,

	/// The serialized writes, which are written to the cache as the part's queue item.
	payload: Option<bytes::Bytes>,

	/// The typed writes, which are held in memory for the write task.
	writes: Option<queue::Writes>,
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

		// Assign the request's writes their sequences, and hand them to the write tasks in memory or write them to the cache.
		let request_size = self.server.config.indexer.enqueue.request_size;
		let result = Self::assign_writes_sequences(state, changed, arg, request_size).await;
		changed.notify_waiters();
		let (assignment, items) = match result {
			Ok(output) => output,
			Err(error) => {
				assigned.send(Err(error)).ok();
				return None;
			},
		};

		// Send the assignment, so that the request can be accepted.
		assigned.send(Ok(assignment)).ok();

		Some(Assigned { items, written })
	}

	async fn assign_writes_sequences(
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		arg: EnqueueArg,
		request_size: usize,
	) -> tg::Result<(queue::Assignment, Vec<(queue::Kind, u64, bytes::Bytes)>)> {
		// Decide whether the request's writes are held in memory, which they are as a whole or not at all.
		let kinds = [
			(!arg.archive.is_empty()).then_some(queue::Kind::Archive),
			(!arg.index.is_empty()).then_some(queue::Kind::Index),
		]
		.into_iter()
		.flatten()
		.collect::<Vec<_>>();
		let count = arg.archive.writes.len() + arg.index.writes.len();
		let (durable, room) = {
			let state = state.lock().unwrap();
			(state.queues.durable(), state.queues.has_room(&kinds, count))
		};

		// Create the parts. Held writes are typed. A durable queue writes every part to the cache and an in-memory queue writes the parts that overflow, each serialized and no larger than an enqueue request, so that a queue item is no larger than a request over NATS.
		let parts = if durable || !room {
			Self::serialized_parts(arg, request_size, room)?
		} else {
			Self::typed_parts(arg)
		};

		// Assign each part a sequence, and hold its writes in memory or record its queue item, so that the write task reads it from the cache once its write finishes.
		let mut sequences = Vec::new();
		let mut items = Vec::new();
		for part in parts {
			let Part {
				kind,
				payload,
				writes,
			} = part;
			let sequence = Self::allocate_sequence(state, changed, kind).await;
			let item = payload.is_some();
			{
				let mut state = state.lock().unwrap();
				if let Some(writes) = writes {
					state.queues.insert_held_writes(sequence, writes, item);
				} else {
					state.queues.insert_item(kind, sequence);
				}
			}
			sequences.push((kind, sequence));
			if let Some(payload) = payload {
				items.push((kind, sequence, payload));
			}
		}
		let assignment = queue::Assignment {
			overflowed: !room,
			sequences,
		};
		let output = (assignment, items);

		Ok(output)
	}

	fn typed_parts(arg: EnqueueArg) -> Vec<Part> {
		let EnqueueArg { archive, index } = arg;
		let archive = (!archive.is_empty()).then_some(queue::Writes::Archive(archive));
		let index = (!index.is_empty()).then_some(queue::Writes::Index(index));
		archive
			.into_iter()
			.chain(index)
			.map(|writes| Part {
				kind: writes.kind(),
				payload: None,
				writes: Some(writes),
			})
			.collect()
	}

	fn serialized_parts(arg: EnqueueArg, request_size: usize, room: bool) -> tg::Result<Vec<Part>> {
		let args = crate::enqueue::split(arg, request_size)?;
		let mut parts = Vec::new();
		for arg in args {
			let EnqueueArg { archive, index } = arg;
			let archive = (!archive.is_empty()).then_some(queue::Writes::Archive(archive));
			let index = (!index.is_empty()).then_some(queue::Writes::Index(index));
			for writes in archive.into_iter().chain(index) {
				let payload = match &writes {
					queue::Writes::Archive(arg) => arg.serialize()?,
					queue::Writes::Index(arg) => arg.serialize()?,
				};
				let kind = writes.kind();
				let payload = Some(bytes::Bytes::from(payload));
				let writes = room.then_some(writes);
				let part = Part {
					kind,
					payload,
					writes,
				};
				parts.push(part);
			}
		}

		Ok(parts)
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
		let Assigned { items, written } = assigned;

		// Respond at once when there are no queue items to write, which is the case for an in-memory queue whose writes are held.
		if items.is_empty() {
			written.send(Ok(())).ok();
			return;
		}

		// Write each part as its own queue item.
		tangram_server_core::checkpoint!(self.server, "indexer.queue.write").await;
		let results = future::join_all(
			items
				.iter()
				.map(|(kind, sequence, payload)| self.put_queue_item(*kind, *sequence, payload)),
		)
		.await;

		// Finish the queue item writes.
		let mut state = state.lock().unwrap();
		for (kind, sequence, _) in &items {
			state.queues.finish_queue_item_write(*kind, *sequence);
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
