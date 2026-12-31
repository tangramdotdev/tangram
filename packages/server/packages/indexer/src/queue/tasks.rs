use {
	crate::{
		Indexer, IndexerState,
		queue::{self, Queue, Queues},
	},
	futures::{StreamExt as _, future},
	std::{ops::ControlFlow, sync::Mutex},
	tangram_client::prelude::*,
	tangram_server_core::indexer::EnqueueArg,
};

#[cfg(test)]
mod tests;

struct Assigned {
	items: Vec<(u64, bytes::Bytes)>,
	written: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

/// A part of a request's writes, which is assigned one sequence.
struct Part {
	/// The serialized writes, which are written to the cache as the part's queue item.
	payload: Option<bytes::Bytes>,

	/// The typed writes, which are put in the queue's memory for the write task.
	writes: Option<queue::Writes>,
}

impl Indexer {
	pub(crate) async fn queue_task(
		&self,
		queue: &Queue,
		receiver: queue::Receiver,
	) -> tg::Result<()> {
		// Assign sequences in the order the requests arrive, and write the assigned requests' queue items concurrently, which stops reading the channel while the queue item writes are at the concurrency.
		let concurrency = queue.options.concurrency;
		tokio_stream::wrappers::ReceiverStream::new(receiver)
			.filter_map(|request| self.assign_sequences(queue, request))
			.for_each_concurrent(concurrency, |assigned| {
				self.write_queue_items(queue, assigned)
			})
			.await;

		Ok(())
	}

	async fn assign_sequences(&self, queue: &Queue, request: queue::Request) -> Option<Assigned> {
		let queue::Request {
			assigned,
			writes,
			written,
		} = request;

		// Assign the request's writes their sequences, and put them in the queue's memory or write them to the cache.
		let request_size = self.server.config.indexer.enqueue.request_size;
		let result = Self::assign_writes_sequences(queue, writes, request_size).await;
		queue.changed.notify_waiters();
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
		queue: &Queue,
		writes: queue::Writes,
		request_size: usize,
	) -> tg::Result<(queue::Assignment, Vec<(u64, bytes::Bytes)>)> {
		// Decide whether the request's writes are put in memory, which they are as a whole or not at all.
		let room = queue.state.lock().unwrap().has_room(writes.len());

		// Create the parts. Writes in memory are typed. A durable queue writes every part to the cache and a queue that is not durable writes the parts that overflow, each serialized and no larger than an enqueue request, so that a queue item is no larger than a request over NATS.
		let parts = if queue.options.durable || !room {
			serialized_parts(writes, request_size, room)?
		} else {
			let part = Part {
				payload: None,
				writes: Some(writes),
			};
			vec![part]
		};

		// Assign each part a sequence, and put its writes in memory or record its queue item, so that the write task reads it from the cache once its write finishes.
		let mut sequences = Vec::new();
		let mut items = Vec::new();
		for part in parts {
			let Part { payload, writes } = part;
			let sequence = Self::allocate_sequence(queue).await;
			let item = payload.is_some();
			{
				let mut state = queue.state.lock().unwrap();
				if let Some(writes) = writes {
					state.insert_memory_writes(sequence, writes, item);
				} else {
					state.insert_item(sequence);
				}
			}
			sequences.push(sequence);
			if let Some(payload) = payload {
				items.push((sequence, payload));
			}
		}
		let assignment = queue::Assignment {
			overflowed: !room,
			sequences,
		};
		let output = (assignment, items);

		Ok(output)
	}

	async fn allocate_sequence(queue: &Queue) -> u64 {
		loop {
			let notified = queue.changed.notified();
			let sequence = queue.state.lock().unwrap().try_allocate_sequence();
			if let Some(sequence) = sequence {
				queue.changed.notify_waiters();
				return sequence;
			}
			notified.await;
		}
	}

	async fn write_queue_items(&self, queue: &Queue, assigned: Assigned) {
		let Assigned { items, written } = assigned;

		// Respond at once when there are no queue items to write, which is the case for a queue that is not durable whose writes are in memory.
		if items.is_empty() {
			written.send(Ok(())).ok();
			return;
		}

		// Write each part as its own queue item.
		match queue.kind {
			queue::Kind::Archive => {
				tangram_server_core::checkpoint!(self.server, "indexer.archive_queue.write").await;
			},
			queue::Kind::Priority => {
				tangram_server_core::checkpoint!(self.server, "indexer.priority_queue.write").await;
			},
			queue::Kind::Index => {
				tangram_server_core::checkpoint!(self.server, "indexer.index_queue.write").await;
			},
		}
		let results = future::join_all(
			items
				.iter()
				.map(|(sequence, payload)| self.put_queue_item(queue.kind, *sequence, payload)),
		)
		.await;

		// Finish the queue item writes.
		let mut state = queue.state.lock().unwrap();
		for (sequence, _) in &items {
			state.finish_queue_item_write(*sequence);
		}
		drop(state);
		queue.changed.notify_waiters();

		// Respond.
		let result = results.into_iter().collect::<tg::Result<()>>();
		written.send(result).ok();
	}

	pub(crate) async fn sequence_reservations_task(
		&self,
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		queue: &Queue,
	) -> tg::Result<()> {
		loop {
			let notified = changed.notified();
			let queue_notified = queue.changed.notified();
			let active = {
				let state = state.lock().unwrap();
				state.available || state.enqueues > 0
			};
			let reservation = if active {
				queue
					.state
					.lock()
					.unwrap()
					.start_reservation(queue.kind, queue.options.sequence_reservation_size)?
			} else {
				None
			};
			if let Some(reservation) = reservation {
				self.persist_reservation_with_retry(reservation).await?;
				queue.state.lock().unwrap().finish_reservation(reservation);
				queue.changed.notify_waiters();
			} else {
				tokio::select! {
					() = notified => {},
					() = queue_notified => {},
				}
			}
		}
	}

	pub(crate) async fn queue_checkpoints_task(
		&self,
		queues: &Queues,
		mut checkpoints: tokio::sync::mpsc::UnboundedReceiver<
			tokio::sync::oneshot::Sender<tg::Result<()>>,
		>,
	) -> tg::Result<()> {
		let mut interval =
			tokio::time::interval(self.server.config.indexer.queue_checkpoint_interval);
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
			let result = self.checkpoint_queues(queues).await;
			if let Some(sender) = sender {
				sender.send(result).ok();
			} else if let Err(error) = result {
				tracing::error!(error = %error.trace(), "failed to checkpoint the queues");
			}
		}
	}

	/// Checkpoint the read sequence of each durable queue, reading each queue's read sequence under its own lock.
	pub(crate) async fn checkpoint_queues(&self, queues: &Queues) -> tg::Result<()> {
		for queue in [&queues.archive, &queues.index, &queues.priority] {
			if !queue.options.durable {
				continue;
			}
			let sequence = queue.state.lock().unwrap().read_sequence();
			self.checkpoint_read_sequence(queue.kind, sequence).await?;
		}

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

/// Split a request's writes into parts whose encoded writes fit in the request size, each serialized as a queue item, and keep the typed writes of each part when the writes are put in memory.
fn serialized_parts(
	writes: queue::Writes,
	request_size: usize,
	room: bool,
) -> tg::Result<Vec<Part>> {
	let arg = match writes {
		queue::Writes::Archive(archive) => EnqueueArg {
			archive,
			index: tangram_index::write::Arg::default(),
		},
		queue::Writes::Index(index) => EnqueueArg {
			archive: tangram_server_core::archive::write::Arg::default(),
			index,
		},
	};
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
			let payload = Some(bytes::Bytes::from(payload));
			let writes = room.then_some(writes);
			let part = Part { payload, writes };
			parts.push(part);
		}
	}

	Ok(parts)
}
