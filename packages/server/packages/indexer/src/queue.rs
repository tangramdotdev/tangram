use {
	super::Indexer,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
	},
	tangram_client::prelude::*,
	tangram_server_core::indexer::EnqueueArg,
};

mod tasks;
#[cfg(test)]
mod tests;

pub(super) type CheckpointSender =
	tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<tg::Result<()>>>;

pub(crate) type Receiver = tokio::sync::mpsc::Receiver<Request>;

pub(crate) type Sender = tokio::sync::mpsc::Sender<Request>;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Kind {
	Archive,
	Index,
}

#[derive(Clone, Copy)]
pub(super) struct SequenceReservation {
	pub(super) end: u64,
	pub(super) kind: Kind,
}

/// A request to the queue task to assign sequences to an enqueue's writes and queue them.
pub(crate) struct Request {
	pub arg: EnqueueArg,
	pub assigned: tokio::sync::oneshot::Sender<tg::Result<Assignment>>,
	pub written: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

/// The sequences that the queue task assigned to a request's writes.
pub(crate) struct Assignment {
	/// Whether the writes overflowed to the cache's queues, which then hold their only copy.
	pub overflowed: bool,

	pub sequences: Vec<(Kind, u64)>,
}

pub(super) struct Queues {
	archive: Queue,

	// The maximum number of writes to hold in memory for the write tasks.
	capacity: usize,

	// Whether every request's writes are written to the cache's queues, which a durable indexer reads from when it restarts, or only the writes that overflow.
	durable: bool,

	// The number of writes held in memory, summed over both queues.
	held: usize,

	index: Queue,
}

/// The writes of a sequence that a write task processes.
pub(super) struct Work {
	/// Whether the writes have a queue item in the cache, which is deleted once they are processed.
	pub(super) item: bool,

	pub(super) payload: Payload,

	pub(super) sequence: u64,
}

/// The payload of a sequence's writes.
pub(super) enum Payload {
	/// The serialized writes of a queue item read from the cache.
	Serialized(bytes::Bytes),

	/// The typed writes handed to the write task in memory.
	Writes(Writes),
}

/// The typed writes of a sequence of a queue.
#[derive(Clone, Debug)]
pub(super) enum Writes {
	Archive(tangram_server_core::archive::write::Arg),
	Index(tangram_index::write::Arg),
}

/// The next writes of a queue for its write task.
pub(super) enum Next {
	/// The writes of the next sequence, which are held in memory.
	Held(Work),

	/// A range of sequences with an exclusive end whose writes are only in the cache's queue, which the write task reads.
	Items { end: u64, start: u64 },
}

struct Queue {
	// The completed ranges have exclusive ends and are disjoint and nonadjacent.
	completed: BTreeMap<u64, u64>,

	// The writes held in memory that have not been popped, keyed by sequence, which all follow the sequences whose writes are only in the cache.
	held: BTreeMap<u64, Writes>,

	// The sequences whose queue item writes to the cache have not finished.
	item_writes: BTreeSet<u64>,

	// The end of the sequences whose writes are only in the cache. The queue is overflowing while the pop sequence is before it.
	item_sequence_end: u64,

	// The next sequence to give to the write task.
	pop_sequence: u64,

	// The sequences whose writes were processed and have not completed, because their queue item writes to the cache have not finished.
	processed: BTreeSet<u64>,

	read_sequence: u64,

	// The end of the sequences that a durable queue restored from the index when it started, whose queue items may have been deleted after they were processed.
	recovered_sequence_end: u64,

	reservation_pending: bool,

	reserved_sequence_end: u64,

	write_sequence: u64,
}

impl Queues {
	/// Create queues that are not durable, which hand their writes to the write tasks in memory, and write only the writes that overflow to the cache, without sequence reservations.
	#[must_use]
	pub fn new(capacity: usize) -> Self {
		Self {
			archive: Queue::new(0, 0),
			capacity,
			durable: false,
			held: 0,
			index: Queue::new(0, 0),
		}
	}

	/// Create durable queues, starting at the indexer's persisted sequences, whose unprocessed writes the write tasks read from the cache.
	#[must_use]
	pub fn with_indexer(indexer: &tangram_index::indexer::Indexer, capacity: usize) -> Self {
		let archive = Queue::new(
			indexer.archive_read_sequence,
			indexer.archive_write_sequence,
		);
		let index = Queue::new(indexer.index_read_sequence, indexer.index_write_sequence);
		Self {
			archive,
			capacity,
			durable: true,
			held: 0,
			index,
		}
	}

	/// Create empty durable queues.
	#[cfg(test)]
	#[must_use]
	pub fn with_capacity(capacity: usize) -> Self {
		Self {
			archive: Queue::new(0, 0),
			capacity,
			durable: true,
			held: 0,
			index: Queue::new(0, 0),
		}
	}

	pub async fn reserve_initial_sequences(&mut self, indexer: &Indexer) -> tg::Result<()> {
		for kind in [Kind::Archive, Kind::Index] {
			let reservation = self
				.start_reservation(indexer, kind)?
				.ok_or_else(|| tg::error!("failed to prepare a queue reservation"))?;
			indexer.persist_reservation(reservation).await?;
			self.finish_reservation(reservation);
		}

		Ok(())
	}

	/// Get whether a request's writes can be held in memory: no queue of their kinds is overflowing, and the writes fit within the capacity, or nothing else is held, so that a request larger than the capacity is held alone.
	#[must_use]
	pub fn has_room(&self, kinds: &[Kind], count: usize) -> bool {
		let overflowing = kinds.iter().any(|kind| self.queue(*kind).overflowing());
		!overflowing && (self.held == 0 || self.held.saturating_add(count) <= self.capacity)
	}

	#[must_use]
	pub fn try_allocate_sequence(&mut self, kind: Kind) -> Option<u64> {
		// Allocate a durable sequence only within the reservation.
		let durable = self.durable;
		let queue = self.queue_mut(kind);
		if durable && queue.write_sequence == queue.reserved_sequence_end {
			return None;
		}
		let sequence = queue.write_sequence;
		queue.write_sequence += 1;

		Some(sequence)
	}

	/// Hold a sequence's writes in memory for the write task, and record the pending write of its queue item if it has one.
	pub fn insert_held_writes(&mut self, sequence: u64, writes: Writes, item: bool) {
		let kind = writes.kind();
		self.held += writes.len();
		let queue = self.queue_mut(kind);
		if item {
			queue.item_writes.insert(sequence);
		}
		queue.held.insert(sequence, writes);
	}

	/// Record a sequence whose writes are only in its queue item, whose write is pending, so that the write task reads it from the cache once the write finishes.
	pub fn insert_item(&mut self, kind: Kind, sequence: u64) {
		let queue = self.queue_mut(kind);
		queue.item_writes.insert(sequence);
		queue.item_sequence_end = queue.item_sequence_end.max(sequence + 1);
	}

	pub fn finish_queue_item_write(&mut self, kind: Kind, sequence: u64) {
		self.queue_mut(kind).item_writes.remove(&sequence);
	}

	#[must_use]
	pub fn queue_item_write_finished(&self, kind: Kind, sequence: u64) -> bool {
		!self.queue(kind).item_writes.contains(&sequence)
	}

	#[must_use]
	pub fn durable(&self) -> bool {
		self.durable
	}

	/// Get the next writes of a queue in sequence order: the held writes of the next sequence, or a range of sequences to read from the cache that ends before the first queue item whose write has not finished.
	pub fn pop_writes(&mut self, kind: Kind, batch_size: u64) -> Option<Next> {
		let durable = self.durable;
		let queue = self.queue_mut(kind);

		// Take the held writes of the next sequence.
		if let Some(entry) = queue.held.first_entry()
			&& *entry.key() == queue.pop_sequence
		{
			let (sequence, writes) = entry.remove_entry();
			queue.pop_sequence += 1;
			self.held -= writes.len();
			let work = Work {
				item: durable,
				payload: Payload::Writes(writes),
				sequence,
			};
			return Some(Next::Held(work));
		}

		// Give a range of the sequences whose writes are only in the cache, up to the first pending queue item write.
		if !queue.overflowing() {
			return None;
		}
		let start = queue.pop_sequence;
		let end = queue
			.item_sequence_end
			.min(start.saturating_add(batch_size));
		let end = queue
			.item_writes
			.range(start..end)
			.next()
			.copied()
			.unwrap_or(end);
		if end == start {
			return None;
		}
		queue.pop_sequence = end;

		Some(Next::Items { end, start })
	}

	/// Complete the sequences of a range read from the cache whose queue items are absent, and get the ones that were not restored when the queue started, whose absence is unexpected.
	pub fn complete_absent_items(
		&mut self,
		kind: Kind,
		start: u64,
		end: u64,
		present: &BTreeSet<u64>,
	) -> Vec<u64> {
		let queue = self.queue_mut(kind);
		let mut unexpected = Vec::new();
		for sequence in start..end {
			if present.contains(&sequence) {
				continue;
			}
			if sequence >= queue.recovered_sequence_end {
				unexpected.push(sequence);
			}
			queue.complete(sequence);
		}
		unexpected
	}

	pub fn start_reservation(
		&mut self,
		indexer: &Indexer,
		kind: Kind,
	) -> tg::Result<Option<SequenceReservation>> {
		let reservation_size = match kind {
			Kind::Archive => {
				indexer
					.server
					.config
					.indexer
					.archive_writer
					.sequence_reservation_size
			},
			Kind::Index => {
				indexer
					.server
					.config
					.indexer
					.index_writer
					.sequence_reservation_size
			},
		};
		let queue = self.queue_mut(kind);
		let remaining = queue
			.reserved_sequence_end
			.saturating_sub(queue.write_sequence);
		if queue.reservation_pending || remaining > reservation_size / 2 {
			return Ok(None);
		}
		let end = queue
			.reserved_sequence_end
			.checked_add(reservation_size)
			.filter(|value| i64::try_from(*value).is_ok())
			.ok_or_else(|| tg::error!("the queue sequence was exhausted"))?;
		queue.reservation_pending = true;
		let reservation = SequenceReservation { end, kind };

		Ok(Some(reservation))
	}

	pub fn finish_reservation(&mut self, reservation: SequenceReservation) {
		let queue = self.queue_mut(reservation.kind);
		queue.reservation_pending = false;
		queue.reserved_sequence_end = reservation.end;
	}

	pub fn complete(&mut self, kind: Kind, sequence: u64) {
		self.queue_mut(kind).complete(sequence);
	}

	pub fn finish_processing(&mut self, kind: Kind, sequence: u64) {
		self.queue_mut(kind).processed.insert(sequence);
	}

	#[must_use]
	pub fn processing_finished(&self, kind: Kind, sequence: u64) -> bool {
		let queue = self.queue(kind);
		queue.processed.contains(&sequence) || queue.is_complete(sequence)
	}

	#[must_use]
	pub fn read_sequences(&self) -> (u64, u64) {
		(self.archive.read_sequence, self.index.read_sequence)
	}

	#[must_use]
	pub fn target_sequences(&self) -> (u64, u64) {
		(self.archive.write_sequence, self.index.write_sequence)
	}

	fn queue(&self, kind: Kind) -> &Queue {
		match kind {
			Kind::Archive => &self.archive,
			Kind::Index => &self.index,
		}
	}

	fn queue_mut(&mut self, kind: Kind) -> &mut Queue {
		match kind {
			Kind::Archive => &mut self.archive,
			Kind::Index => &mut self.index,
		}
	}
}

impl Writes {
	pub fn deserialize(kind: Kind, bytes: &[u8]) -> tg::Result<Self> {
		let writes = match kind {
			Kind::Archive => Self::Archive(tangram_server_core::archive::write::Arg::deserialize(
				bytes,
			)?),
			Kind::Index => Self::Index(tangram_index::write::Arg::deserialize(bytes)?),
		};
		Ok(writes)
	}

	#[must_use]
	pub fn kind(&self) -> Kind {
		match self {
			Self::Archive(_) => Kind::Archive,
			Self::Index(_) => Kind::Index,
		}
	}

	/// Get the number of writes, which counts against the queues' capacity.
	#[must_use]
	pub fn len(&self) -> usize {
		match self {
			Self::Archive(arg) => arg.writes.len(),
			Self::Index(arg) => arg.writes.len(),
		}
	}
}

impl Queue {
	/// Create a queue whose sequences from the read sequence to the write sequence are only in the cache, which is the case for a durable queue when it starts.
	#[must_use]
	fn new(read_sequence: u64, write_sequence: u64) -> Self {
		Self {
			completed: BTreeMap::new(),
			held: BTreeMap::new(),
			item_writes: BTreeSet::new(),
			item_sequence_end: write_sequence,
			pop_sequence: read_sequence,
			processed: BTreeSet::new(),
			read_sequence,
			recovered_sequence_end: write_sequence,
			reservation_pending: false,
			reserved_sequence_end: write_sequence,
			write_sequence,
		}
	}

	fn overflowing(&self) -> bool {
		self.pop_sequence < self.item_sequence_end
	}

	fn complete(&mut self, sequence: u64) {
		self.processed.remove(&sequence);
		if sequence < self.read_sequence {
			return;
		}

		// Merge the following range, then extend an existing range or advance the read sequence.
		let end = sequence + 1;
		let end = self.completed.remove(&end).unwrap_or(end);
		if let Some((_, previous_end)) = self.completed.range_mut(..=sequence).next_back()
			&& *previous_end >= sequence
		{
			*previous_end = (*previous_end).max(end);
		} else if sequence == self.read_sequence {
			self.read_sequence = end;
		} else {
			self.completed.insert(sequence, end);
		}
	}

	fn is_complete(&self, sequence: u64) -> bool {
		sequence < self.read_sequence
			|| self
				.completed
				.range(..=sequence)
				.next_back()
				.is_some_and(|(_, end)| *end > sequence)
	}
}

impl Indexer {
	pub(super) async fn checkpoint_read_sequences(
		&self,
		archive_read_sequence: u64,
		index_read_sequence: u64,
	) -> tg::Result<()> {
		let arg = tangram_index::indexer::update::Arg {
			id: self.id.clone(),
			value: tangram_index::indexer::update::Value::ArchiveReadSequence(
				archive_read_sequence,
			),
		};
		self.server.index.update_indexer(arg).await?;
		let arg = tangram_index::indexer::update::Arg {
			id: self.id.clone(),
			value: tangram_index::indexer::update::Value::IndexReadSequence(index_read_sequence),
		};
		self.server.index.update_indexer(arg).await?;

		Ok(())
	}

	pub(super) async fn persist_reservation_with_retry(
		&self,
		reservation: SequenceReservation,
	) -> tg::Result<()> {
		tangram_futures::retry(&self.retry_options(), || async {
			match self.persist_reservation(reservation).await {
				Ok(()) => Ok(ControlFlow::Break(())),
				Err(error) => {
					tracing::error!(error = %error.trace(), "failed to reserve queue sequences");

					Ok(ControlFlow::Continue(error))
				},
			}
		})
		.await?;

		Ok(())
	}

	async fn persist_reservation(&self, reservation: SequenceReservation) -> tg::Result<()> {
		let value = match reservation.kind {
			Kind::Archive => {
				tangram_index::indexer::update::Value::ArchiveWriteSequence(reservation.end)
			},
			Kind::Index => {
				tangram_index::indexer::update::Value::IndexWriteSequence(reservation.end)
			},
		};
		let arg = tangram_index::indexer::update::Arg {
			id: self.id.clone(),
			value,
		};
		self.server
			.index
			.update_indexer(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to reserve queue sequences"))?;

		Ok(())
	}

	/// Read the queue items of a range of sequences from the cache, retrying a failed read.
	pub(super) async fn get_queue_items_with_retry(
		&self,
		kind: Kind,
		sequence_start: u64,
		sequence_end: u64,
	) -> tg::Result<Vec<(u64, bytes::Bytes)>> {
		let items = tangram_futures::retry(&self.retry_options(), || async {
			match self.get_queue_items(kind, sequence_start, sequence_end).await {
				Ok(items) => Ok(ControlFlow::Break(items)),
				Err(error) => {
					tracing::error!(error = %error.trace(), ?kind, sequence_start, sequence_end, "failed to read the queue items");

					Ok(ControlFlow::Continue(error))
				},
			}
		})
		.await?;

		Ok(items)
	}

	/// Delete the queue items that a previous run of a queue that is not durable left in the cache, because its sequences start again from zero.
	pub(super) async fn delete_previous_queue_items(&self) -> tg::Result<()> {
		let sequence_end = u64::try_from(i64::MAX).unwrap();
		let arg = tangram_server_core::cache::archive::queue::delete::range::Arg {
			indexer: self.id.clone(),
			sequence_end,
			sequence_start: 0,
		};
		self.server
			.cache
			.delete_archive_queue_item_range(arg)
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to delete the previous archive queue items")
			})?;
		let arg = tangram_server_core::cache::index::queue::delete::range::Arg {
			indexer: self.id.clone(),
			sequence_end,
			sequence_start: 0,
		};
		self.server
			.cache
			.delete_index_queue_item_range(arg)
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to delete the previous index queue items")
			})?;

		Ok(())
	}

	async fn get_queue_items(
		&self,
		kind: Kind,
		sequence_start: u64,
		sequence_end: u64,
	) -> tg::Result<Vec<(u64, bytes::Bytes)>> {
		let indexer = self.id.clone();
		let items = match kind {
			Kind::Archive => {
				let arg = tangram_server_core::cache::archive::queue::get::batch::Arg {
					indexer,
					sequence_end,
					sequence_start,
				};
				self.server
					.cache
					.get_archive_queue_items(arg)
					.await?
					.into_iter()
					.map(|item| (item.sequence, item.payload))
					.collect()
			},
			Kind::Index => {
				let arg = tangram_server_core::cache::index::queue::get::batch::Arg {
					indexer,
					sequence_end,
					sequence_start,
				};
				self.server
					.cache
					.get_index_queue_items(arg)
					.await?
					.into_iter()
					.map(|item| (item.sequence, item.payload))
					.collect()
			},
		};

		Ok(items)
	}

	pub(super) async fn put_queue_item(
		&self,
		kind: Kind,
		sequence: u64,
		payload: &bytes::Bytes,
	) -> tg::Result<()> {
		let indexer = self.id.clone();
		let payload = payload.clone();
		match kind {
			Kind::Archive => {
				let item = tangram_server_core::cache::archive::queue::Item {
					indexer,
					payload,
					sequence,
				};
				let arg = tangram_server_core::cache::archive::queue::put::Arg { item };
				self.server
					.cache
					.put_archive_queue_item(arg)
					.await
					.map_err(|error| tg::error!(!error, "failed to put an archive queue item"))?;
			},
			Kind::Index => {
				let item = tangram_server_core::cache::index::queue::Item {
					indexer,
					payload,
					sequence,
				};
				let arg = tangram_server_core::cache::index::queue::put::Arg { item };
				self.server
					.cache
					.put_index_queue_item(arg)
					.await
					.map_err(|error| tg::error!(!error, "failed to put an index queue item"))?;
			},
		}

		Ok(())
	}
}
