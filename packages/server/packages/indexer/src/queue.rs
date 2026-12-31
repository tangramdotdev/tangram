use {
	super::Indexer,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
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
	Priority,
}

#[derive(Clone, Copy)]
pub(super) struct SequenceReservation {
	pub(super) end: u64,
	pub(super) kind: Kind,
}

/// A request to a queue task to assign sequences to a request's writes of the queue's kind and queue them.
pub(crate) struct Request {
	pub assigned: tokio::sync::oneshot::Sender<tg::Result<Assignment>>,
	pub writes: Writes,
	pub written: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

/// The sequences that a queue task assigned to a request's writes.
pub(crate) struct Assignment {
	/// Whether the writes overflowed to the cache's queue, which then holds their only copy.
	pub overflowed: bool,

	pub sequences: Vec<u64>,
}

/// The archive and index queues, which have independent locks, state, and tasks.
#[derive(Clone)]
pub(crate) struct Queues {
	pub archive: Arc<Queue>,
	pub index: Arc<Queue>,
	pub priority: Arc<Queue>,
}

/// A queue of writes of one kind, with its own lock, its own options, and the sender of its queue task's requests.
pub(crate) struct Queue {
	/// The notification of the changes to the queue's state.
	pub changed: tokio::sync::Notify,

	pub kind: Kind,

	pub options: Options,

	pub sender: Sender,

	pub state: Mutex<State>,
}

/// The options of a queue, which are read from the configuration of the queue of its kind.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Options {
	pub capacity: usize,
	pub channel_capacity: usize,
	pub concurrency: usize,
	pub durable: bool,
	pub read_batch_size: u64,
	pub sequence_reservation_size: u64,
	pub write_concurrency: usize,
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
pub(crate) enum Writes {
	Archive(tangram_server_core::archive::write::Arg),
	Index(tangram_index::write::Arg),
}

/// The next writes of a queue for its write task.
pub(super) enum Next {
	/// A range of sequences with an exclusive end whose writes are only in the cache's queue, which the write task reads.
	Items { end: u64, start: u64 },

	/// The writes of the next sequence, which are in the queue's memory.
	Memory(Work),
}

/// The state of a queue, which is behind the queue's lock.
pub(crate) struct State {
	// The maximum number of writes in the queue's memory for its write task.
	capacity: usize,

	// The completed ranges have exclusive ends and are disjoint and nonadjacent.
	completed: BTreeMap<u64, u64>,

	// Whether every request's writes are written to the cache's queue, which a durable indexer reads from when it restarts, or only the writes that overflow.
	durable: bool,

	// The end of the sequences whose writes are only in the cache. The queue is overflowing while the pop sequence is before it.
	item_sequence_end: u64,

	// The sequences whose queue item writes to the cache have not finished.
	item_writes: BTreeSet<u64>,

	// The writes in memory that have not been popped, keyed by sequence, which all follow the sequences whose writes are only in the cache.
	memory: BTreeMap<u64, Writes>,

	// The number of writes in memory.
	memory_count: usize,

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

impl Queue {
	/// Create a queue, and get the receiver of its queue task's requests.
	#[must_use]
	pub fn new(kind: Kind, options: Options, state: State) -> (Self, Receiver) {
		let (sender, receiver) = tokio::sync::mpsc::channel(options.channel_capacity);
		let changed = tokio::sync::Notify::new();
		let state = Mutex::new(state);
		let queue = Self {
			changed,
			kind,
			options,
			sender,
			state,
		};
		(queue, receiver)
	}

	/// Create an empty queue with the default options and the given capacity and durability.
	#[cfg(test)]
	#[must_use]
	pub fn with_capacity(kind: Kind, capacity: usize, durable: bool) -> (Self, Receiver) {
		let config = tangram_server_core::Config::default();
		let mut options = Options::new(&config.indexer, kind);
		options.capacity = capacity;
		options.durable = durable;
		let state = if durable {
			State::with_durable_sequences(capacity, 0, 0)
		} else {
			State::new(capacity)
		};
		Self::new(kind, options, state)
	}
}

impl Options {
	#[must_use]
	pub fn new(config: &tangram_server_core::config::Indexer, kind: Kind) -> Self {
		match kind {
			Kind::Archive => {
				let config = &config.archive_queue;
				Self {
					capacity: config.capacity,
					channel_capacity: config.channel_capacity,
					concurrency: config.concurrency,
					durable: config.durable,
					read_batch_size: config.read_batch_size,
					sequence_reservation_size: config.sequence_reservation_size,
					write_concurrency: config.write_concurrency,
				}
			},
			Kind::Index | Kind::Priority => {
				let config = if kind == Kind::Priority {
					&config.index_queue.priority
				} else {
					&config.index_queue.default
				};
				Self {
					capacity: config.capacity,
					channel_capacity: config.channel_capacity,
					concurrency: config.concurrency,
					durable: config.durable,
					read_batch_size: config.read_batch_size,
					sequence_reservation_size: config.sequence_reservation_size,
					write_concurrency: config.write_concurrency,
				}
			},
		}
	}
}

impl Writes {
	pub fn deserialize(kind: Kind, bytes: &[u8]) -> tg::Result<Self> {
		let writes = match kind {
			Kind::Archive => Self::Archive(tangram_server_core::archive::write::Arg::deserialize(
				bytes,
			)?),
			Kind::Index | Kind::Priority => {
				Self::Index(tangram_index::write::Arg::deserialize(bytes)?)
			},
		};
		Ok(writes)
	}

	/// Get the number of writes, which counts against the queue's capacity.
	#[must_use]
	pub fn len(&self) -> usize {
		match self {
			Self::Archive(arg) => arg.writes.len(),
			Self::Index(arg) => arg.writes.len(),
		}
	}
}

impl State {
	/// Create the state of a queue that is not durable, which hands its writes to the write task in memory, and writes only the writes that overflow to the cache, without sequence reservations.
	#[must_use]
	pub fn new(capacity: usize) -> Self {
		Self::with_sequences(capacity, false, 0, 0)
	}

	/// Create the state of a durable queue, whose sequences from the read sequence to the write sequence are only in the cache, which is the case for a durable queue when it starts.
	#[must_use]
	pub fn with_durable_sequences(
		capacity: usize,
		read_sequence: u64,
		write_sequence: u64,
	) -> Self {
		Self::with_sequences(capacity, true, read_sequence, write_sequence)
	}

	#[must_use]
	fn with_sequences(
		capacity: usize,
		durable: bool,
		read_sequence: u64,
		write_sequence: u64,
	) -> Self {
		Self {
			capacity,
			completed: BTreeMap::new(),
			durable,
			item_sequence_end: write_sequence,
			item_writes: BTreeSet::new(),
			memory: BTreeMap::new(),
			memory_count: 0,
			pop_sequence: read_sequence,
			processed: BTreeSet::new(),
			read_sequence,
			recovered_sequence_end: write_sequence,
			reservation_pending: false,
			reserved_sequence_end: write_sequence,
			write_sequence,
		}
	}

	/// Get whether a request's writes can be put in memory: the queue is not overflowing, and the writes fit within the capacity, or the memory is empty, so that a request larger than the capacity is put in memory alone.
	#[must_use]
	pub fn has_room(&self, count: usize) -> bool {
		!self.overflowing()
			&& (self.memory_count == 0 || self.memory_count.saturating_add(count) <= self.capacity)
	}

	#[must_use]
	pub fn try_allocate_sequence(&mut self) -> Option<u64> {
		// Allocate a durable sequence only within the reservation.
		if self.durable && self.write_sequence == self.reserved_sequence_end {
			return None;
		}
		let sequence = self.write_sequence;
		self.write_sequence += 1;

		Some(sequence)
	}

	/// Put a sequence's writes in memory for the write task, and record the pending write of its queue item if it has one.
	pub fn insert_memory_writes(&mut self, sequence: u64, writes: Writes, item: bool) {
		self.memory_count += writes.len();
		if item {
			self.item_writes.insert(sequence);
		}
		self.memory.insert(sequence, writes);
	}

	/// Record a sequence whose writes are only in its queue item, whose write is pending, so that the write task reads it from the cache once the write finishes.
	pub fn insert_item(&mut self, sequence: u64) {
		self.item_writes.insert(sequence);
		self.item_sequence_end = self.item_sequence_end.max(sequence + 1);
	}

	pub fn finish_queue_item_write(&mut self, sequence: u64) {
		self.item_writes.remove(&sequence);
	}

	#[must_use]
	pub fn queue_item_write_finished(&self, sequence: u64) -> bool {
		!self.item_writes.contains(&sequence)
	}

	#[must_use]
	pub fn durable(&self) -> bool {
		self.durable
	}

	/// Get the next writes of the queue in sequence order: the writes of the next sequence in memory, or a range of sequences to read from the cache that ends before the first queue item whose write has not finished.
	pub fn pop_writes(&mut self, batch_size: u64) -> Option<Next> {
		// Take the writes of the next sequence from memory.
		if let Some(entry) = self.memory.first_entry()
			&& *entry.key() == self.pop_sequence
		{
			let (sequence, writes) = entry.remove_entry();
			self.pop_sequence += 1;
			self.memory_count -= writes.len();
			let work = Work {
				item: self.durable,
				payload: Payload::Writes(writes),
				sequence,
			};
			return Some(Next::Memory(work));
		}

		// Give a range of the sequences whose writes are only in the cache, up to the first pending queue item write.
		if !self.overflowing() {
			return None;
		}
		let start = self.pop_sequence;
		let end = self.item_sequence_end.min(start.saturating_add(batch_size));
		let end = self
			.item_writes
			.range(start..end)
			.next()
			.copied()
			.unwrap_or(end);
		if end == start {
			return None;
		}
		self.pop_sequence = end;

		Some(Next::Items { end, start })
	}

	/// Complete the sequences of a range read from the cache whose queue items are absent, and get the ones that were not restored when the queue started, whose absence is unexpected.
	pub fn complete_absent_items(
		&mut self,
		start: u64,
		end: u64,
		present: &BTreeSet<u64>,
	) -> Vec<u64> {
		let mut unexpected = Vec::new();
		for sequence in start..end {
			if present.contains(&sequence) {
				continue;
			}
			if sequence >= self.recovered_sequence_end {
				unexpected.push(sequence);
			}
			self.complete(sequence);
		}
		unexpected
	}

	pub fn start_reservation(
		&mut self,
		kind: Kind,
		reservation_size: u64,
	) -> tg::Result<Option<SequenceReservation>> {
		let remaining = self
			.reserved_sequence_end
			.saturating_sub(self.write_sequence);
		if self.reservation_pending || remaining > reservation_size / 2 {
			return Ok(None);
		}
		let end = self
			.reserved_sequence_end
			.checked_add(reservation_size)
			.filter(|value| i64::try_from(*value).is_ok())
			.ok_or_else(|| tg::error!("the queue sequence was exhausted"))?;
		self.reservation_pending = true;
		let reservation = SequenceReservation { end, kind };

		Ok(Some(reservation))
	}

	pub fn finish_reservation(&mut self, reservation: SequenceReservation) {
		self.reservation_pending = false;
		self.reserved_sequence_end = reservation.end;
	}

	pub fn finish_processing(&mut self, sequence: u64) {
		self.processed.insert(sequence);
	}

	#[must_use]
	pub fn processing_finished(&self, sequence: u64) -> bool {
		self.processed.contains(&sequence) || self.is_complete(sequence)
	}

	#[must_use]
	pub fn read_sequence(&self) -> u64 {
		self.read_sequence
	}

	#[must_use]
	pub fn target_sequence(&self) -> u64 {
		self.write_sequence
	}

	fn overflowing(&self) -> bool {
		self.pop_sequence < self.item_sequence_end
	}

	pub fn complete(&mut self, sequence: u64) {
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
	/// Create a queue of a kind. A durable queue restores its sequences from the indexer's persisted sequences, and its write task reads its unprocessed writes from the cache. A queue that is not durable deletes the queue items that a previous run left in the cache, because its sequences start again from zero.
	pub(super) async fn create_queue(
		&self,
		kind: Kind,
		indexer: &tangram_index::indexer::Indexer,
	) -> tg::Result<(Queue, Receiver)> {
		let options = Options::new(&self.server.config.indexer, kind);
		let state = if options.durable {
			let (read_sequence, write_sequence) = match kind {
				Kind::Archive => (
					indexer.archive_read_sequence,
					indexer.archive_write_sequence,
				),
				Kind::Index => (indexer.index_read_sequence, indexer.index_write_sequence),
				Kind::Priority => (
					indexer.priority_read_sequence,
					indexer.priority_write_sequence,
				),
			};
			let mut state =
				State::with_durable_sequences(options.capacity, read_sequence, write_sequence);
			let reservation = state
				.start_reservation(kind, options.sequence_reservation_size)?
				.ok_or_else(|| tg::error!("failed to prepare a queue reservation"))?;
			self.persist_reservation(reservation).await?;
			state.finish_reservation(reservation);
			state
		} else {
			self.delete_previous_queue_items(kind).await?;
			State::new(options.capacity)
		};
		let output = Queue::new(kind, options, state);

		Ok(output)
	}

	pub(super) async fn checkpoint_read_sequence(
		&self,
		kind: Kind,
		sequence: u64,
	) -> tg::Result<()> {
		let value = match kind {
			Kind::Archive => tangram_index::indexer::update::Value::ArchiveReadSequence(sequence),
			Kind::Index => tangram_index::indexer::update::Value::IndexReadSequence(sequence),
			Kind::Priority => tangram_index::indexer::update::Value::PriorityReadSequence(sequence),
		};
		let arg = tangram_index::indexer::update::Arg {
			id: self.id.clone(),
			value,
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
			Kind::Priority => {
				tangram_index::indexer::update::Value::PriorityWriteSequence(reservation.end)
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
	async fn delete_previous_queue_items(&self, kind: Kind) -> tg::Result<()> {
		let sequence_end = u64::try_from(i64::MAX).unwrap();
		match kind {
			Kind::Archive => {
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
			},
			Kind::Index | Kind::Priority => {
				let arg = tangram_server_core::cache::index::queue::delete::range::Arg {
					queue: tangram_server_core::cache::index::queue::Id {
						indexer: self.id.clone(),
						priority: kind == Kind::Priority,
					},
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
			},
		}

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
			Kind::Index | Kind::Priority => {
				let arg = tangram_server_core::cache::index::queue::get::batch::Arg {
					queue: tangram_server_core::cache::index::queue::Id {
						indexer,
						priority: kind == Kind::Priority,
					},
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
			Kind::Index | Kind::Priority => {
				let item = tangram_server_core::cache::index::queue::Item {
					queue: tangram_server_core::cache::index::queue::Id {
						indexer,
						priority: kind == Kind::Priority,
					},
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
