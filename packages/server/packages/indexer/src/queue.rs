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

/// A request to the queue task to assign sequences to an enqueue's entries and queue them.
pub(crate) struct Request {
	pub arg: EnqueueArg,
	pub assigned: tokio::sync::oneshot::Sender<tg::Result<Vec<(Kind, u64)>>>,
	pub written: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

pub(super) struct Queues {
	archive: Queue,

	// Whether the entries are written to the cache's queues, which a durable indexer recovers from when it restarts, or are held only in memory.
	durable: bool,

	index: Queue,

	memory: Memory,
}

struct Memory {
	// The entries whose payloads can be dropped from memory, keyed by the order in which they became droppable.
	evictable: BTreeMap<u64, (Kind, u64)>,

	limit: usize,

	stamp: u64,

	used: usize,
}

pub(super) struct Work {
	/// The entry's payload, which is absent if it was dropped from memory and must be read from the cache.
	pub(super) payload: Option<Payload>,

	pub(super) sequence: u64,
}

/// The payload of a queue entry.
pub(super) enum Payload {
	/// The serialized writes of an entry of a durable queue, which are also written to the cache as the entry's queue item.
	Serialized(bytes::Bytes),

	/// The typed writes of an entry of an in-memory queue, which are never serialized.
	Writes(Writes),
}

/// The typed writes of a queue entry.
#[derive(Clone, Debug)]
pub(super) enum Writes {
	Archive(tangram_server_core::archive::write::Arg),
	Index(tangram_index::write::Arg),
}

struct Queue {
	// The completed ranges have exclusive ends and are disjoint and nonadjacent.
	completed: BTreeMap<u64, u64>,

	// The entries that have not been popped, keyed by sequence.
	entries: BTreeMap<u64, Entry>,

	// The sequences whose queue item writes to the cache have not finished.
	item_writes: BTreeSet<u64>,

	// The sequences whose entries were processed and have not completed, because their queue item writes to the cache have not finished.
	processed: BTreeSet<u64>,

	read_sequence: u64,

	reservation_pending: bool,

	reserved_sequence_end: u64,

	write_sequence: u64,
}

struct Entry {
	item_written: bool,
	payload: Option<Payload>,
	stamp: Option<u64>,
}

impl Queues {
	/// Create queues that are not durable, which hold their entries only in memory, without sequence reservations or a memory limit, because no payload can be read back from the cache.
	#[must_use]
	pub fn new() -> Self {
		Self {
			archive: Queue::new(0, 0),
			durable: false,
			index: Queue::new(0, 0),
			memory: Memory::new(usize::MAX),
		}
	}

	/// Create durable queues, starting at the indexer's persisted sequences.
	#[must_use]
	pub fn with_indexer(indexer: &tangram_index::indexer::Indexer, memory_limit: usize) -> Self {
		let archive = Queue::new(
			indexer.archive_read_sequence,
			indexer.archive_write_sequence,
		);
		let index = Queue::new(indexer.index_read_sequence, indexer.index_write_sequence);
		Self {
			archive,
			durable: true,
			index,
			memory: Memory::new(memory_limit),
		}
	}

	/// Create empty durable queues with a memory limit.
	#[cfg(test)]
	#[must_use]
	pub fn with_memory_limit(memory_limit: usize) -> Self {
		Self {
			archive: Queue::new(0, 0),
			durable: true,
			index: Queue::new(0, 0),
			memory: Memory::new(memory_limit),
		}
	}

	#[tracing::instrument(name = "indexer.recover_queues", level = "info", skip_all, fields(indexer = %indexer.id), err(level = "debug"))]
	pub async fn recover(&mut self, indexer: &Indexer) -> tg::Result<()> {
		for kind in [Kind::Archive, Kind::Index] {
			self.recover_queue(indexer, kind).await?;
		}

		Ok(())
	}

	async fn recover_queue(&mut self, indexer: &Indexer, kind: Kind) -> tg::Result<()> {
		let queue = self.queue_mut(kind);
		let start = queue.read_sequence;
		let end = queue.reserved_sequence_end;
		tracing::debug!(?kind, start, end, "recovering the queue");
		let batch_size = indexer.server.config.object.queue_recovery_batch_size;
		let mut sequence_start = start;
		while sequence_start < end {
			let sequence_end = sequence_start.saturating_add(batch_size).min(end);

			// Read the queue items.
			let items = indexer
				.get_queue_items(kind, sequence_start, sequence_end)
				.await
				.map_err(|error| tg::error!(!error, "failed to recover the queue items"))?;
			let bytes = items
				.iter()
				.map(|(_, payload)| payload.len())
				.sum::<usize>();
			tracing::debug!(
				?kind,
				bytes,
				count = items.len(),
				sequence_start,
				sequence_end,
				"recovered the queue items"
			);

			// Complete the absent sequences and record each present one as an entry.
			let sequences = items
				.iter()
				.map(|(sequence, _)| *sequence)
				.collect::<BTreeSet<_>>();
			for sequence in sequence_start..sequence_end {
				if !sequences.contains(&sequence) {
					self.queue_mut(kind).complete(sequence);
				}
			}
			for (sequence, payload) in items {
				self.insert_serialized_entry(kind, sequence, payload);
			}

			sequence_start = sequence_end;
		}

		Ok(())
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

	#[must_use]
	pub fn try_allocate_sequence(&mut self, kind: Kind) -> Option<u64> {
		// Allocate a durable sequence only within the reservation, and record its pending queue item write.
		let durable = self.durable;
		let queue = self.queue_mut(kind);
		if durable && queue.write_sequence == queue.reserved_sequence_end {
			return None;
		}
		let sequence = queue.write_sequence;
		queue.write_sequence += 1;
		if durable {
			queue.item_writes.insert(sequence);
		}

		Some(sequence)
	}

	/// Record an entry of a durable queue with its serialized writes.
	pub fn insert_serialized_entry(&mut self, kind: Kind, sequence: u64, payload: bytes::Bytes) {
		let payload = Payload::Serialized(payload);
		self.insert_entry(kind, sequence, payload);
	}

	/// Record an entry of an in-memory queue with its typed writes.
	pub fn insert_writes_entry(&mut self, sequence: u64, writes: Writes) {
		let kind = writes.kind();
		let payload = Payload::Writes(writes);
		self.insert_entry(kind, sequence, payload);
	}

	fn insert_entry(&mut self, kind: Kind, sequence: u64, payload: Payload) {
		// Record the entry, holding its payload in memory. An entry of an in-memory queue has no queue item, so its payload is never dropped.
		let durable = self.durable;
		let (queue, memory) = self.queue_and_memory_mut(kind);
		let item_written = durable && !queue.item_writes.contains(&sequence);
		memory.used += payload.size();
		let mut entry = Entry {
			item_written,
			payload: Some(payload),
			stamp: None,
		};
		memory.make_evictable((kind, sequence), &mut entry);
		queue.entries.insert(sequence, entry);

		self.evict();
	}

	pub fn finish_queue_item_write(&mut self, kind: Kind, sequence: u64, succeeded: bool) {
		let (queue, memory) = self.queue_and_memory_mut(kind);
		queue.item_writes.remove(&sequence);
		if !succeeded {
			return;
		}

		// Record the write, so that the entry's payload can be read from the cache if it is dropped from memory.
		let Some(entry) = queue.entries.get_mut(&sequence) else {
			return;
		};
		entry.item_written = true;
		memory.make_evictable((kind, sequence), entry);

		self.evict();
	}

	#[must_use]
	pub fn queue_item_write_finished(&self, kind: Kind, sequence: u64) -> bool {
		!self.queue(kind).item_writes.contains(&sequence)
	}

	#[must_use]
	pub fn durable(&self) -> bool {
		self.durable
	}

	pub fn pop_entry(&mut self, kind: Kind) -> Option<Work> {
		let (queue, memory) = self.queue_and_memory_mut(kind);
		let (sequence, mut entry) = queue.entries.pop_first()?;
		memory.release(&mut entry);
		let work = Work {
			payload: entry.payload,
			sequence,
		};

		Some(work)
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

	fn evict(&mut self) {
		// Drop the most recently droppable payloads, because their entries are processed last.
		while self.memory.used > self.memory.limit {
			let Some((_, (kind, sequence))) = self.memory.evictable.pop_last() else {
				break;
			};
			let (queue, memory) = self.queue_and_memory_mut(kind);
			let Some(entry) = queue.entries.get_mut(&sequence) else {
				continue;
			};
			entry.stamp = None;
			if let Some(payload) = entry.payload.take() {
				memory.used -= payload.size();
			}
		}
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

	fn queue_and_memory_mut(&mut self, kind: Kind) -> (&mut Queue, &mut Memory) {
		let queue = match kind {
			Kind::Archive => &mut self.archive,
			Kind::Index => &mut self.index,
		};
		(queue, &mut self.memory)
	}
}

impl Memory {
	fn new(limit: usize) -> Self {
		Self {
			evictable: BTreeMap::new(),
			limit,
			stamp: 0,
			used: 0,
		}
	}

	fn make_evictable(&mut self, location: (Kind, u64), entry: &mut Entry) {
		// Only an entry whose queue item write has finished can be dropped from memory, so that it can always be read from the cache.
		if entry.payload.is_none() || !entry.item_written || entry.stamp.is_some() {
			return;
		}
		self.stamp += 1;
		entry.stamp = Some(self.stamp);
		self.evictable.insert(self.stamp, location);
	}

	fn release(&mut self, entry: &mut Entry) {
		if let Some(stamp) = entry.stamp.take() {
			self.evictable.remove(&stamp);
		}
		if let Some(payload) = &entry.payload {
			self.used -= payload.size();
		}
	}
}

impl Payload {
	/// Get the number of bytes that the payload counts against the memory limit, which only a serialized payload does, because only a serialized payload can be dropped.
	fn size(&self) -> usize {
		match self {
			Self::Serialized(bytes) => bytes.len(),
			Self::Writes(_) => 0,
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
}

impl Queue {
	#[must_use]
	fn new(read_sequence: u64, write_sequence: u64) -> Self {
		Self {
			completed: BTreeMap::new(),
			entries: BTreeMap::new(),
			item_writes: BTreeSet::new(),
			processed: BTreeSet::new(),
			read_sequence,
			reservation_pending: false,
			reserved_sequence_end: write_sequence,
			write_sequence,
		}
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
