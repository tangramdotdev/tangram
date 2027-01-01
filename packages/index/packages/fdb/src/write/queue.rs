use {
	std::{
		collections::{BTreeSet, VecDeque},
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
};

pub(crate) type Output = tg::Result<tg::Result<Vec<tangram_index::write::Output>>>;

/// The queue of the writes that wait for a write task.
pub(crate) struct Queue {
	batches: tangram_index::write::Batches,
	/// Notifies one write task when a call's writes are pushed and when a take leaves entries in the queue, and every write task when the queue is closed.
	notify: tokio::sync::Notify,

	/// The estimated bytes of the writes that the queue has room for.
	semaphore: Arc<tokio::sync::Semaphore>,

	/// The maximum estimated bytes of the writes that wait in the queue.
	size: usize,

	state: Mutex<State>,
}

struct State {
	/// The affinities of the writes in the write tasks' transactions.
	affinities: BTreeSet<tangram_index::Affinity>,

	closed: bool,

	/// The entries that wait, in high and normal priority order.
	entries: [VecDeque<Entry>; 2],
}

/// A call's writes, which a write task applies whole.
pub(crate) struct Entry {
	pub affinities: BTreeSet<tangram_index::Affinity>,

	limits: tangram_index::write::Batch,

	/// Whether every write in the entry has high priority.
	pub high: bool,

	/// The room that the entry takes in the queue until a write task takes it.
	permit: Option<tokio::sync::OwnedSemaphorePermit>,

	pub sender: tokio::sync::oneshot::Sender<Output>,

	/// The estimated bytes of the keys and values that the writes set.
	pub size: usize,

	pub writes: Arc<Vec<tangram_index::Write>>,
}

/// The entries that a write task applies in one transaction.
pub(crate) struct Batch {
	pub affinities: BTreeSet<tangram_index::Affinity>,
	pub entries: Vec<Entry>,
}

/// Closes the queue when the index is dropped, so that the write tasks stop.
pub(crate) struct Handle(pub Arc<Queue>);

impl Queue {
	#[must_use]
	pub(crate) fn new(size: usize, batches: tangram_index::write::Batches) -> Self {
		let size = size.clamp(1, tokio::sync::Semaphore::MAX_PERMITS);
		let state = State {
			affinities: BTreeSet::new(),
			closed: false,
			entries: [VecDeque::new(), VecDeque::new()],
		};
		Self {
			notify: tokio::sync::Notify::new(),
			batches,
			semaphore: Arc::new(tokio::sync::Semaphore::new(size)),
			size,
			state: Mutex::new(state),
		}
	}

	/// Push a call's writes, once the queue has room for them, and return the receiver of their output.
	pub(crate) async fn push(
		&self,
		arg: tangram_index::write::Arg,
	) -> tg::Result<tokio::sync::oneshot::Receiver<Output>> {
		let affinities = arg
			.writes
			.iter()
			.flat_map(tangram_index::Write::affinities)
			.collect();
		let limits = self.batches.for_request(&arg);
		let high = arg.priority() == tangram_index::write::Priority::High;
		let size = super::size::arg(&arg);

		// Wait for room in the queue. Writes that are larger than the queue take all of it.
		let permits = u32::try_from(size.min(self.size)).unwrap();
		let permit = self
			.semaphore
			.clone()
			.acquire_many_owned(permits)
			.await
			.map_err(|error| tg::error!(!error, "the write queue is closed"))?;

		// Push the entry.
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let writes = Arc::new(arg.writes);
		let entry = Entry {
			affinities,
			limits,
			high,
			permit: Some(permit),
			sender,
			size,
			writes,
		};
		{
			let mut state = self.state.lock().unwrap();
			if state.closed {
				return Err(tg::error!("the write queue is closed"));
			}
			let index = usize::from(!high);
			state.entries[index].push_back(entry);
		}
		self.notify.notify_one();

		Ok(receiver)
	}

	/// Take the entries that wait, in priority order, until the request or byte limit is reached, and leave queued every entry with an affinity that is in another task's transaction, so that the tasks' transactions do not conflict, and every entry with an affinity of an entry that was left before it, so that a later entry does not pass an earlier one. If entries are left in the queue, then notify another task, so that it takes them.
	pub(crate) fn take(&self) -> Option<Batch> {
		let mut guard = self.state.lock().unwrap();
		let state = &mut *guard;
		let mut batch = Batch {
			affinities: BTreeSet::new(),
			entries: Vec::new(),
		};
		let mut blocked = BTreeSet::new();
		let mut size = 0;
		let mut done = false;
		for entries in &mut state.entries {
			let mut skipped = Vec::new();
			while !done {
				let Some(mut entry) = entries.pop_front() else {
					break;
				};
				let busy = entry.affinities.iter().any(|affinity| {
					blocked.contains(affinity)
						|| (state.affinities.contains(affinity)
							&& !batch.affinities.contains(affinity))
				});
				if busy {
					blocked.extend(entry.affinities.iter().cloned());
					skipped.push(entry);
					continue;
				}
				// Only combine requests that use the same limits.
				if batch
					.entries
					.first()
					.is_some_and(|first| first.limits != entry.limits)
				{
					done = true;
					entries.push_front(entry);
					break;
				}
				for affinity in &entry.affinities {
					state.affinities.insert(affinity.clone());
					batch.affinities.insert(affinity.clone());
				}
				entry.permit.take();
				size += entry.size;
				done = entry.limits.full(batch.entries.len() + 1, size);
				batch.entries.push(entry);
			}
			for entry in skipped.into_iter().rev() {
				entries.push_front(entry);
			}
		}
		if batch.entries.is_empty() {
			return None;
		}
		let remaining = state.entries.iter().any(|entries| !entries.is_empty());
		drop(guard);

		// Notify another task if entries are left in the queue.
		if remaining {
			self.notify.notify_one();
		}

		Some(batch)
	}

	/// Release the affinities of a task's transaction once it ends. The task takes the entries that waited for them when it takes from the queue again.
	pub(crate) fn release(&self, affinities: &BTreeSet<tangram_index::Affinity>) {
		if affinities.is_empty() {
			return;
		}
		let mut state = self.state.lock().unwrap();
		for affinity in affinities {
			state.affinities.remove(affinity);
		}
	}

	/// Get a future that completes when a call's writes are pushed, a take leaves entries in the queue, or the queue is closed.
	pub(crate) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
		self.notify.notified()
	}

	#[must_use]
	pub(crate) fn closed(&self) -> bool {
		self.state.lock().unwrap().closed
	}

	/// Close the queue. The write tasks apply the entries that wait and then stop.
	pub(crate) fn close(&self) {
		self.state.lock().unwrap().closed = true;
		self.semaphore.close();
		self.notify.notify_waiters();
	}
}

impl Drop for Handle {
	fn drop(&mut self) {
		self.0.close();
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use tangram_index::write::Batches;

	fn limits() -> Batches {
		let mut limits = Batches::default();
		limits.priority.batch_size = Some(1);
		limits
	}

	fn object(byte: u8) -> tangram_index::Write {
		let arg = tangram_index::object::touch::Arg {
			account: None,
			ids: vec![tg::object::Id::from(tg::blob::Id::new(&[byte]))],
			permissions: None,
			time_to_touch: std::time::Duration::ZERO,
			touched_at: 0,
		};
		tangram_index::Write::TouchObjects(Box::new(arg))
	}

	fn sandbox(id: &tg::sandbox::Id) -> tangram_index::Write {
		let arg = tangram_index::scheduler::process::delete::Arg {
			deleted_at: 0,
			process: tg::process::Id::new(),
			sandbox: id.clone(),
			scheduler: tg::scheduler::Id::new(),
		};
		tangram_index::Write::DeleteSchedulerProcess(Box::new(arg))
	}

	fn sync() -> tangram_index::Write {
		let arg = tangram_index::runner::put::SchedulerArg {
			id: tg::runner::Id::new(),
			scheduler: tg::scheduler::Id::new(),
		};
		tangram_index::Write::PutRunnerScheduler(Box::new(arg))
	}

	async fn push(queue: &Queue, writes: Vec<tangram_index::Write>) {
		let arg = tangram_index::write::Arg { writes };
		let _receiver = queue.push(arg).await.unwrap();
	}

	#[tokio::test]
	async fn one_task_takes_everything_that_waits() {
		let queue = Queue::new(usize::MAX, limits());
		for _ in 0..8 {
			push(&queue, vec![sync()]).await;
		}
		let batch = queue.take().unwrap();
		assert_eq!(batch.entries.len(), 8);
		assert!(queue.take().is_none());
	}

	#[tokio::test]
	async fn a_take_respects_both_request_limits() {
		let queue = Queue::new(
			usize::MAX,
			Batches {
				default: tangram_index::write::Batch {
					batch_size: Some(3),
					..Default::default()
				},
				priority: tangram_index::write::Batch {
					batch_size: Some(2),
					..Default::default()
				},
			},
		);
		for _ in 0..2 {
			push(&queue, vec![sandbox(&tg::sandbox::Id::new())]).await;
		}
		for _ in 0..4 {
			push(&queue, vec![sync()]).await;
		}
		assert_eq!(queue.take().unwrap().entries.len(), 2);
		assert_eq!(queue.take().unwrap().entries.len(), 3);
		assert_eq!(queue.take().unwrap().entries.len(), 1);
	}

	#[tokio::test]
	async fn a_priority_byte_threshold_only_applies_to_priority_writes() {
		let mut batches = Batches::default();
		batches.priority.batch_bytes = Some(1);
		let queue = Queue::new(usize::MAX, batches);
		for _ in 0..2 {
			push(&queue, vec![sandbox(&tg::sandbox::Id::new())]).await;
			push(&queue, vec![sync()]).await;
		}
		assert_eq!(queue.take().unwrap().entries.len(), 1);
		assert_eq!(queue.take().unwrap().entries.len(), 1);
		assert_eq!(queue.take().unwrap().entries.len(), 2);
	}

	#[tokio::test]
	async fn a_take_stops_once_it_reaches_the_byte_threshold() {
		let size = crate::write::size::write(&sync());
		let queue = Queue::new(usize::MAX, Batches::uniform(size + 1));
		for _ in 0..4 {
			push(&queue, vec![sync()]).await;
		}
		let batch = queue.take().unwrap();
		assert_eq!(batch.entries.len(), 2);
		let batch = queue.take().unwrap();
		assert_eq!(batch.entries.len(), 2);
	}

	#[tokio::test]
	async fn high_priority_writes_are_taken_first() {
		let queue = Queue::new(usize::MAX, Batches::uniform(1));
		push(&queue, vec![sync()]).await;
		push(&queue, vec![object(1)]).await;
		let batch = queue.take().unwrap();
		assert!(batch.entries[0].high);
		let batch = queue.take().unwrap();
		assert!(!batch.entries[0].high);
	}

	#[tokio::test]
	async fn scheduler_writes_are_taken_alone_before_normal_writes() {
		let queue = Queue::new(usize::MAX, limits());
		push(&queue, vec![sync()]).await;
		push(&queue, vec![sandbox(&tg::sandbox::Id::new())]).await;
		let batch = queue.take().unwrap();
		assert_eq!(batch.entries.len(), 1);
		assert!(batch.entries[0].high);
		assert!(batch.entries[0].writes[0].uses_priority_queue());
		assert!(!queue.take().unwrap().entries[0].high);
	}

	#[tokio::test]
	async fn writes_with_an_affinity_in_another_transaction_stay_queued() {
		let queue = Queue::new(usize::MAX, limits());
		let first = tg::sandbox::Id::new();
		let second = tg::sandbox::Id::new();
		push(&queue, vec![sandbox(&first)]).await;
		let batch = queue.take().unwrap();
		assert_eq!(batch.entries.len(), 1);

		// The first sandbox's writes wait for the first task, and so do the second sandbox's writes that follow an entry that waits for both.
		push(&queue, vec![sandbox(&first)]).await;
		push(&queue, vec![sandbox(&second)]).await;
		push(&queue, vec![sandbox(&first), sandbox(&second)]).await;
		push(&queue, vec![sandbox(&second)]).await;
		let other = queue.take().unwrap();
		assert_eq!(other.entries.len(), 1);
		assert!(queue.take().is_none());

		// The writes that waited are taken in order once the first task's transaction ends.
		queue.release(&batch.affinities);
		let next = queue.take().unwrap();
		assert_eq!(next.entries.len(), 1);
		assert_eq!(next.entries[0].writes.len(), 1);
		queue.release(&other.affinities);
		queue.release(&next.affinities);
		let last = queue.take().unwrap();
		assert_eq!(last.entries.len(), 1);
		assert_eq!(last.entries[0].writes.len(), 2);
		assert!(queue.take().is_none());
		queue.release(&last.affinities);
		let remaining = queue.take().unwrap();
		assert_eq!(remaining.entries.len(), 1);
		assert_eq!(remaining.entries[0].writes.len(), 1);
	}

	#[tokio::test]
	async fn a_take_that_leaves_entries_notifies_another_task() {
		let queue = Queue::new(usize::MAX, Batches::uniform(1));
		push(&queue, vec![sync()]).await;
		push(&queue, vec![sync()]).await;

		// Consume the permit that the pushes stored.
		let first = queue.notified();
		tokio::pin!(first);
		assert!(first.as_mut().enable());

		// A take that leaves an entry notifies the waiting task, and a take that leaves none does not.
		let second = queue.notified();
		tokio::pin!(second);
		assert!(!second.as_mut().enable());
		assert_eq!(queue.take().unwrap().entries.len(), 1);
		assert!(second.as_mut().enable());
		let third = queue.notified();
		tokio::pin!(third);
		assert!(!third.as_mut().enable());
		assert_eq!(queue.take().unwrap().entries.len(), 1);
		assert!(!third.as_mut().enable());
	}

	#[tokio::test]
	async fn a_push_waits_for_room_in_the_queue() {
		let size = crate::write::size::write(&sync());
		let queue = Arc::new(Queue::new(size, limits()));
		push(&queue, vec![sync()]).await;
		let task = tokio::spawn({
			let queue = queue.clone();
			async move { push(&queue, vec![sync()]).await }
		});
		tokio::task::yield_now().await;
		assert!(!task.is_finished());
		assert_eq!(queue.take().unwrap().entries.len(), 1);
		task.await.unwrap();
		assert_eq!(queue.take().unwrap().entries.len(), 1);
	}
}
