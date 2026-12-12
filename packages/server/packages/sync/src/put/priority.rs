use {
	futures::{Stream, stream},
	std::{
		collections::{BTreeMap, BTreeSet},
		sync::Mutex,
		time::Duration,
	},
	tangram_client::{self as tg, sync::Priority},
	tokio::{sync::Notify, time::Instant},
};

/// A queue with one consumer and an optional limit on the number of waiting nodes.
pub(super) struct Queue<T> {
	capacity: usize,
	changed: Notify,
	space: Notify,
	state: Mutex<State<T>>,
}

struct State<T> {
	closed: bool,
	high: BTreeSet<tg::Id>,
	next: u64,
	normal: BTreeSet<(tg::Id, u64)>,
	pending: BTreeMap<(Priority, u64), (tg::Id, T)>,
}

impl<T> Queue<T> {
	pub fn new(capacity: usize) -> Self {
		let state = State {
			closed: false,
			high: BTreeSet::new(),
			next: 0,
			normal: BTreeSet::new(),
			pending: BTreeMap::new(),
		};
		Self {
			capacity: capacity.max(1),
			changed: Notify::new(),
			space: Notify::new(),
			state: Mutex::new(state),
		}
	}

	/// Remember the request across stages, including when the node is being authorized.
	pub fn promote(&self, id: &tg::Id) {
		let mut state = self.state.lock().unwrap();
		if !state.high.insert(id.clone()) {
			return;
		}
		while let Some((_, sequence)) = state
			.normal
			.range((id.clone(), 0)..=(id.clone(), u64::MAX))
			.next()
		{
			let sequence = *sequence;
			state.normal.remove(&(id.clone(), sequence));
			let entry = state.pending.remove(&(Priority::Normal, sequence)).unwrap();
			state.pending.insert((Priority::High, sequence), entry);
		}
		drop(state);
		self.changed.notify_one();
		self.space.notify_waiters();
	}

	pub fn push(&self, id: tg::Id, node: T) -> tg::Result<()> {
		self.state.lock().unwrap().insert(id, node)?;
		self.changed.notify_one();
		Ok(())
	}

	pub async fn send(&self, id: tg::Id, node: T) -> tg::Result<()> {
		loop {
			let space = self.space.notified();
			{
				let mut state = self.state.lock().unwrap();
				if state.closed || state.pending.len() < self.capacity || state.high.contains(&id) {
					state.insert(id, node)?;
					self.changed.notify_one();
					return Ok(());
				}
			}
			space.await;
		}
	}

	pub fn close(&self) {
		self.state.lock().unwrap().closed = true;
		self.changed.notify_one();
		self.space.notify_waiters();
	}

	pub fn batches(&self, size: usize, timeout: Duration) -> impl Stream<Item = Vec<T>> {
		stream::unfold((), move |()| async move {
			self.batch(size.max(1), timeout)
				.await
				.map(|batch| (batch, ()))
		})
	}

	async fn batch(&self, size: usize, timeout: Duration) -> Option<Vec<T>> {
		let mut deadline = None;
		loop {
			let changed = self.changed.notified();
			{
				let mut state = self.state.lock().unwrap();
				if let Some((&(priority, _), _)) = state.pending.first_key_value() {
					let limit = size.min(self.capacity);
					let until = *deadline.get_or_insert_with(|| Instant::now() + timeout);
					// Keep partial batches in the queue so a blocked read can preempt them.
					if priority.is_high()
						|| state.closed
						|| state.pending.len() >= limit
						|| Instant::now() >= until
					{
						let nodes = state.take(priority, limit);
						drop(state);
						self.space.notify_waiters();
						return Some(nodes);
					}
				} else if state.closed {
					return None;
				}
			}
			if let Some(until) = deadline {
				tokio::time::timeout_at(until, changed).await.ok();
			} else {
				changed.await;
			}
		}
	}
}

impl<T> State<T> {
	fn insert(&mut self, id: tg::Id, node: T) -> tg::Result<()> {
		if self.closed {
			return Err(tg::error!("the sync queue is closed"));
		}
		let sequence = self.next;
		self.next += 1;
		let priority = if self.high.contains(&id) {
			Priority::High
		} else {
			self.normal.insert((id.clone(), sequence));
			Priority::Normal
		};
		self.pending.insert((priority, sequence), (id, node));
		Ok(())
	}

	fn take(&mut self, priority: Priority, limit: usize) -> Vec<T> {
		let mut nodes = Vec::new();
		while nodes.len() < limit
			&& self
				.pending
				.first_key_value()
				.is_some_and(|((p, _), _)| *p == priority)
		{
			let ((_, sequence), (id, node)) = self.pending.pop_first().unwrap();
			if !priority.is_high() {
				self.normal.remove(&(id, sequence));
			}
			nodes.push(node);
		}
		nodes
	}
}

#[cfg(test)]
mod tests {
	use {super::*, futures::FutureExt as _};
	fn id() -> tg::Id {
		tg::process::Id::new().into()
	}

	#[tokio::test]
	async fn promotion_interrupts_a_partial_batch_without_duplicating_work() {
		let queue = Queue::new(8);
		let urgent = id();
		queue.push(id(), 0).unwrap();
		queue.push(urgent.clone(), 1).unwrap();
		let batch = queue.batch(8, Duration::from_secs(60));
		tokio::pin!(batch);
		assert!(batch.as_mut().now_or_never().is_none());
		queue.promote(&urgent);
		queue.promote(&urgent);
		assert_eq!(batch.await, Some(vec![1]));
		queue.push(id(), 2).unwrap();
		queue.close();
		assert_eq!(queue.batch(8, Duration::ZERO).await, Some(vec![0, 2]));
		assert!(queue.batch(8, Duration::ZERO).await.is_none());
	}

	#[tokio::test]
	async fn promotion_wakes_a_sender_waiting_for_capacity() {
		let queue = Queue::new(1);
		let urgent = id();
		queue.send(id(), 0).await.unwrap();
		let send = queue.send(urgent.clone(), 1);
		tokio::pin!(send);
		assert!(send.as_mut().now_or_never().is_none());
		queue.promote(&urgent);
		send.await.unwrap();
		assert_eq!(queue.batch(1, Duration::ZERO).await, Some(vec![1]));
		let blocked = queue.send(id(), 2);
		tokio::pin!(blocked);
		assert!(blocked.as_mut().now_or_never().is_none());
		queue.close();
		assert!(blocked.await.is_err());
		assert_eq!(queue.batch(1, Duration::ZERO).await, Some(vec![0]));
	}
}
