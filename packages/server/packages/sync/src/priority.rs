use {
	futures::{Stream, stream},
	std::{collections::BTreeMap, sync::Mutex, time::Duration},
	tangram_client as tg,
	tokio::{sync::Notify, time::Instant},
};

/// A queue with one consumer and an optional limit on the number of waiting nodes.
pub(super) struct Queue<T, K = tg::Id> {
	capacity: usize,
	changed: Notify,
	space: Notify,
	state: Mutex<State<T, K>>,
}

struct State<T, K> {
	closed: bool,
	orders: BTreeMap<K, crate::Order>,
	next: u64,
	queued: BTreeMap<(K, u64), crate::Order>,
	pending: BTreeMap<(crate::Order, u64), (K, T)>,
}

impl<T, K: Clone + Ord> Default for Queue<T, K> {
	fn default() -> Self {
		Self::new(usize::MAX)
	}
}

impl<T, K: Clone + Ord> Queue<T, K> {
	pub fn new(capacity: usize) -> Self {
		let state = State {
			closed: false,
			orders: BTreeMap::new(),
			next: 0,
			queued: BTreeMap::new(),
			pending: BTreeMap::new(),
		};
		Self {
			capacity: capacity.max(1),
			changed: Notify::new(),
			space: Notify::new(),
			state: Mutex::new(state),
		}
	}

	/// Promote a node in this queue, and remember the order for when the node is pushed again.
	pub fn promote(&self, id: &K, order: crate::Order) {
		{
			let mut state = self.state.lock().unwrap();
			if state.orders.get(id).is_some_and(|old| *old <= order) {
				return;
			}
			state.orders.insert(id.clone(), order);
		}
		self.promote_queued(id, order);
	}

	/// Promote a node only if it is in this queue.
	pub fn promote_queued(&self, id: &K, order: crate::Order) {
		let mut state = self.state.lock().unwrap();
		let State {
			pending, queued, ..
		} = &mut *state;
		for ((_, sequence), old) in queued.range_mut((id.clone(), 0)..=(id.clone(), u64::MAX)) {
			if order < *old {
				let entry = pending.remove(&(*old, *sequence)).unwrap();
				pending.insert((order, *sequence), entry);
				*old = order;
			}
		}
		drop(state);
		self.changed.notify_one();
		self.space.notify_waiters();
	}

	pub fn forget(&self, id: &K) -> Option<crate::Order> {
		self.state.lock().unwrap().orders.remove(id)
	}

	pub fn push(&self, id: K, node: T, order: crate::Order) -> tg::Result<()> {
		self.state.lock().unwrap().insert(id, node, order)?;
		self.changed.notify_one();
		Ok(())
	}

	pub async fn send(&self, id: K, node: T, order: crate::Order) -> tg::Result<()> {
		loop {
			let space = self.space.notified();
			{
				let mut state = self.state.lock().unwrap();
				if state.closed
					|| state.pending.len() < self.capacity
					|| state.orders.get(&id).is_some_and(|order| order.0.is_high())
				{
					state.insert(id, node, order)?;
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
					if priority.0.is_high()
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

impl<T, K: Clone + Ord> State<T, K> {
	fn insert(&mut self, id: K, node: T, mut order: crate::Order) -> tg::Result<()> {
		if self.closed {
			return Err(tg::error!("the sync queue is closed"));
		}
		let sequence = self.next;
		self.next += 1;
		if let Some(&promoted) = self.orders.get(&id) {
			order = if order.1.is_none() {
				promoted
			} else {
				order.min(promoted)
			};
		}
		self.queued.insert((id.clone(), sequence), order);
		self.pending.insert((order, sequence), (id, node));
		Ok(())
	}

	fn take(&mut self, priority: crate::Order, limit: usize) -> Vec<T> {
		let mut nodes = Vec::new();
		while nodes.len() < limit
			&& self
				.pending
				.first_key_value()
				.is_some_and(|((p, _), _)| *p == priority)
		{
			let ((_, sequence), (id, node)) = self.pending.pop_first().unwrap();
			self.queued.remove(&(id, sequence));
			nodes.push(node);
		}
		nodes
	}
}

#[cfg(test)]
mod tests {
	use {super::*, futures::FutureExt as _, tg::sync::Priority};

	const NORMAL: crate::Order = (Priority::Normal, None);

	fn id() -> tg::Id {
		tg::process::Id::new().into()
	}

	#[tokio::test]
	async fn promotion_interrupts_a_partial_batch_without_duplicating_work() {
		let queue = Queue::new(8);
		let urgent = id();
		queue.push(id(), 0, NORMAL).unwrap();
		queue.push(urgent.clone(), 1, NORMAL).unwrap();
		let batch = queue.batch(8, Duration::from_secs(60));
		tokio::pin!(batch);
		assert!(batch.as_mut().now_or_never().is_none());
		queue.promote(&urgent, (Priority::High, None));
		queue.promote(&urgent, (Priority::High, None));
		assert_eq!(batch.await, Some(vec![1]));
		queue.push(id(), 2, NORMAL).unwrap();
		queue.close();
		assert_eq!(queue.batch(8, Duration::ZERO).await, Some(vec![0, 2]));
		assert!(queue.batch(8, Duration::ZERO).await.is_none());
	}

	#[tokio::test]
	async fn promotion_wakes_a_sender_waiting_for_capacity() {
		let queue = Queue::new(1);
		let urgent = id();
		queue.send(id(), 0, NORMAL).await.unwrap();
		let send = queue.send(urgent.clone(), 1, NORMAL);
		tokio::pin!(send);
		assert!(send.as_mut().now_or_never().is_none());
		queue.promote(&urgent, (Priority::High, None));
		send.await.unwrap();
		assert_eq!(queue.batch(1, Duration::ZERO).await, Some(vec![1]));
		let blocked = queue.send(id(), 2, NORMAL);
		tokio::pin!(blocked);
		assert!(blocked.as_mut().now_or_never().is_none());
		queue.close();
		assert!(blocked.await.is_err());
		assert_eq!(queue.batch(1, Duration::ZERO).await, Some(vec![0]));
	}

	#[tokio::test]
	async fn orders_all_four_kinds_within_each_priority() {
		use tg::sync::PushKind;
		let queue = Queue::new(16);
		let kinds = [
			PushKind::ScheduledCommand,
			PushKind::ScheduledOutcome,
			PushKind::ShortcutOutcome,
			PushKind::ShortcutCommand,
		];
		for priority in [Priority::Normal, Priority::High] {
			for kind in kinds.into_iter().rev() {
				let id = id();
				if priority.is_high() {
					queue.promote(&id, (priority, Some(kind)));
				}
				queue
					.push(id, (priority, kind), (Priority::Normal, Some(kind)))
					.unwrap();
			}
		}
		queue.close();
		for priority in [Priority::High, Priority::Normal] {
			for kind in kinds {
				assert_eq!(
					queue.batch(16, Duration::ZERO).await,
					Some(vec![(priority, kind)])
				);
			}
		}
	}

	#[tokio::test]
	async fn promotes_once_and_preserves_fifo() {
		use tg::sync::PushKind;
		let queue = Queue::new(8);
		let first = id();
		queue
			.push(
				first.clone(),
				1,
				(Priority::Normal, Some(PushKind::ShortcutCommand)),
			)
			.unwrap();
		queue
			.push(
				id(),
				2,
				(Priority::Normal, Some(PushKind::ScheduledCommand)),
			)
			.unwrap();
		let order = (Priority::Normal, Some(PushKind::ScheduledCommand));
		queue.promote(&first, order);
		queue.promote(&first, order);
		queue.close();
		assert_eq!(queue.batch(8, Duration::ZERO).await, Some(vec![1, 2]));
		assert!(queue.batch(8, Duration::ZERO).await.is_none());
	}
}
