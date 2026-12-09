use {
	futures::stream::{self, Stream},
	std::{
		collections::VecDeque,
		sync::{Arc, Mutex},
		time::Duration,
	},
	tangram_client::prelude::*,
};

pub(super) struct Sender<T> {
	inner: Arc<Inner<T>>,
}

pub(super) struct Receiver<T> {
	inner: Arc<Inner<T>>,
}

struct Inner<T> {
	capacity: Option<usize>,
	capacity_notify: tokio::sync::Notify,
	notify: tokio::sync::Notify,
	state: Mutex<State<T>>,
}

struct State<T> {
	closed: bool,
	high: VecDeque<T>,
	normal: VecDeque<T>,
	senders: usize,
}

pub(super) fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
	channel(None)
}

pub(super) fn bounded<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
	channel(Some(capacity.max(1)))
}

impl<T> Sender<T> {
	pub fn force_send(&self, priority: tg::sync::Priority, item: T) -> Result<(), T> {
		let mut state = self.inner.state.lock().unwrap();
		if state.closed {
			return Err(item);
		}
		match priority {
			tg::sync::Priority::High => state.high.push_back(item),
			tg::sync::Priority::Normal => state.normal.push_back(item),
		}
		drop(state);
		self.inner.notify.notify_waiters();

		Ok(())
	}

	pub async fn send(&self, priority: tg::sync::Priority, item: T) -> Result<(), T> {
		loop {
			let notified = self.inner.capacity_notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			{
				let mut state = self.inner.state.lock().unwrap();
				if state.closed {
					return Err(item);
				}
				let len = state.high.len() + state.normal.len();
				// High priority items bypass normal backpressure so urgent reads are never blocked behind bulk pushes.
				let allowed =
					priority.is_high() || self.inner.capacity.is_none_or(|capacity| len < capacity);
				if allowed {
					match priority {
						tg::sync::Priority::High => state.high.push_back(item),
						tg::sync::Priority::Normal => state.normal.push_back(item),
					}
					drop(state);
					self.inner.notify.notify_waiters();
					return Ok(());
				}
			}
			notified.await;
		}
	}

	pub fn close(&self) {
		self.inner.state.lock().unwrap().closed = true;
		self.inner.notify.notify_waiters();
		self.inner.capacity_notify.notify_waiters();
	}
}

impl<T: Send + 'static> Receiver<T> {
	pub fn into_batch_stream(
		self,
		batch_size: usize,
		batch_timeout: Duration,
	) -> impl Stream<Item = Vec<T>> {
		let batch_size = batch_size.max(1);
		stream::unfold(self, move |receiver| async move {
			let batch = receiver.recv_batch(batch_size, batch_timeout).await?;
			Some((batch, receiver))
		})
	}

	async fn recv_batch(&self, batch_size: usize, batch_timeout: Duration) -> Option<Vec<T>> {
		let (priority, mut batch) = loop {
			let notified = self.inner.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			{
				let mut state = self.inner.state.lock().unwrap();
				if let Some((priority, items)) = Self::drain_highest(&mut state, batch_size) {
					drop(state);
					self.inner.capacity_notify.notify_waiters();
					break (priority, items);
				}
				if state.closed {
					return None;
				}
			}
			notified.await;
		};

		// Flush high priority batches immediately without waiting for the batch timeout.
		if priority.is_high() || batch.len() >= batch_size || batch_timeout.is_zero() {
			return Some(batch);
		}

		let deadline = tokio::time::Instant::now() + batch_timeout;
		while batch.len() < batch_size {
			let notified = self.inner.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			let (drained_count, should_flush) = {
				let mut state = self.inner.state.lock().unwrap();
				// If a high priority item arrived, flush the current normal batch immediately so the next batch serves it.
				if state.high.is_empty() {
					let remaining = batch_size - batch.len();
					let drained = Self::drain_queue(&mut state.normal, remaining);
					let count = drained.len();
					batch.extend(drained);
					(count, batch.len() >= batch_size || state.closed)
				} else {
					(0, true)
				}
			};
			if drained_count > 0 {
				self.inner.capacity_notify.notify_waiters();
			}
			if should_flush {
				break;
			}
			if tokio::time::timeout_at(deadline, notified).await.is_err() {
				break;
			}
		}

		Some(batch)
	}

	fn drain_highest(state: &mut State<T>, max: usize) -> Option<(tg::sync::Priority, Vec<T>)> {
		if !state.high.is_empty() {
			let items = Self::drain_queue(&mut state.high, max);
			return Some((tg::sync::Priority::High, items));
		}
		if !state.normal.is_empty() {
			let items = Self::drain_queue(&mut state.normal, max);
			return Some((tg::sync::Priority::Normal, items));
		}
		None
	}

	fn drain_queue(queue: &mut VecDeque<T>, max: usize) -> Vec<T> {
		let count = queue.len().min(max);
		let mut items = Vec::with_capacity(count);
		for _ in 0..count {
			items.push(queue.pop_front().unwrap());
		}
		items
	}
}

impl<T> Clone for Sender<T> {
	fn clone(&self) -> Self {
		self.inner.state.lock().unwrap().senders += 1;
		Self {
			inner: self.inner.clone(),
		}
	}
}

impl<T> Drop for Sender<T> {
	fn drop(&mut self) {
		let closed = {
			let mut state = self.inner.state.lock().unwrap();
			state.senders = state.senders.saturating_sub(1);
			if state.senders == 0 {
				state.closed = true;
				true
			} else {
				false
			}
		};
		if closed {
			self.inner.notify.notify_waiters();
			self.inner.capacity_notify.notify_waiters();
		}
	}
}

impl<T> Drop for Receiver<T> {
	fn drop(&mut self) {
		{
			let mut state = self.inner.state.lock().unwrap();
			state.closed = true;
			state.high.clear();
			state.normal.clear();
		}
		self.inner.notify.notify_waiters();
		self.inner.capacity_notify.notify_waiters();
	}
}

fn channel<T>(capacity: Option<usize>) -> (Sender<T>, Receiver<T>) {
	let state = State {
		closed: false,
		high: VecDeque::new(),
		normal: VecDeque::new(),
		senders: 1,
	};
	let inner = Arc::new(Inner {
		capacity,
		capacity_notify: tokio::sync::Notify::new(),
		notify: tokio::sync::Notify::new(),
		state: Mutex::new(state),
	});
	let sender = Sender {
		inner: inner.clone(),
	};
	let receiver = Receiver { inner };

	(sender, receiver)
}

#[cfg(test)]
mod tests {
	use {super::*, futures::StreamExt as _};

	#[tokio::test]
	async fn high_priority_preempts_normal_queue() {
		let (sender, receiver) = unbounded::<&str>();
		sender.force_send(tg::sync::Priority::Normal, "n0").unwrap();
		sender.force_send(tg::sync::Priority::Normal, "n1").unwrap();
		sender.force_send(tg::sync::Priority::High, "h0").unwrap();
		drop(sender);

		let batches = receiver
			.into_batch_stream(2, Duration::from_secs(10))
			.collect::<Vec<_>>()
			.await;
		assert_eq!(batches, vec![vec!["h0"], vec!["n0", "n1"]]);
	}

	#[tokio::test]
	async fn high_priority_flushes_without_waiting_for_batch_timeout() {
		let (sender, receiver) = bounded::<&str>(1);
		sender.send(tg::sync::Priority::Normal, "n0").await.unwrap();
		// High priority bypasses normal backpressure even when the normal queue is at capacity.
		sender.send(tg::sync::Priority::High, "h0").await.unwrap();
		drop(sender);

		let start = tokio::time::Instant::now();
		let mut stream = Box::pin(receiver.into_batch_stream(8, Duration::from_secs(10)));
		let first = stream.next().await.unwrap();
		assert_eq!(first, vec!["h0"]);
		assert!(start.elapsed() < Duration::from_secs(1));
		let second = stream.next().await.unwrap();
		assert_eq!(second, vec!["n0"]);
	}

	#[tokio::test]
	async fn dropping_receiver_wakes_blocked_sender() {
		let (sender, receiver) = bounded::<&str>(1);
		sender.send(tg::sync::Priority::Normal, "n0").await.unwrap();
		let send = tokio::spawn(async move { sender.send(tg::sync::Priority::Normal, "n1").await });
		tokio::task::yield_now().await;
		drop(receiver);
		assert_eq!(send.await.unwrap(), Err("n1"));
	}
}
