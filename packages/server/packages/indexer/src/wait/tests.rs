use {
	super::{Indexer, Queue, Request},
	crate::queue::Kind,
	std::time::{Duration, Instant},
	tangram_client::prelude::*,
};

fn request() -> (Request, tokio::sync::oneshot::Receiver<tg::Result<()>>) {
	let (sender, receiver) = tokio::sync::oneshot::channel();
	let request = Request {
		id: "wait".into(),
		phase_started: Instant::now(),
		span: tracing::Span::none(),
		sender,
	};
	(request, receiver)
}

#[tokio::test]
async fn later_batches_keep_their_own_write_snapshots() {
	let (queue, _) = Queue::with_capacity(Kind::Index, 8, false);
	let first = queue.state.lock().unwrap().try_allocate_sequence().unwrap();
	let (a, one) = request();
	let first_batch = Indexer::wait_queue(&queue, vec![a], Duration::from_hours(1));
	tokio::pin!(first_batch);
	assert!(futures::poll!(&mut first_batch).is_pending());
	let second = queue.state.lock().unwrap().try_allocate_sequence().unwrap();
	let (b, mut two) = request();
	let second_batch = Indexer::wait_queue(&queue, vec![b], Duration::from_hours(1));
	tokio::pin!(second_batch);
	assert!(futures::poll!(&mut second_batch).is_pending());
	queue.state.lock().unwrap().complete(first);
	queue.changed.notify_waiters();
	assert!(futures::poll!(&mut first_batch).is_ready());
	one.await.unwrap().unwrap();
	assert!(futures::poll!(&mut second_batch).is_pending());
	assert!(two.try_recv().is_err());
	queue.state.lock().unwrap().complete(second);
	queue.changed.notify_waiters();
	assert!(futures::poll!(&mut second_batch).is_ready());
	two.await.unwrap().unwrap();
}
