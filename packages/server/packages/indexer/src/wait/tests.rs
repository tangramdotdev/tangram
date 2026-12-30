use {
	super::{Indexer, Queue, Request},
	crate::queue::Kind,
	futures::StreamExt as _,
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
async fn one_slot_accepts_later_batches_before_the_first_sequence_completes() {
	let (queue, _) = Queue::with_capacity(Kind::Index, 8, false);
	let (sender, receiver) = tokio::sync::mpsc::channel(1);
	let batches = tokio_stream::wrappers::ReceiverStream::new(receiver)
		.ready_chunks(4)
		.map(std::future::ready)
		.buffer_unordered(1);
	let wait = Indexer::wait_queue(&queue, batches, 4, Duration::from_hours(1));
	tokio::pin!(wait);
	let first = queue.state.lock().unwrap().try_allocate_sequence().unwrap();
	let (a, mut one) = request();
	sender.try_send(a).unwrap();
	assert!(futures::poll!(&mut wait).is_pending());
	let second = queue.state.lock().unwrap().try_allocate_sequence().unwrap();
	let (b, mut two) = request();
	sender.try_send(b).unwrap();
	assert!(futures::poll!(&mut wait).is_pending());
	assert_eq!(sender.capacity(), 1);
	assert!(one.try_recv().is_err());
	let third = queue.state.lock().unwrap().try_allocate_sequence().unwrap();
	queue.state.lock().unwrap().complete(first);
	queue.changed.notify_waiters();
	assert!(futures::poll!(&mut wait).is_pending());
	one.try_recv().unwrap().unwrap();
	assert!(two.try_recv().is_err());
	queue.state.lock().unwrap().complete(second);
	queue.changed.notify_waiters();
	assert!(futures::poll!(&mut wait).is_pending());
	two.try_recv().unwrap().unwrap();
	queue.state.lock().unwrap().complete(third);
}
