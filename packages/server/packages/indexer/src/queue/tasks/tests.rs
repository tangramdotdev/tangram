use {
	crate::{
		Indexer,
		queue::{self, Queue},
	},
	std::sync::Arc,
	tangram_client::prelude::*,
};

fn reserve(queue: &Queue, end: u64) {
	let reservation = queue::SequenceReservation {
		end,
		kind: queue.kind,
	};
	queue.state.lock().unwrap().finish_reservation(reservation);
	queue.changed.notify_waiters();
}

fn archive_writes(count: usize) -> queue::Writes {
	let writes = Vec::from_fn(count, |index| tangram_server_core::archive::Write {
		object: tg::blob::Id::new(index.to_string().as_bytes()).into(),
		put: [0; 16],
	});
	queue::Writes::Archive(tangram_server_core::archive::write::Arg { writes })
}

fn index_writes(count: usize) -> queue::Writes {
	let writes = Vec::from_fn(count, |_| {
		tangram_index::Write::DeleteCheckout(Box::new(tangram_index::checkout::delete::Arg {
			id: tg::tag::Id::new().into(),
		}))
	});
	queue::Writes::Index(tangram_index::write::Arg { writes })
}

#[tokio::test]
async fn concurrent_allocators_wait_for_a_durable_reservation() {
	let (queue, _receiver) = Queue::with_capacity(queue::Kind::Index, usize::MAX, true);
	let queue = Arc::new(queue);
	let mut requests = tokio::task::JoinSet::new();
	for _ in 0..32 {
		let queue = queue.clone();
		requests.spawn(async move { Indexer::allocate_sequence(&queue).await });
	}
	tokio::task::yield_now().await;
	assert!(requests.try_join_next().is_none());
	reserve(&queue, 32);
	let mut sequences = std::collections::BTreeSet::new();
	while let Some(result) = requests.join_next().await {
		assert!(sequences.insert(result.unwrap()));
	}
	assert_eq!(sequences, (0..32).collect());
}

/// Assign a request of two archive writes to a queue whose memory already has the given number of writes, and get whether it overflowed, the number of queue items to write, and whether its writes are in memory.
async fn assign(durable: bool, memory_count: usize) -> (bool, usize, bool) {
	let (queue, _receiver) = Queue::with_capacity(queue::Kind::Archive, 4, durable);
	if durable {
		reserve(&queue, 16);
	}
	queue.state.lock().unwrap().memory_count = memory_count;
	let (assignment, items) =
		Indexer::assign_writes_sequences(&queue, archive_writes(2), usize::MAX)
			.await
			.unwrap();
	let memory = queue.state.lock().unwrap().memory_count == memory_count + 2;

	(assignment.overflowed, items.len(), memory)
}

#[tokio::test]
async fn assigns_each_cell_of_the_acceptance_table() {
	// A durable queue with room puts the writes in memory and writes them to the cache, and is accepted when either finishes.
	assert_eq!(assign(true, 0).await, (false, 1, true));

	// A durable queue without room only writes them to the cache, and is accepted when the write finishes.
	assert_eq!(assign(true, 3).await, (true, 1, false));

	// A queue that is not durable with room only puts them in memory, and is accepted at once.
	assert_eq!(assign(false, 0).await, (false, 0, true));

	// A queue that is not durable without room only writes them to the cache, and is accepted when the write finishes.
	assert_eq!(assign(false, 3).await, (true, 1, false));
}

#[tokio::test]
async fn a_queue_that_is_not_durable_puts_the_typed_writes_of_a_local_enqueue_in_memory() {
	let (queue, _receiver) = Queue::with_capacity(queue::Kind::Archive, usize::MAX, false);

	// Assign a sequence to a local enqueue's archive writes.
	let (assignment, items) =
		Indexer::assign_writes_sequences(&queue, archive_writes(1), usize::MAX)
			.await
			.unwrap();

	// The queue's memory has the typed writes, and there is no queue item to write.
	assert!(!assignment.overflowed);
	assert_eq!(assignment.sequences, [0]);
	assert_eq!(items.len(), 0);
	let work = queue.state.lock().unwrap().pop_writes(1).unwrap();
	let queue::Next::Memory(work) = work else {
		panic!("expected the writes in memory");
	};
	let queue::Payload::Writes(queue::Writes::Archive(arg)) = work.payload else {
		panic!("expected the typed archive writes");
	};
	assert_eq!(arg.writes.len(), 1);
}

#[tokio::test]
async fn a_full_queue_does_not_overflow_the_other_queue() {
	let (archive, _archive_receiver) = Queue::with_capacity(queue::Kind::Archive, 2, false);
	let (index, _index_receiver) = Queue::with_capacity(queue::Kind::Index, 2, false);

	// Fill the archive queue's memory, so that its next writes overflow to the cache.
	let (assignment, _) = Indexer::assign_writes_sequences(&archive, archive_writes(2), usize::MAX)
		.await
		.unwrap();
	assert!(!assignment.overflowed);
	let (assignment, items) =
		Indexer::assign_writes_sequences(&archive, archive_writes(1), usize::MAX)
			.await
			.unwrap();
	assert!(assignment.overflowed);
	assert_eq!(items.len(), 1);

	// The index queue's writes still go to its memory, because its capacity and memory are its own.
	let (assignment, items) = Indexer::assign_writes_sequences(&index, index_writes(2), usize::MAX)
		.await
		.unwrap();
	assert!(!assignment.overflowed);
	assert_eq!(items.len(), 0);
	assert_eq!(index.state.lock().unwrap().memory_count, 2);
}
