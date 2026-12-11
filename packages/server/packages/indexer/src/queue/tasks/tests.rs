use {
	crate::{Indexer, IndexerState, queue},
	std::sync::{Arc, Mutex},
};

#[tokio::test]
async fn concurrent_allocators_wait_for_a_durable_reservation() {
	let state = IndexerState {
		available: true,
		enqueues: 0,
		queues: queue::Queues::with_capacity(usize::MAX),
	};
	let state = Arc::new(Mutex::new(state));
	let changed = Arc::new(tokio::sync::Notify::new());
	let mut requests = tokio::task::JoinSet::new();
	for _ in 0..32 {
		let changed = changed.clone();
		let state = state.clone();
		requests.spawn(async move {
			Indexer::allocate_sequence(&state, &changed, queue::Kind::Index).await
		});
	}
	tokio::task::yield_now().await;
	assert!(requests.try_join_next().is_none());
	let reservation = queue::SequenceReservation {
		end: 32,
		kind: queue::Kind::Index,
	};
	state.lock().unwrap().queues.finish_reservation(reservation);
	changed.notify_waiters();
	let mut sequences = std::collections::BTreeSet::new();
	while let Some(result) = requests.join_next().await {
		assert!(sequences.insert(result.unwrap()));
	}
	assert_eq!(sequences, (0..32).collect());
}

fn archive_arg(count: usize) -> tangram_server_core::indexer::EnqueueArg {
	let writes = Vec::from_fn(count, |index| tangram_server_core::archive::Write {
		object: tangram_client::prelude::tg::blob::Id::new(index.to_string().as_bytes()).into(),
		put: [0; 16],
	});
	let archive = tangram_server_core::archive::write::Arg { writes };
	tangram_server_core::indexer::EnqueueArg {
		archive,
		index: tangram_index::write::Arg::default(),
	}
}

/// Assign a request of two archive writes to queues that already hold the given number of writes, and get whether it overflowed, the number of queue items to write, and whether its writes are held in memory.
async fn assign(mut queues: queue::Queues, held: usize) -> (bool, usize, bool) {
	if queues.durable() {
		let reservation = queue::SequenceReservation {
			end: 16,
			kind: queue::Kind::Archive,
		};
		queues.finish_reservation(reservation);
	}
	queues.held = held;
	let state = IndexerState {
		available: true,
		enqueues: 0,
		queues,
	};
	let state = Arc::new(Mutex::new(state));
	let changed = Arc::new(tokio::sync::Notify::new());
	let (assignment, items) =
		Indexer::assign_writes_sequences(&state, &changed, archive_arg(2), usize::MAX)
			.await
			.unwrap();
	let held = state.lock().unwrap().queues.held == held + 2;

	(assignment.overflowed, items.len(), held)
}

#[tokio::test]
async fn assigns_each_cell_of_the_acceptance_table() {
	// A durable queue with room holds the writes and writes them to the cache, and is accepted when either finishes.
	assert_eq!(
		assign(queue::Queues::with_capacity(4), 0).await,
		(false, 1, true)
	);

	// A durable queue without room only writes them to the cache, and is accepted when the write finishes.
	assert_eq!(
		assign(queue::Queues::with_capacity(4), 3).await,
		(true, 1, false)
	);

	// An in-memory queue with room only holds them, and is accepted at once.
	assert_eq!(assign(queue::Queues::new(4), 0).await, (false, 0, true));

	// An in-memory queue without room only writes them to the cache, and is accepted when the write finishes.
	assert_eq!(assign(queue::Queues::new(4), 3).await, (true, 1, false));
}

#[tokio::test]
async fn an_in_memory_queue_records_the_typed_writes_of_a_local_enqueue() {
	let state = IndexerState {
		available: true,
		enqueues: 0,
		queues: queue::Queues::new(usize::MAX),
	};
	let state = Arc::new(Mutex::new(state));
	let changed = Arc::new(tokio::sync::Notify::new());

	// Assign sequences to a local enqueue's archive writes and index writes.
	let write = tangram_server_core::archive::Write {
		object: tangram_client::prelude::tg::blob::Id::new(b"blob").into(),
		put: [0; 16],
	};
	let archive = tangram_server_core::archive::write::Arg {
		writes: vec![write],
	};
	let arg = tangram_server_core::indexer::EnqueueArg {
		archive,
		index: tangram_index::write::Arg::default(),
	};
	let (assignment, items) = Indexer::assign_writes_sequences(&state, &changed, arg, usize::MAX)
		.await
		.unwrap();

	// The queue holds the typed writes, and there is no queue item to write.
	assert!(!assignment.overflowed);
	assert_eq!(assignment.sequences, [(queue::Kind::Archive, 0)]);
	assert_eq!(items.len(), 0);
	let work = state
		.lock()
		.unwrap()
		.queues
		.pop_writes(queue::Kind::Archive, 1)
		.unwrap();
	let queue::Next::Held(work) = work else {
		panic!("expected the held writes");
	};
	let queue::Payload::Writes(queue::Writes::Archive(arg)) = work.payload else {
		panic!("expected the typed archive writes");
	};
	assert_eq!(arg.writes.len(), 1);
}
