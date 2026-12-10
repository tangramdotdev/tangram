use {
	crate::{Indexer, IndexerState, queue},
	std::sync::{Arc, Mutex},
};

#[tokio::test]
async fn concurrent_allocators_wait_for_a_durable_reservation() {
	let state = IndexerState {
		available: true,
		enqueues: 0,
		queues: queue::Queues::with_memory_limit(usize::MAX),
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

#[tokio::test]
async fn an_in_memory_queue_records_the_typed_writes_of_a_local_enqueue() {
	let state = IndexerState {
		available: true,
		enqueues: 0,
		queues: queue::Queues::new(),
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
	let (sequences, entries) = Indexer::assign_writes_sequences(&state, &changed, arg)
		.await
		.unwrap();

	// The entry holds the typed writes, and there is no queue item to write.
	assert_eq!(sequences, [(queue::Kind::Archive, 0)]);
	assert_eq!(entries.len(), 0);
	let work = state
		.lock()
		.unwrap()
		.queues
		.pop_entry(queue::Kind::Archive)
		.unwrap();
	let Some(queue::Payload::Writes(queue::Writes::Archive(arg))) = work.payload else {
		panic!("expected the typed archive writes");
	};
	assert_eq!(arg.writes.len(), 1);
}
