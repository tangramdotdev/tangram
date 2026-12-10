use {
	super::process_entries,
	crate::{
		IndexerState,
		queue::{Kind, Queues, SequenceReservation},
	},
	std::sync::{
		Arc, Mutex,
		atomic::{AtomicUsize, Ordering},
	},
	tangram_futures::task::Stopper,
};

async fn process_after_stop(queues: Queues) -> (usize, u64) {
	// Insert entries, and stop before the queue is processed.
	let state = IndexerState {
		available: false,
		enqueues: 0,
		queues,
	};
	let state = Arc::new(Mutex::new(state));
	for _ in 0..3 {
		let mut state = state.lock().unwrap();
		let sequence = state.queues.try_allocate_sequence(Kind::Index).unwrap();
		let writes = crate::queue::Writes::Index(tangram_index::write::Arg { writes: Vec::new() });
		if state.queues.durable() {
			state.queues.insert_serialized_entry(
				Kind::Index,
				sequence,
				bytes::Bytes::from_static(b"entry"),
			);
		} else {
			state.queues.insert_writes_entry(sequence, writes);
		}
	}
	let changed = Arc::new(tokio::sync::Notify::new());
	let stopper = Stopper::new();
	stopper.stop();

	// Process the queue, completing each entry.
	let processed = Arc::new(AtomicUsize::new(0));
	process_entries(Kind::Index, &state, &changed, &stopper, 1, |work| {
		let processed = processed.clone();
		let state = state.clone();
		async move {
			processed.fetch_add(1, Ordering::SeqCst);
			state
				.lock()
				.unwrap()
				.queues
				.complete(Kind::Index, work.sequence);
			Ok(())
		}
	})
	.await
	.unwrap();
	let read_sequence = state.lock().unwrap().queues.read_sequences().1;

	(processed.load(Ordering::SeqCst), read_sequence)
}

#[tokio::test]
async fn drains_an_in_memory_queue_after_the_stop() {
	let (processed, read_sequence) = process_after_stop(Queues::new()).await;
	assert_eq!(processed, 3);
	assert_eq!(read_sequence, 3);
}

#[tokio::test]
async fn leaves_the_entries_of_a_durable_queue_after_the_stop() {
	let mut queues = Queues::with_memory_limit(usize::MAX);
	let reservation = SequenceReservation {
		end: 3,
		kind: Kind::Index,
	};
	queues.finish_reservation(reservation);
	let (processed, read_sequence) = process_after_stop(queues).await;
	assert_eq!(processed, 1);
	assert_eq!(read_sequence, 1);
}
