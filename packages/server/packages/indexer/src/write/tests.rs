use {
	super::{process_entries, uncached_object_puts},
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

fn object_write(name: &str, cached: bool) -> tangram_index::Write {
	let arg = tangram_index::object::put::Arg {
		account: None,
		cached,
		checkout: None,
		children: std::collections::BTreeSet::new(),
		id: tangram_client::blob::Id::new(name.as_bytes()).into(),
		metadata: tangram_client::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage: tangram_client::object::storage::Set::NODE,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	};
	tangram_index::Write::PutObject(Box::new(arg))
}

#[test]
fn waits_only_for_uncached_object_writes() {
	// An index write whose object writes are all cached waits for nothing, so it is applied without reading the cache.
	let arg = tangram_index::write::Arg {
		writes: vec![object_write("a", true), object_write("b", true)],
	};
	assert!(uncached_object_puts(&arg).is_empty());

	// An index write with an uncached object write waits for that object's put only.
	let arg = tangram_index::write::Arg {
		writes: vec![object_write("a", true), object_write("b", false)],
	};
	let puts = uncached_object_puts(&arg);
	assert_eq!(puts.len(), 1);
	let id: tangram_client::object::Id = tangram_client::blob::Id::new(b"b").into();
	assert!(puts.contains(&(id, [1; 16])));
}
