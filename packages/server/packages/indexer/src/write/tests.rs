use {
	super::{ProcessQueue, process_queue, uncached_object_puts},
	crate::{
		IndexerState,
		queue::{Kind, Queues, SequenceReservation, Writes},
	},
	std::{
		collections::BTreeMap,
		sync::{
			Arc, Mutex,
			atomic::{AtomicUsize, Ordering},
		},
	},
	tangram_futures::task::Stopper,
};

async fn process_after_stop(queues: Queues, overflowed: u64) -> (usize, u64) {
	// Hold three sequences' writes and overflow the rest to the cache, and stop before the queue is processed.
	let state = IndexerState {
		available: false,
		enqueues: 0,
		queues,
	};
	let state = Arc::new(Mutex::new(state));
	let mut items = BTreeMap::new();
	for index in 0..3 + overflowed {
		let mut state = state.lock().unwrap();
		let sequence = state.queues.try_allocate_sequence(Kind::Index).unwrap();
		let arg = tangram_index::write::Arg { writes: Vec::new() };
		if index < 3 {
			let item = state.queues.durable();
			let writes = Writes::Index(arg);
			state.queues.insert_held_writes(sequence, writes, item);
		} else {
			state.queues.insert_item(Kind::Index, sequence);
			state.queues.finish_queue_item_write(Kind::Index, sequence);
			items.insert(sequence, bytes::Bytes::from(arg.serialize().unwrap()));
		}
	}
	let changed = Arc::new(tokio::sync::Notify::new());
	let stopper = Stopper::new();
	stopper.stop();

	// Process the queue, reading the overflowed writes from the items, and completing each sequence.
	let processed = Arc::new(AtomicUsize::new(0));
	let queue = ProcessQueue {
		batch_size: 1,
		changed: &changed,
		concurrency: 1,
		kind: Kind::Index,
		state: &state,
		stopper: &stopper,
	};
	let read = |start, end| {
		let items = items
			.range(start..end)
			.map(|(sequence, payload)| (*sequence, payload.clone()))
			.collect::<Vec<_>>();
		async move { Ok(items) }
	};
	let process = |work: crate::queue::Work| {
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
	};
	process_queue(queue, read, process).await.unwrap();
	let read_sequence = state.lock().unwrap().queues.read_sequences().1;

	(processed.load(Ordering::SeqCst), read_sequence)
}

#[tokio::test]
async fn drains_an_in_memory_queue_with_overflowed_writes_after_the_stop() {
	let (processed, read_sequence) = process_after_stop(Queues::new(3), 2).await;
	assert_eq!(processed, 5);
	assert_eq!(read_sequence, 5);
}

#[tokio::test]
async fn leaves_the_writes_of_a_durable_queue_after_the_stop() {
	let mut queues = Queues::with_capacity(3);
	let reservation = SequenceReservation {
		end: 3,
		kind: Kind::Index,
	};
	queues.finish_reservation(reservation);
	let (processed, read_sequence) = process_after_stop(queues, 0).await;
	assert_eq!(processed, 1);
	assert_eq!(read_sequence, 1);
}

#[tokio::test]
async fn reads_no_more_queue_items_than_there_are_free_tasks() {
	// Overflow ten sequences' writes to the cache, and stop before the queue is processed.
	let state = IndexerState {
		available: false,
		enqueues: 0,
		queues: Queues::new(1),
	};
	let state = Arc::new(Mutex::new(state));
	let mut items = BTreeMap::new();
	for _ in 0..10 {
		let mut state = state.lock().unwrap();
		let sequence = state.queues.try_allocate_sequence(Kind::Index).unwrap();
		let arg = tangram_index::write::Arg { writes: Vec::new() };
		state.queues.insert_item(Kind::Index, sequence);
		state.queues.finish_queue_item_write(Kind::Index, sequence);
		items.insert(sequence, bytes::Bytes::from(arg.serialize().unwrap()));
	}
	let changed = Arc::new(tokio::sync::Notify::new());
	let stopper = Stopper::new();
	stopper.stop();

	// Process the queue with a batch size larger than the concurrency, recording the largest range read.
	let largest = Arc::new(AtomicUsize::new(0));
	let processed = Arc::new(AtomicUsize::new(0));
	let queue = ProcessQueue {
		batch_size: 100,
		changed: &changed,
		concurrency: 2,
		kind: Kind::Index,
		state: &state,
		stopper: &stopper,
	};
	let read = |start: u64, end: u64| {
		largest.fetch_max(usize::try_from(end - start).unwrap(), Ordering::SeqCst);
		let items = items
			.range(start..end)
			.map(|(sequence, payload)| (*sequence, payload.clone()))
			.collect::<Vec<_>>();
		async move { Ok(items) }
	};
	let process = |work: crate::queue::Work| {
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
	};
	process_queue(queue, read, process).await.unwrap();

	assert_eq!(processed.load(Ordering::SeqCst), 10);
	assert_eq!(largest.load(Ordering::SeqCst), 2);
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
