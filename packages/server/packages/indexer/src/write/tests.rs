use {
	super::{ProcessQueue, discard_absent_object_writes, process_queue, uncached_object_puts},
	crate::queue::{Kind, Queue, SequenceReservation, Work, Writes},
	std::{
		collections::BTreeMap,
		sync::{
			Arc,
			atomic::{AtomicUsize, Ordering},
		},
	},
	tangram_futures::task::Stopper,
};

async fn process_after_stop(queue: Queue, overflowed: u64) -> (usize, u64) {
	// Put three sequences' writes in memory and overflow the rest to the cache, and stop before the queue is processed.
	let queue = Arc::new(queue);
	let mut items = BTreeMap::new();
	for index in 0..3 + overflowed {
		let mut state = queue.state.lock().unwrap();
		let sequence = state.try_allocate_sequence().unwrap();
		let arg = tangram_index::write::Arg { writes: Vec::new() };
		if index < 3 {
			let item = state.durable();
			let writes = Writes::Index(arg);
			state.insert_memory_writes(sequence, writes, item);
		} else {
			state.insert_item(sequence);
			state.finish_queue_item_write(sequence);
			items.insert(sequence, bytes::Bytes::from(arg.serialize().unwrap()));
		}
	}
	let stopper = Stopper::new();
	stopper.stop();

	// Process the queue, reading the overflowed writes from the items, and completing each sequence.
	let processed = Arc::new(AtomicUsize::new(0));
	let arg = ProcessQueue {
		batch_size: 1,
		concurrency: 1,
		queue: &queue,
		stopper: &stopper,
	};
	let read = |start, end| {
		let items = items
			.range(start..end)
			.map(|(sequence, payload)| (*sequence, payload.clone()))
			.collect::<Vec<_>>();
		async move { Ok(items) }
	};
	let process = |work: Work| {
		let processed = processed.clone();
		let queue = queue.clone();
		async move {
			processed.fetch_add(1, Ordering::SeqCst);
			queue.state.lock().unwrap().complete(work.sequence);
			Ok(())
		}
	};
	process_queue(arg, read, process).await.unwrap();
	let read_sequence = queue.state.lock().unwrap().read_sequence();

	(processed.load(Ordering::SeqCst), read_sequence)
}

#[tokio::test]
async fn drains_a_queue_that_is_not_durable_with_overflowed_writes_after_the_stop() {
	let (queue, _receiver) = Queue::with_capacity(Kind::Index, 3, false);
	let (processed, read_sequence) = process_after_stop(queue, 2).await;
	assert_eq!(processed, 5);
	assert_eq!(read_sequence, 5);
}

#[tokio::test]
async fn leaves_the_writes_of_a_durable_queue_after_the_stop() {
	let (queue, _receiver) = Queue::with_capacity(Kind::Index, 3, true);
	let reservation = SequenceReservation {
		end: 3,
		kind: Kind::Index,
	};
	queue.state.lock().unwrap().finish_reservation(reservation);
	let (processed, read_sequence) = process_after_stop(queue, 0).await;
	assert_eq!(processed, 1);
	assert_eq!(read_sequence, 1);
}

#[tokio::test]
async fn reads_no_more_queue_items_than_there_are_free_tasks() {
	// Overflow ten sequences' writes to the cache, and stop before the queue is processed.
	let (queue, _receiver) = Queue::with_capacity(Kind::Index, 1, false);
	let queue = Arc::new(queue);
	let mut items = BTreeMap::new();
	for _ in 0..10 {
		let mut state = queue.state.lock().unwrap();
		let sequence = state.try_allocate_sequence().unwrap();
		let arg = tangram_index::write::Arg { writes: Vec::new() };
		state.insert_item(sequence);
		state.finish_queue_item_write(sequence);
		items.insert(sequence, bytes::Bytes::from(arg.serialize().unwrap()));
	}
	let stopper = Stopper::new();
	stopper.stop();

	// Process the queue with a batch size larger than the concurrency, recording the largest range read.
	let largest = Arc::new(AtomicUsize::new(0));
	let processed = Arc::new(AtomicUsize::new(0));
	let arg = ProcessQueue {
		batch_size: 100,
		concurrency: 2,
		queue: &queue,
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
	let process = |work: Work| {
		let processed = processed.clone();
		let queue = queue.clone();
		async move {
			processed.fetch_add(1, Ordering::SeqCst);
			queue.state.lock().unwrap().complete(work.sequence);
			Ok(())
		}
	};
	process_queue(arg, read, process).await.unwrap();

	assert_eq!(processed.load(Ordering::SeqCst), 10);
	assert_eq!(largest.load(Ordering::SeqCst), 2);
}

fn object_id(name: &str) -> tangram_client::object::Id {
	tangram_client::blob::Id::new(name.as_bytes()).into()
}

fn object_write(name: &str, cached: bool) -> tangram_index::Write {
	object_write_with_children(
		name,
		cached,
		tangram_client::object::storage::Set::NODE,
		&[],
	)
}

fn object_write_with_children(
	name: &str,
	cached: bool,
	storage: tangram_client::object::storage::Set,
	children: &[&str],
) -> tangram_index::Write {
	let arg = tangram_index::object::put::Arg {
		account: None,
		cached,
		checkout: None,
		children: children.iter().map(|child| object_id(child)).collect(),
		id: object_id(name),
		metadata: tangram_client::object::Metadata::default(),
		permissions: Vec::new(),
		put: [1; 16],
		storage,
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

fn checkout_write(name: &str) -> tangram_index::Write {
	let arg = tangram_index::checkout::put::Arg {
		dependencies: Vec::new(),
		id: object_id(name).into(),
		put: [1; 16],
		replace: false,
		touched_at: 0,
	};
	tangram_index::Write::PutCheckout(Box::new(arg))
}

fn missing(names: &[&str]) -> std::collections::BTreeSet<(tangram_client::object::Id, [u8; 16])> {
	names
		.iter()
		.map(|name| (object_id(name), [1; 16]))
		.collect()
}

fn kept_and_discarded(
	writes: Vec<tangram_index::Write>,
	missing: &std::collections::BTreeSet<(tangram_client::object::Id, [u8; 16])>,
) -> (
	Vec<Option<tangram_client::object::Id>>,
	Vec<tangram_client::object::Id>,
) {
	let arg = tangram_index::write::Arg { writes };
	let (arg, discarded) = discard_absent_object_writes(arg, missing);
	let kept = arg
		.writes
		.iter()
		.map(|write| match write {
			tangram_index::Write::PutObject(put) => Some(put.id.clone()),
			_ => None,
		})
		.collect();
	let discarded = discarded.into_iter().map(|put| put.id).collect();
	(kept, discarded)
}

#[test]
fn discards_only_the_object_writes_whose_puts_are_missing() {
	// Discard the missing uncached object write, and keep the cached object write, the present uncached object write, and the other writes.
	let writes = vec![
		object_write("a", true),
		object_write("b", false),
		checkout_write("c"),
		object_write("d", false),
	];
	let (kept, discarded) = kept_and_discarded(writes, &missing(&["b"]));
	assert_eq!(kept, [Some(object_id("a")), None, Some(object_id("d"))]);
	assert_eq!(discarded, [object_id("b")]);
}

#[test]
fn keeps_every_write_when_no_object_put_is_missing() {
	let writes = vec![
		object_write("a", true),
		object_write("b", false),
		checkout_write("c"),
	];
	let (kept, discarded) = kept_and_discarded(writes, &missing(&[]));
	assert_eq!(kept, [Some(object_id("a")), Some(object_id("b")), None]);
	assert_eq!(discarded, []);
}

#[test]
fn discards_every_object_write_when_every_object_put_is_missing() {
	// An index write whose object writes are all discarded leaves nothing to apply.
	let writes = vec![object_write("a", false), object_write("b", false)];
	let (kept, discarded) = kept_and_discarded(writes, &missing(&["a", "b"]));
	assert_eq!(kept, []);
	assert_eq!(discarded, [object_id("a"), object_id("b")]);

	// The other writes remain.
	let writes = vec![object_write("a", false), checkout_write("c")];
	let (kept, discarded) = kept_and_discarded(writes, &missing(&["a"]));
	assert_eq!(kept, [None]);
	assert_eq!(discarded, [object_id("a")]);
}

#[test]
fn discards_the_object_writes_whose_stored_subtrees_include_a_discarded_object() {
	// Discard the parent and the grandparent that say that their subtrees are stored, and keep the parent that says that only its node is stored and the sibling.
	let subtree =
		tangram_client::object::storage::Set::NODE | tangram_client::object::storage::Set::SUBTREE;
	let node = tangram_client::object::storage::Set::NODE;
	let writes = vec![
		object_write_with_children("grandparent", false, subtree, &["parent"]),
		object_write_with_children("parent", false, subtree, &["child", "sibling"]),
		object_write_with_children("child", false, subtree, &[]),
		object_write_with_children("sibling", false, subtree, &[]),
		object_write_with_children("node", false, node, &["child"]),
	];
	let (kept, discarded) = kept_and_discarded(writes, &missing(&["child"]));
	assert_eq!(kept, [Some(object_id("sibling")), Some(object_id("node"))]);
	assert_eq!(
		discarded,
		[
			object_id("grandparent"),
			object_id("parent"),
			object_id("child")
		]
	);
}
