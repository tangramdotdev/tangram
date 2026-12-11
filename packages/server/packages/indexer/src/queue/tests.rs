use {
	super::{Kind, Payload, Queue, Queues, SequenceReservation, Work, Writes},
	itertools::Itertools as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
};

fn reserve(queues: &mut Queues, kind: Kind, end: u64) {
	let reservation = SequenceReservation { end, kind };
	queues.finish_reservation(reservation);
}

fn payload(work: &Work) -> &bytes::Bytes {
	match &work.payload {
		Some(Payload::Serialized(payload)) => payload,
		Some(Payload::Writes(_)) => panic!("expected a serialized payload"),
		None => panic!("expected the payload in memory"),
	}
}

fn index_writes(count: usize) -> Writes {
	let writes = Vec::from_fn(count, |_| {
		tangram_index::Write::DeleteCheckout(Box::new(tangram_index::checkout::delete::Arg {
			id: tg::tag::Id::new().into(),
		}))
	});
	Writes::Index(tangram_index::write::Arg { writes })
}

#[test]
fn pops_each_sequence_independently_in_sequence_order() {
	for kind in [Kind::Archive, Kind::Index] {
		let mut queues = Queues::with_memory_limit(usize::MAX);
		queues.insert_serialized_writes(kind, 1, bytes::Bytes::from_static(b"one"));
		queues.insert_serialized_writes(kind, 0, bytes::Bytes::from_static(b"zero"));
		let work = queues.pop_writes(kind).unwrap();
		assert_eq!(work.sequence, 0);
		assert_eq!(payload(&work), &b"zero"[..]);
		let work = queues.pop_writes(kind).unwrap();
		assert_eq!(work.sequence, 1);
		assert_eq!(payload(&work), &b"one"[..]);
		assert!(queues.pop_writes(kind).is_none());
		assert_eq!(queues.memory.used, 0);
	}
}

#[test]
fn keeps_the_queues_separate() {
	let mut queues = Queues::with_memory_limit(usize::MAX);
	queues.insert_serialized_writes(Kind::Archive, 0, bytes::Bytes::from_static(b"archive"));
	assert!(queues.pop_writes(Kind::Index).is_none());
	let work = queues.pop_writes(Kind::Archive).unwrap();
	assert_eq!(payload(&work), &b"archive"[..]);
}

#[test]
fn drops_only_written_payloads_when_over_the_memory_limit() {
	let mut queues = Queues::with_memory_limit(4);
	reserve(&mut queues, Kind::Index, 2);

	// Keep a payload whose write has not finished, even over the memory limit.
	let sequence = queues.try_allocate_sequence(Kind::Index).unwrap();
	queues.insert_serialized_writes(Kind::Index, sequence, bytes::Bytes::from_static(b"zero"));
	let sequence = queues.try_allocate_sequence(Kind::Index).unwrap();
	queues.insert_serialized_writes(Kind::Index, sequence, bytes::Bytes::from_static(b"one"));
	assert_eq!(queues.memory.used, 7);
	assert!(!queues.queue_item_write_finished(Kind::Index, 0));
	assert!(!queues.queue_item_write_finished(Kind::Index, 1));

	// Drop the payload once its write finishes.
	queues.finish_queue_item_write(Kind::Index, 1, true);
	assert_eq!(queues.memory.used, 4);
	queues.finish_queue_item_write(Kind::Index, 0, false);
	assert!(queues.queue_item_write_finished(Kind::Index, 0));
	assert!(queues.queue_item_write_finished(Kind::Index, 1));
	assert_eq!(queues.memory.used, 4);

	// Read the dropped payload from the cache.
	let work = queues.pop_writes(Kind::Index).unwrap();
	assert!(matches!(work.payload, Some(Payload::Serialized(_))));
	let work = queues.pop_writes(Kind::Index).unwrap();
	assert_eq!(work.sequence, 1);
	assert!(work.payload.is_none());
	assert_eq!(queues.memory.used, 0);
	assert!(queues.memory.evictable.is_empty());
}

#[test]
fn advances_the_read_sequence_only_after_contiguous_completions() {
	let mut queue = Queue::new(2, 5);
	queue.complete(4);
	assert_eq!(queue.read_sequence, 2);
	queue.complete(2);
	assert_eq!(queue.read_sequence, 3);
	queue.complete(3);
	assert_eq!(queue.read_sequence, 5);
}

#[test]
fn coalesces_a_million_completions_behind_a_stalled_sequence() {
	let end = 1_000_001;
	let mut queue = Queue::new(0, end);
	for sequence in 1..end {
		queue.complete(sequence);
	}
	assert_eq!(queue.read_sequence, 0);
	assert_eq!(queue.completed.len(), 1);
	assert_eq!(queue.completed.get(&1), Some(&end));
	queue.complete(0);
	assert_eq!(queue.read_sequence, end);
	assert!(queue.completed.is_empty());
}

#[test]
fn completion_ranges_match_individual_completions_in_every_order() {
	for sequences in (10..17).permutations(7) {
		let mut queue = Queue::new(10, 17);
		let mut completed = BTreeSet::new();
		for sequence in sequences {
			completed.insert(sequence);
			for sequence in [sequence, sequence, 9] {
				queue.complete(sequence);
			}
			let read_sequence = (10..17)
				.find(|sequence| !completed.contains(sequence))
				.unwrap_or(17);
			assert_eq!(queue.read_sequence, read_sequence);
			let expected = completed
				.range(read_sequence..)
				.copied()
				.collect::<BTreeSet<_>>();
			let actual = queue
				.completed
				.iter()
				.flat_map(|(&start, &end)| start..end)
				.collect::<BTreeSet<_>>();
			assert_eq!(actual, expected);
			assert!(
				queue
					.completed
					.iter()
					.all(|(&start, &end)| start > read_sequence && start < end)
			);
			assert!(
				queue
					.completed
					.iter()
					.tuple_windows()
					.all(|((_, end), (start, _))| end < start)
			);
		}
	}
}

#[test]
fn completes_the_last_sequences_that_can_be_reserved() {
	let end = u64::try_from(i64::MAX).unwrap();
	let mut queue = Queue::new(end - 3, end);
	queue.complete(end - 1);
	queue.complete(end - 2);
	assert_eq!(queue.read_sequence, end - 3);
	queue.complete(end - 3);
	assert_eq!(queue.read_sequence, end);
	assert!(queue.completed.is_empty());
}

#[test]
fn completes_in_memory_writes_without_queue_items_or_evictions() {
	let mut queues = Queues::new();
	queues.memory.limit = 0;

	// Allocate sequences without a reservation, and record the typed writes, which no queue item write holds back and the memory limit never drops.
	for count in [1, 2, 3] {
		let sequence = queues.try_allocate_sequence(Kind::Index).unwrap();
		assert!(queues.queue_item_write_finished(Kind::Index, sequence));
		queues.insert_typed_writes(sequence, index_writes(count));
	}
	assert!(queues.memory.evictable.is_empty());
	assert_eq!(queues.target_sequences().1, 3);

	// Process and complete each sequence from its typed writes.
	for count in [1, 2, 3] {
		let work = queues.pop_writes(Kind::Index).unwrap();
		let Some(Payload::Writes(Writes::Index(arg))) = &work.payload else {
			panic!("expected the typed index writes");
		};
		assert_eq!(arg.writes.len(), count);
		queues.finish_processing(Kind::Index, work.sequence);
		assert!(queues.processing_finished(Kind::Index, work.sequence));
		queues.complete(Kind::Index, work.sequence);
	}
	assert_eq!(queues.read_sequences().1, 3);
	assert_eq!(queues.memory.used, 0);
}
