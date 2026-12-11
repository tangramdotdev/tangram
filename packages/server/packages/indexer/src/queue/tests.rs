use {
	super::{Kind, Next, Payload, Queue, Queues, SequenceReservation, Writes},
	itertools::Itertools as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
};

fn reserve(queues: &mut Queues, kind: Kind, end: u64) {
	let reservation = SequenceReservation { end, kind };
	queues.finish_reservation(reservation);
}

fn index_writes(count: usize) -> Writes {
	let writes = Vec::from_fn(count, |_| {
		tangram_index::Write::DeleteCheckout(Box::new(tangram_index::checkout::delete::Arg {
			id: tg::tag::Id::new().into(),
		}))
	});
	Writes::Index(tangram_index::write::Arg { writes })
}

/// Enqueue a request of index writes as the queue task does: hold it if there is room, and otherwise record its queue item, whose write is pending.
fn enqueue(queues: &mut Queues, count: usize) -> (u64, bool) {
	let room = queues.has_room(&[Kind::Index], count);
	let sequence = queues.try_allocate_sequence(Kind::Index).unwrap();
	if room {
		let item = queues.durable();
		queues.insert_held_writes(sequence, index_writes(count), item);
	} else {
		queues.insert_item(Kind::Index, sequence);
	}
	(sequence, room)
}

/// Pop the next writes, and get the held sequence or the range of sequences to read from the cache.
fn pop(queues: &mut Queues) -> Option<Result<u64, (u64, u64)>> {
	match queues.pop_writes(Kind::Index, 1024)? {
		Next::Held(work) => {
			assert!(matches!(work.payload, Payload::Writes(_)));
			Some(Ok(work.sequence))
		},
		Next::Items { end, start } => Some(Err((start, end))),
	}
}

#[test]
fn hands_over_writes_while_there_is_room() {
	let mut queues = Queues::new(4);
	for count in [1, 2] {
		let (_, room) = enqueue(&mut queues, count);
		assert!(room);
	}
	assert_eq!(queues.held, 3);
	assert_eq!(pop(&mut queues), Some(Ok(0)));
	assert_eq!(pop(&mut queues), Some(Ok(1)));
	assert_eq!(pop(&mut queues), None);
	assert_eq!(queues.held, 0);
}

#[test]
fn overflows_to_the_cache_when_there_is_no_room() {
	let mut queues = Queues::new(2);
	let (_, room) = enqueue(&mut queues, 2);
	assert!(room);

	// A request that does not fit is written to the cache, and is read once its queue item write finishes.
	let (sequence, room) = enqueue(&mut queues, 1);
	assert!(!room);
	assert_eq!(queues.held, 2);
	assert_eq!(pop(&mut queues), Some(Ok(0)));
	assert_eq!(pop(&mut queues), None);
	queues.finish_queue_item_write(Kind::Index, sequence);
	assert_eq!(pop(&mut queues), Some(Err((1, 2))));
}

#[test]
fn holds_a_request_larger_than_the_capacity_only_when_nothing_else_is_held() {
	let mut queues = Queues::new(2);
	let (_, room) = enqueue(&mut queues, 3);
	assert!(room);
	let (_, room) = enqueue(&mut queues, 1);
	assert!(!room);
}

#[test]
fn later_writes_follow_an_overflow_until_the_write_task_catches_up() {
	let mut queues = Queues::new(1);
	enqueue(&mut queues, 1);
	let (overflowed, room) = enqueue(&mut queues, 1);
	assert!(!room);
	queues.finish_queue_item_write(Kind::Index, overflowed);

	// Once the held writes are popped there is room, but a later request still goes to the cache, behind the overflowed one.
	assert_eq!(pop(&mut queues), Some(Ok(0)));
	assert_eq!(queues.held, 0);
	let (following, room) = enqueue(&mut queues, 1);
	assert!(!room);
	queues.finish_queue_item_write(Kind::Index, following);

	// Once the write task has taken every overflowed sequence, requests are held again.
	assert_eq!(pop(&mut queues), Some(Err((1, 3))));
	let (_, room) = enqueue(&mut queues, 1);
	assert!(room);
	assert_eq!(pop(&mut queues), Some(Ok(3)));
}

#[test]
fn processes_in_sequence_order_across_memory_and_the_cache() {
	let mut queues = Queues::new(2);
	let mut order = Vec::new();
	for _ in 0..6 {
		let (sequence, room) = enqueue(&mut queues, 1);
		if !room {
			queues.finish_queue_item_write(Kind::Index, sequence);
		}
	}
	while let Some(next) = pop(&mut queues) {
		match next {
			Ok(sequence) => order.push(sequence),
			Err((start, end)) => order.extend(start..end),
		}
		enqueue(&mut queues, 1);
		if order.len() > 6 {
			break;
		}
	}
	let sorted = order.iter().copied().sorted().collect::<Vec<_>>();
	assert_eq!(order, sorted);
	assert_eq!(
		order,
		(0..u64::try_from(order.len()).unwrap()).collect::<Vec<_>>()
	);
}

#[test]
fn does_not_read_past_a_pending_queue_item_write() {
	let mut queues = Queues::new(1);
	queues.held = 1;
	let sequences = Vec::from_fn(3, |_| enqueue(&mut queues, 1).0);
	queues.finish_queue_item_write(Kind::Index, sequences[0]);
	queues.finish_queue_item_write(Kind::Index, sequences[2]);
	assert_eq!(pop(&mut queues), Some(Err((0, 1))));
	assert_eq!(pop(&mut queues), None);
	queues.finish_queue_item_write(Kind::Index, sequences[1]);
	assert_eq!(pop(&mut queues), Some(Err((1, 3))));
}

#[test]
fn completes_the_absent_items_of_a_read_range() {
	// A durable queue that starts reads its unprocessed sequences from the cache, and a queue item that was deleted after it was processed is expected to be absent.
	let mut indexer = tangram_index::indexer::Indexer::new(tg::indexer::Id::new());
	indexer.index_read_sequence = 2;
	indexer.index_write_sequence = 5;
	let mut queues = Queues::with_indexer(&indexer, 4);
	assert_eq!(pop(&mut queues), Some(Err((2, 5))));
	let unexpected = queues.complete_absent_items(Kind::Index, 2, 5, &BTreeSet::from([3]));
	assert_eq!(unexpected, [0; 0]);
	assert_eq!(queues.read_sequences().1, 3);

	// An overflowed queue item that is absent after its write finished is unexpected, and is completed.
	reserve(&mut queues, Kind::Index, 6);
	queues.held = 4;
	let (sequence, _) = enqueue(&mut queues, 1);
	queues.finish_queue_item_write(Kind::Index, sequence);
	assert_eq!(pop(&mut queues), Some(Err((5, 6))));
	let unexpected = queues.complete_absent_items(Kind::Index, 5, 6, &BTreeSet::new());
	assert_eq!(unexpected, [5]);
}

#[test]
fn holds_no_more_writes_than_the_capacity_whatever_the_backlog() {
	for durable in [false, true] {
		let mut queues = if durable {
			Queues::with_capacity(16)
		} else {
			Queues::new(16)
		};
		reserve(&mut queues, Kind::Index, 100_000);

		// Enqueue a backlog far larger than the capacity while the write task takes a sequence for every ten enqueued, and finish every queue item write.
		for round in 0..100_000 {
			let (sequence, _) = enqueue(&mut queues, 1);
			queues.finish_queue_item_write(Kind::Index, sequence);
			if round % 10 == 0 {
				pop(&mut queues);
			}
			assert!(queues.held <= 16);
			assert!(queues.index.held.len() <= 16);
			assert!(queues.index.item_writes.is_empty());
		}
	}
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
