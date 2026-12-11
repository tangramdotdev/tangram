use {
	super::{Kind, Next, Payload, SequenceReservation, State, Writes},
	itertools::Itertools as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
};

fn reserve(state: &mut State, end: u64) {
	let reservation = SequenceReservation {
		end,
		kind: Kind::Index,
	};
	state.finish_reservation(reservation);
}

fn index_writes(count: usize) -> Writes {
	let writes = Vec::from_fn(count, |_| {
		tangram_index::Write::DeleteCheckout(Box::new(tangram_index::checkout::delete::Arg {
			id: tg::tag::Id::new().into(),
		}))
	});
	Writes::Index(tangram_index::write::Arg { writes })
}

/// Enqueue a request of index writes as the queue task does: put it in memory if there is room, and otherwise record its queue item, whose write is pending.
fn enqueue(state: &mut State, count: usize) -> (u64, bool) {
	let room = state.has_room(count);
	let sequence = state.try_allocate_sequence().unwrap();
	if room {
		let item = state.durable();
		state.insert_memory_writes(sequence, index_writes(count), item);
	} else {
		state.insert_item(sequence);
	}
	(sequence, room)
}

/// Pop the next writes, and get the sequence in memory or the range of sequences to read from the cache.
fn pop(state: &mut State) -> Option<Result<u64, (u64, u64)>> {
	match state.pop_writes(1024)? {
		Next::Items { end, start } => Some(Err((start, end))),
		Next::Memory(work) => {
			assert!(matches!(work.payload, Payload::Writes(_)));
			Some(Ok(work.sequence))
		},
	}
}

#[test]
fn puts_writes_in_memory_while_there_is_room() {
	let mut state = State::new(4);
	for count in [1, 2] {
		let (_, room) = enqueue(&mut state, count);
		assert!(room);
	}
	assert_eq!(state.memory_count, 3);
	assert_eq!(pop(&mut state), Some(Ok(0)));
	assert_eq!(pop(&mut state), Some(Ok(1)));
	assert_eq!(pop(&mut state), None);
	assert_eq!(state.memory_count, 0);
}

#[test]
fn overflows_to_the_cache_when_there_is_no_room() {
	let mut state = State::new(2);
	let (_, room) = enqueue(&mut state, 2);
	assert!(room);

	// A request that does not fit is written to the cache, and is read once its queue item write finishes.
	let (sequence, room) = enqueue(&mut state, 1);
	assert!(!room);
	assert_eq!(state.memory_count, 2);
	assert_eq!(pop(&mut state), Some(Ok(0)));
	assert_eq!(pop(&mut state), None);
	state.finish_queue_item_write(sequence);
	assert_eq!(pop(&mut state), Some(Err((1, 2))));
}

#[test]
fn puts_a_request_larger_than_the_capacity_in_memory_only_when_the_memory_is_empty() {
	let mut state = State::new(2);
	let (_, room) = enqueue(&mut state, 3);
	assert!(room);
	let (_, room) = enqueue(&mut state, 1);
	assert!(!room);
}

#[test]
fn later_writes_follow_an_overflow_until_the_write_task_catches_up() {
	let mut state = State::new(1);
	enqueue(&mut state, 1);
	let (overflowed, room) = enqueue(&mut state, 1);
	assert!(!room);
	state.finish_queue_item_write(overflowed);

	// Once the writes in memory are popped there is room, but a later request still goes to the cache, behind the overflowed one.
	assert_eq!(pop(&mut state), Some(Ok(0)));
	assert_eq!(state.memory_count, 0);
	let (following, room) = enqueue(&mut state, 1);
	assert!(!room);
	state.finish_queue_item_write(following);

	// Once the write task has taken every overflowed sequence, requests are put in memory again.
	assert_eq!(pop(&mut state), Some(Err((1, 3))));
	let (_, room) = enqueue(&mut state, 1);
	assert!(room);
	assert_eq!(pop(&mut state), Some(Ok(3)));
}

#[test]
fn processes_in_sequence_order_across_memory_and_the_cache() {
	let mut state = State::new(2);
	let mut order = Vec::new();
	for _ in 0..6 {
		let (sequence, room) = enqueue(&mut state, 1);
		if !room {
			state.finish_queue_item_write(sequence);
		}
	}
	while let Some(next) = pop(&mut state) {
		match next {
			Ok(sequence) => order.push(sequence),
			Err((start, end)) => order.extend(start..end),
		}
		enqueue(&mut state, 1);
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
	let mut state = State::new(1);
	state.memory_count = 1;
	let sequences = Vec::from_fn(3, |_| enqueue(&mut state, 1).0);
	state.finish_queue_item_write(sequences[0]);
	state.finish_queue_item_write(sequences[2]);
	assert_eq!(pop(&mut state), Some(Err((0, 1))));
	assert_eq!(pop(&mut state), None);
	state.finish_queue_item_write(sequences[1]);
	assert_eq!(pop(&mut state), Some(Err((1, 3))));
}

#[test]
fn completes_the_absent_items_of_a_read_range() {
	// A durable queue that starts reads its unprocessed sequences from the cache, and a queue item that was deleted after it was processed is expected to be absent.
	let mut state = State::with_durable_sequences(4, 2, 5);
	assert_eq!(pop(&mut state), Some(Err((2, 5))));
	let unexpected = state.complete_absent_items(2, 5, &BTreeSet::from([3]));
	assert_eq!(unexpected, [0; 0]);
	assert_eq!(state.read_sequence(), 3);

	// An overflowed queue item that is absent after its write finished is unexpected, and is completed.
	reserve(&mut state, 6);
	state.memory_count = 4;
	let (sequence, _) = enqueue(&mut state, 1);
	state.finish_queue_item_write(sequence);
	assert_eq!(pop(&mut state), Some(Err((5, 6))));
	let unexpected = state.complete_absent_items(5, 6, &BTreeSet::new());
	assert_eq!(unexpected, [5]);
}

#[test]
fn puts_no_more_writes_in_memory_than_the_capacity_whatever_the_backlog() {
	for durable in [false, true] {
		let mut state = if durable {
			State::with_durable_sequences(16, 0, 0)
		} else {
			State::new(16)
		};
		reserve(&mut state, 100_000);

		// Enqueue a backlog far larger than the capacity while the write task takes a sequence for every ten enqueued, and finish every queue item write.
		for round in 0..100_000 {
			let (sequence, _) = enqueue(&mut state, 1);
			state.finish_queue_item_write(sequence);
			if round % 10 == 0 {
				pop(&mut state);
			}
			assert!(state.memory_count <= 16);
			assert!(state.memory.len() <= 16);
			assert!(state.item_writes.is_empty());
		}
	}
}

#[test]
fn advances_the_read_sequence_only_after_contiguous_completions() {
	let mut state = State::with_durable_sequences(0, 2, 5);
	state.complete(4);
	assert_eq!(state.read_sequence, 2);
	state.complete(2);
	assert_eq!(state.read_sequence, 3);
	state.complete(3);
	assert_eq!(state.read_sequence, 5);
}

#[test]
fn coalesces_a_million_completions_behind_a_stalled_sequence() {
	let end = 1_000_001;
	let mut state = State::with_durable_sequences(0, 0, end);
	for sequence in 1..end {
		state.complete(sequence);
	}
	assert_eq!(state.read_sequence, 0);
	assert_eq!(state.completed.len(), 1);
	assert_eq!(state.completed.get(&1), Some(&end));
	state.complete(0);
	assert_eq!(state.read_sequence, end);
	assert!(state.completed.is_empty());
}

#[test]
fn completion_ranges_match_individual_completions_in_every_order() {
	for sequences in (10..17).permutations(7) {
		let mut state = State::with_durable_sequences(0, 10, 17);
		let mut completed = BTreeSet::new();
		for sequence in sequences {
			completed.insert(sequence);
			for sequence in [sequence, sequence, 9] {
				state.complete(sequence);
			}
			let read_sequence = (10..17)
				.find(|sequence| !completed.contains(sequence))
				.unwrap_or(17);
			assert_eq!(state.read_sequence, read_sequence);
			let expected = completed
				.range(read_sequence..)
				.copied()
				.collect::<BTreeSet<_>>();
			let actual = state
				.completed
				.iter()
				.flat_map(|(&start, &end)| start..end)
				.collect::<BTreeSet<_>>();
			assert_eq!(actual, expected);
			assert!(
				state
					.completed
					.iter()
					.all(|(&start, &end)| start > read_sequence && start < end)
			);
			assert!(
				state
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
	let mut state = State::with_durable_sequences(0, end - 3, end);
	state.complete(end - 1);
	state.complete(end - 2);
	assert_eq!(state.read_sequence, end - 3);
	state.complete(end - 3);
	assert_eq!(state.read_sequence, end);
	assert!(state.completed.is_empty());
}
