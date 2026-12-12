use {super::*, std::collections::BinaryHeap};

#[test]
fn pending_orders_by_priority_then_fifo_sequence() {
	let mut heap = BinaryHeap::new();
	heap.push(Reverse(make(Priority::ShortcutCommand, 0)));
	heap.push(Reverse(make(Priority::ShortcutOutcome, 1)));
	heap.push(Reverse(make(Priority::ScheduledOutcome, 2)));
	heap.push(Reverse(make(Priority::ScheduledCommand, 3)));
	heap.push(Reverse(make(Priority::ScheduledOutcome, 4)));
	heap.push(Reverse(make(Priority::ShortcutCommand, 5)));

	let mut popped = Vec::new();
	while let Some(Reverse(item)) = heap.pop() {
		popped.push((item.priority, item.sequence));
	}
	assert_eq!(
		popped,
		vec![
			(Priority::ScheduledCommand, 3),
			(Priority::ScheduledOutcome, 2),
			(Priority::ScheduledOutcome, 4),
			(Priority::ShortcutOutcome, 1),
			(Priority::ShortcutCommand, 0),
			(Priority::ShortcutCommand, 5),
		]
	);
}

#[test]
fn shared_submissions_do_not_wait_for_a_worker() {
	let queue = Queue::new(Some(1));
	let mut state = queue.inner.state.lock().unwrap();
	state.active = 1;
	state.enqueue(make(Priority::ScheduledCommand, 0));
	let mut item = make(Priority::ShortcutOutcome, 1);
	let Kind::Persisted(entry) = &mut item.kind else {
		unreachable!()
	};
	entry.push.join = tg::sync::Join::Runner(tg::runner::Id::new());
	state.enqueue(item);
	assert_eq!(state.next(Some(1)).unwrap().0.sequence, 1);
	assert!(state.next(Some(1)).is_none());
	state.active = 0;
	assert_eq!(state.next(Some(1)).unwrap().0.sequence, 0);
}

fn make(priority: Priority, sequence: u64) -> Pending {
	Pending {
		kind: Kind::Persisted(Persisted {
			done: None,
			push: tangram_index::runner::push::Push {
				principal: None,
				created_at: 0,
				join: tg::sync::Join::Process(tg::sync::join::Process {
					id: tg::process::Id::new(),
					kind: tg::sync::join::Kind::Outcome,
				}),
				location: tg::Location::Remote(tg::location::Remote {
					name: "default".to_owned(),
					region: None,
				}),
				objects: Vec::new(),
			},
			session: None,
		}),
		priority,
		sequence,
	}
}
