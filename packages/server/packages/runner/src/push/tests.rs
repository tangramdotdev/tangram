use {super::*, std::collections::BinaryHeap};

#[test]
fn pending_orders_by_priority_then_fifo_sequence() {
	let make = |priority: Priority, sequence: u64| Pending {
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
	};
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
