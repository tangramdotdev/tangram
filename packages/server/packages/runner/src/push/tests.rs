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
	let sync = tg::Nonce::new();
	entry.push.nonce = sync;
	entry.push.principal = Some(tg::Principal::Process(tg::process::Id::new()));
	state.enqueue(item);
	assert!(state.next(Some(1)).is_none());
	state.sync = Some(sync);
	assert_eq!(state.next(Some(1)).unwrap().0.sequence, 1);
	assert!(state.next(Some(1)).is_none());
	state.active = 0;
	assert_eq!(state.next(Some(1)).unwrap().0.sequence, 0);
}

#[tokio::test]
async fn retry_only_failed_or_unconfirmed_roots() {
	let principal = tg::Principal::Process(tg::process::Id::new());
	let objects = [b"a", b"b", b"c"].map(|bytes| {
		tg::node::Arg::new(
			tg::object::Id::from(tg::blob::Id::new(bytes)),
			vec![tg::file::Id::new(bytes).into()],
		)
	});
	let (sender, mut receiver) = mpsc::channel(3);
	let submit = Queue::submit_roots(
		&objects,
		&principal,
		tg::sync::PushKind::ScheduledOutcome,
		|| Ok(sender.clone()),
	);
	let remote = async {
		for (index, object) in objects.iter().enumerate() {
			let submission = receiver.recv().await.unwrap();
			assert_eq!(submission.root.node, object.clone().map(tg::Id::from));
			match index {
				0 => submission.completion.send(Ok(())).unwrap(),
				1 => submission
					.completion
					.send(Err(tg::error!("the root failed")))
					.unwrap(),
				_ => drop(submission),
			}
		}
		let mut expected = std::collections::BTreeSet::from(
			[1, 2].map(|index| objects[index].clone().map(tg::Id::from)),
		);
		while !expected.is_empty() {
			let submission = receiver.recv().await.unwrap();
			assert!(expected.remove(&submission.root.node));
			submission.completion.send(Ok(())).unwrap();
		}
	};
	let (result, ()) = tokio::join!(submit, remote);
	result.unwrap();
	assert!(receiver.is_empty());
}

fn make(priority: Priority, sequence: u64) -> Pending {
	Pending {
		kind: Kind::Persisted(Persisted {
			done: None,
			push: tangram_index::runner::push::Push {
				principal: None,
				created_at: 0,
				nonce: tg::Nonce::new(),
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
