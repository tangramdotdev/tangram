use {
	super::{Component, Snapshot, Target, Timing, WaitArg, Writes},
	std::sync::atomic::{AtomicUsize, Ordering},
	tangram_client::prelude::*,
	tg::index::Update,
};

type Receiver = tokio::sync::oneshot::Receiver<tg::Result<Option<Snapshot>>>;

fn request(target: Target, updates: &[Update]) -> (WaitArg, Receiver) {
	let (sender, receiver) = tokio::sync::oneshot::channel();
	(
		WaitArg {
			target,
			updates: updates.iter().copied().collect(),
			want_snapshot: false,
			sender,
			timing: Timing::new(),
		},
		receiver,
	)
}

fn update(
	waits: &mut Vec<(Snapshot, WaitArg)>,
	transaction_id: u64,
	updates: &[Update],
) -> Receiver {
	let snapshot = Snapshot { transaction_id };
	let (request, receiver) = request(Target::Updates(snapshot), updates);
	waits.push((snapshot, request));
	receiver
}

#[tokio::test]
async fn permission_progress_includes_work_enqueued_by_storage() {
	let mut waits = Vec::new();
	let mut receiver = update(
		&mut waits,
		10,
		&[Update::StorageAndMetadata, Update::Permission],
	);
	let pending = std::sync::atomic::AtomicBool::new(false);
	Component::poll_updates(&mut waits, |kind| {
		let pending = &pending;
		async move {
			match kind {
				Update::StorageAndMetadata => {
					tokio::task::yield_now().await;
					pending.store(true, Ordering::Relaxed);
					Ok(None)
				},
				Update::Permission => Ok(pending.load(Ordering::Relaxed).then_some(10)),
				_ => panic!("unexpected usage read"),
			}
		}
	})
	.await
	.unwrap();
	assert!(matches!(
		receiver.try_recv(),
		Err(tokio::sync::oneshot::error::TryRecvError::Empty)
	));
	Component::poll_updates(&mut waits, |_| async { Ok(None) })
		.await
		.unwrap();
	receiver.await.unwrap().unwrap();
}

#[tokio::test]
async fn concurrent_waits_share_reads_and_keep_their_own_cutoffs() {
	let mut waits = Vec::new();
	let receivers = (0..1024)
		.map(|_| update(&mut waits, 10, &Update::ALL))
		.collect::<Vec<_>>();
	let mut later = update(&mut waits, 11, &[Update::Permission]);
	let reads = AtomicUsize::new(0);
	Component::poll_updates(&mut waits, |_| async {
		reads.fetch_add(1, Ordering::Relaxed);
		Ok(Some(11))
	})
	.await
	.unwrap();
	assert_eq!(reads.load(Ordering::Relaxed), 4);
	assert_eq!(waits.len(), 1);
	for receiver in receivers {
		receiver.await.unwrap().unwrap();
	}
	assert!(later.try_recv().is_err());
	Component::poll_updates(&mut waits, |kind| async move {
		assert_eq!(kind, Update::Permission);
		Ok(None)
	})
	.await
	.unwrap();
	later.await.unwrap().unwrap();
	assert!(waits.is_empty());
	Component::poll_updates(&mut waits, |_| async { panic!("unexpected idle read") })
		.await
		.unwrap();
}

#[tokio::test]
async fn waits_finish_independently_for_different_queues() {
	let mut waits = Vec::new();
	let first = update(&mut waits, 10, &[Update::Permission]);
	let mut second = update(
		&mut waits,
		10,
		&[Update::Permission, Update::StorageAndMetadata],
	);
	Component::poll_updates(&mut waits, |kind| async move {
		Ok((kind == Update::StorageAndMetadata).then_some(10))
	})
	.await
	.unwrap();
	first.await.unwrap().unwrap();
	assert!(second.try_recv().is_err());
	Component::poll_updates(&mut waits, |_| async { Ok(None) })
		.await
		.unwrap();
	second.await.unwrap().unwrap();
}

#[tokio::test]
async fn writes_only_wait_for_both_inputs_without_reading_a_snapshot() {
	for first in [true, false] {
		let (request, mut receiver) = request(Target::Writes(Writes::Both), &[]);
		let (sender, _) = tokio::sync::mpsc::channel(1);
		let (a, one) = tokio::sync::oneshot::channel();
		let (b, two) = tokio::sync::oneshot::channel();
		let wait = Component::wait_group(
			vec![request],
			async { one.await.unwrap() },
			async { two.await.unwrap() },
			async { panic!("unexpected snapshot") },
			&sender,
		);
		tokio::pin!(wait);
		let (a, b) = if first { (a, b) } else { (b, a) };
		a.send(Ok(())).unwrap();
		assert!(futures::poll!(&mut wait).is_pending());
		assert!(receiver.try_recv().is_err());
		b.send(Ok(())).unwrap();
		wait.await;
		assert!(receiver.await.unwrap().unwrap().is_none());
	}
}

#[tokio::test]
async fn share_the_snapshot_and_release_writes_before_reading_it() {
	let target = Target::Writes(Writes::Indexers);
	let (writes, mut receiver) = request(target, &[]);
	let (mut first, a) = request(target, &[]);
	let (mut second, b) = request(target, &[]);
	first.want_snapshot = true;
	second.want_snapshot = true;
	let (updates, _updates_receiver) = request(target, &[Update::Permission]);
	let (sender, mut pending) = tokio::sync::mpsc::channel(1);
	let (send, read) = tokio::sync::oneshot::channel();
	let wait = Component::wait_group(
		vec![writes, first, second, updates],
		async { Ok(()) },
		async { Ok(()) },
		async { read.await.unwrap() },
		&sender,
	);
	tokio::pin!(wait);
	assert!(futures::poll!(&mut wait).is_pending());
	assert!(receiver.try_recv().unwrap().unwrap().is_none());
	send.send(Ok(42)).unwrap();
	wait.await;
	for result in [a, b] {
		assert_eq!(
			result.await.unwrap().unwrap(),
			Some(Snapshot { transaction_id: 42 })
		);
	}
	assert_eq!(pending.recv().await.unwrap().0.transaction_id, 42);
}

#[tokio::test]
async fn canceled_and_failed_inputs_release_their_batches() {
	let (sender, _) = tokio::sync::mpsc::channel(1);
	let (canceled, receiver) = request(Target::Writes(Writes::Both), &[]);
	let wait = Component::wait_group(
		vec![canceled],
		std::future::pending(),
		std::future::pending(),
		std::future::pending(),
		&sender,
	);
	tokio::pin!(wait);
	assert!(futures::poll!(&mut wait).is_pending());
	drop(receiver);
	assert!(futures::poll!(&mut wait).is_ready());
	let (failed, receiver) = request(Target::Writes(Writes::Both), &[]);
	Component::wait_group(
		vec![failed],
		async { Err(tg::error!("failed input")) },
		std::future::pending(),
		std::future::pending(),
		&sender,
	)
	.await;
	assert!(receiver.await.unwrap().is_err());
}
