use {
	super::*,
	std::future::pending,
	tokio::sync::{Notify, oneshot},
};

#[tokio::test]
async fn startup_waits_for_recovery_and_reports_its_error() {
	let stopper = Stopper::new();
	let (ready, mut receiver) = oneshot::channel();
	let loaded = Notify::new();
	let start = || async {
		loaded.notified().await;
		Err(tg::error!("failed to recover"))
	};
	let task = Component::scheduler_task(start, &stopper, Duration::ZERO, ready);
	tokio::pin!(task);
	assert!(futures::poll!(&mut task).is_pending());
	assert!(matches!(
		receiver.try_recv(),
		Err(oneshot::error::TryRecvError::Empty)
	));
	loaded.notify_one();
	task.await;
	assert!(receiver.await.unwrap().is_err());
}

#[tokio::test]
async fn shutdown_interrupts_recovery_after_a_scheduler_failure() {
	let stopper = Stopper::new();
	let (ready, receiver) = oneshot::channel();

	// Fail the first scheduler and block its replacement in recovery.
	let recovery = Notify::new();
	let mut first = Some(Owned {
		available: Arc::new(AtomicBool::new(true)),
		request: Task::spawn(|_| pending()),
		task: Task::spawn(|_| async { Err(tg::error!("the scheduler failed")) }),
	});
	let start = || {
		let first = first.take();
		let recovery = &recovery;
		async move {
			if let Some(owned) = first {
				return Ok(owned);
			}
			recovery.notify_one();
			pending().await
		}
	};
	let task = Component::scheduler_task(start, &stopper, Duration::ZERO, ready);
	tokio::pin!(task);
	tokio::select! {
		() = &mut task => panic!("the scheduler stopped before recovery"),
		() = recovery.notified() => {},
	}
	receiver.await.unwrap().unwrap();

	// Stop without releasing recovery.
	stopper.stop();
	assert!(futures::poll!(&mut task).is_ready());
}
