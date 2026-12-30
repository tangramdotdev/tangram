use {
	super::{Progress, Request, RequestState, State},
	futures::StreamExt as _,
	std::sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
	tangram_client::prelude::*,
};

fn insert(
	state: &mut State,
	id: &str,
	request_state: RequestState,
) -> tokio::sync::oneshot::Receiver<tg::Result<Option<super::Snapshot>>> {
	let (sender, receiver) = tokio::sync::oneshot::channel();
	let request = Request {
		timing: super::Timing::new(),
		want_snapshot: false,
		id: id.into(),
		sender,
		state: request_state,
		updates: tg::index::Update::ALL.into(),
	};
	state.waits.insert(id.into(), request);
	receiver
}

#[tokio::test]
async fn permission_progress_includes_work_enqueued_by_storage() {
	use tg::index::Update;
	let mut state = State::new();
	let target = RequestState::Updates {
		transaction_id: Some(10),
	};
	let mut receiver = insert(&mut state, "both", target);
	state.waits.get_mut("both").unwrap().updates =
		[Update::StorageAndMetadata, Update::Permission].into();
	let pending = std::sync::atomic::AtomicBool::new(false);
	state
		.poll_updates(|kind| {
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
	state.poll_updates(|_| async { Ok(None) }).await.unwrap();
	receiver.try_recv().unwrap().unwrap();
}

#[tokio::test]
async fn concurrent_waits_share_update_reads() {
	let mut state = State::new();
	let receivers = Vec::from_fn(1024, |id| {
		insert(
			&mut state,
			&id.to_string(),
			RequestState::Updates {
				transaction_id: None,
			},
		)
	});
	let reads = AtomicUsize::new(0);
	state
		.set_update_target_transactions(async {
			reads.fetch_add(1, Ordering::Relaxed);
			Ok(10)
		})
		.await
		.unwrap();
	assert_eq!(reads.load(Ordering::Relaxed), 1);
	state
		.poll_updates(|_| async {
			reads.fetch_add(1, Ordering::Relaxed);
			Ok(Some(10))
		})
		.await
		.unwrap();
	assert_eq!(reads.load(Ordering::Relaxed), 5);
	assert_eq!(state.waits.len(), 1024);
	state
		.set_update_target_transactions(async { panic!("existing targets must not be read again") })
		.await
		.unwrap();
	state
		.poll_updates(|_| async {
			reads.fetch_add(1, Ordering::Relaxed);
			Ok(Some(11))
		})
		.await
		.unwrap();
	assert_eq!(reads.load(Ordering::Relaxed), 9);
	assert!(state.waits.is_empty());
	for receiver in receivers {
		receiver.await.unwrap().unwrap();
	}
	state
		.poll_updates(|_| async { panic!("idle waits must not read progress") })
		.await
		.unwrap();
}

#[tokio::test]
async fn writes_only_wait_for_both_inputs_without_reading_updates() {
	let mut state = State::new();
	let mut receiver = insert(&mut state, "writes", RequestState::new(super::Writes::Both));
	state.waits.get_mut("writes").unwrap().updates.clear();
	state.start_indexer_wait(async { Ok(()) });
	let (ids, result) = state.indexer_waits.next().await.unwrap();
	state.handle_indexer_wait(ids, &result);
	state
		.set_update_target_transactions(async { panic!("unexpected cutoff read") })
		.await
		.unwrap();
	assert!(matches!(
		receiver.try_recv(),
		Err(tokio::sync::oneshot::error::TryRecvError::Empty)
	));

	state.poll_inputs(|_| async { Ok(None) }).await.unwrap();
	state
		.set_update_target_transactions(async { panic!("unexpected cutoff read") })
		.await
		.unwrap();
	receiver.try_recv().unwrap().unwrap();
	state
		.poll_updates(|_| async { panic!("unexpected update read") })
		.await
		.unwrap();
}

#[tokio::test]
async fn waits_share_selected_queues_and_finish_independently() {
	let mut state = State::new();
	let target = RequestState::Updates {
		transaction_id: Some(10),
	};
	let mut first = insert(&mut state, "first", target);
	let mut second = insert(&mut state, "second", target);
	state.waits.get_mut("first").unwrap().updates = [tg::index::Update::Permission].into();
	state.waits.get_mut("second").unwrap().updates = [
		tg::index::Update::Permission,
		tg::index::Update::UsagePropagation,
		tg::index::Update::UsageAggregation,
	]
	.into();

	let reads = AtomicUsize::new(0);
	state
		.poll_updates(|kind| {
			let reads = &reads;
			async move {
				let count = reads.fetch_add(1, Ordering::Relaxed);
				match kind {
					tg::index::Update::Permission => Ok(Some(11)),
					tg::index::Update::StorageAndMetadata => panic!("unexpected storage read"),
					tg::index::Update::UsageAggregation => {
						assert_eq!(count, 2);
						Ok(Some(10))
					},
					tg::index::Update::UsagePropagation => Ok(None),
				}
			}
		})
		.await
		.unwrap();
	assert_eq!(reads.load(Ordering::Relaxed), 3);
	first.try_recv().unwrap().unwrap();
	assert!(matches!(
		second.try_recv(),
		Err(tokio::sync::oneshot::error::TryRecvError::Empty)
	));

	state.poll_updates(|_| async { Ok(None) }).await.unwrap();
	second.try_recv().unwrap().unwrap();
}

#[tokio::test]
async fn later_requests_keep_their_own_update_targets() {
	let mut state = State::new();
	let first = insert(
		&mut state,
		"first",
		RequestState::Updates {
			transaction_id: None,
		},
	);
	state
		.set_update_target_transactions(async { Ok(10) })
		.await
		.unwrap();
	let mut second = insert(
		&mut state,
		"second",
		RequestState::Updates {
			transaction_id: None,
		},
	);
	state
		.set_update_target_transactions(async { Ok(20) })
		.await
		.unwrap();
	state
		.poll_updates(|_| async { Ok(Some(11)) })
		.await
		.unwrap();
	first.await.unwrap().unwrap();
	assert!(matches!(
		second.try_recv(),
		Err(tokio::sync::oneshot::error::TryRecvError::Empty)
	));
	assert!(matches!(
		state.waits["second"].state,
		RequestState::Updates {
			transaction_id: Some(20)
		}
	));
	state.poll_updates(|_| async { Ok(None) }).await.unwrap();
	second.await.unwrap().unwrap();
}

#[tokio::test]
async fn read_errors_complete_all_waits_and_allow_new_requests() {
	let mut state = State::new();
	let receivers = Vec::from_fn(16, |id| {
		insert(
			&mut state,
			&id.to_string(),
			RequestState::Updates {
				transaction_id: Some(10),
			},
		)
	});
	let error = state
		.poll_updates(|_| async { Err(tg::error!("test read failure")) })
		.await
		.unwrap_err();
	state.fail(&error);
	assert!(state.waits.is_empty());
	for receiver in receivers {
		assert!(receiver.await.unwrap().is_err());
	}
	let receiver = insert(
		&mut state,
		"next",
		RequestState::Updates {
			transaction_id: Some(10),
		},
	);
	state.poll_updates(|_| async { Ok(None) }).await.unwrap();
	receiver.await.unwrap().unwrap();
}

#[tokio::test]
async fn inputs_run_concurrently_and_share_reads() {
	let mut state = State::new();
	let _receivers = Vec::from_fn(1024, |id| {
		insert(
			&mut state,
			&id.to_string(),
			RequestState::new(super::Writes::Both),
		)
	});
	let barrier = Arc::new(tokio::sync::Barrier::new(2));
	let calls = Arc::new(AtomicUsize::new(0));
	let calls_ = calls.clone();
	let barrier_ = barrier.clone();
	state.start_indexer_wait(async move {
		calls_.fetch_add(1, Ordering::Relaxed);
		barrier_.wait().await;
		Ok(())
	});
	let reads = AtomicUsize::new(0);
	let batch = tangram_server_core::database::index::queue::BatchId::new(10);
	let poll = state.poll_inputs(|target| {
		assert!(target.is_none());
		async {
			reads.fetch_add(1, Ordering::Relaxed);
			barrier.wait().await;
			Ok(Some(batch))
		}
	});
	tokio::time::timeout(std::time::Duration::from_secs(5), poll)
		.await
		.unwrap()
		.unwrap();
	assert_eq!(calls.load(Ordering::Relaxed), 1);
	assert_eq!(reads.load(Ordering::Relaxed), 1);
	let (ids, result) = state.indexer_waits.next().await.unwrap();
	state.handle_indexer_wait(ids, &result);
	state
		.poll_inputs(|target| {
			assert_eq!(target, Some(batch));
			async {
				reads.fetch_add(1, Ordering::Relaxed);
				Ok(None)
			}
		})
		.await
		.unwrap();
	assert_eq!(reads.load(Ordering::Relaxed), 2);
	state
		.set_update_target_transactions(async { Ok(20) })
		.await
		.unwrap();
	state.poll_updates(|_| async { Ok(None) }).await.unwrap();
	assert!(state.waits.is_empty());
	state
		.poll_inputs(|_| async { panic!("idle waits must not read the queue") })
		.await
		.unwrap();
}

#[tokio::test]
async fn updates_wait_for_both_inputs_in_any_completion_order() {
	for order in [[0, 1], [1, 0]] {
		let mut state = State::new();
		let mut receiver = insert(&mut state, "client", RequestState::new(super::Writes::Both));
		state.start_indexer_wait(async { Ok(()) });
		let (ids, result) = state.indexer_waits.next().await.unwrap();
		let batch = tangram_server_core::database::index::queue::BatchId::new(10);
		state
			.poll_inputs(|_| async { Ok(Some(batch)) })
			.await
			.unwrap();
		let mut complete = [false; 2];
		for input in order {
			complete[input] = true;
			if input == 0 {
				state.handle_indexer_wait(ids.clone(), &result);
			}
			state
				.poll_inputs(|_| async { Ok((!complete[1]).then_some(batch)) })
				.await
				.unwrap();
			state
				.set_update_target_transactions(async { Ok(20) })
				.await
				.unwrap();
			state.poll_updates(|_| async { Ok(None) }).await.unwrap();
			if complete.iter().all(|complete| *complete) {
				receiver.try_recv().unwrap().unwrap();
			} else {
				assert!(matches!(
					receiver.try_recv(),
					Err(tokio::sync::oneshot::error::TryRecvError::Empty)
				));
			}
		}
	}
}

#[tokio::test]
async fn later_requests_keep_their_own_input_targets() {
	let mut state = State::new();
	let _first = insert(&mut state, "first", RequestState::new(super::Writes::Both));
	state.start_indexer_wait(async { Ok(()) });
	let (ids, result) = state.indexer_waits.next().await.unwrap();
	state.handle_indexer_wait(ids, &result);
	let first = tangram_server_core::database::index::queue::BatchId::new(10);
	let second = tangram_server_core::database::index::queue::BatchId::new(20);
	state
		.poll_inputs(|_| async { Ok(Some(first)) })
		.await
		.unwrap();
	let _second = insert(&mut state, "second", RequestState::new(super::Writes::Both));
	state
		.poll_inputs(|target| {
			assert_eq!(target, Some(first));
			async { Ok(None) }
		})
		.await
		.unwrap();
	assert!(matches!(
		state.waits["first"].state,
		RequestState::Inputs {
			database_index_queue: Progress::Complete,
			indexers: Progress::Complete
		}
	));
	assert!(matches!(
		state.waits["second"].state,
		RequestState::Inputs {
			database_index_queue: Progress::Ready,
			indexers: Progress::Ready
		}
	));
	state.start_indexer_wait(async { Ok(()) });
	let (ids, result) = state.indexer_waits.next().await.unwrap();
	assert_eq!(ids, ["second"]);
	state.handle_indexer_wait(ids, &result);
	state
		.poll_inputs(|target| {
			assert!(target.is_none());
			async { Ok(Some(second)) }
		})
		.await
		.unwrap();
	assert_eq!(state.database_index_queue_batch_id, Some(second));
}

#[tokio::test]
async fn canceled_waits_do_not_poll_or_reuse_old_queue_targets() {
	let mut state = State::new();
	let receiver = insert(&mut state, "first", RequestState::new(super::Writes::Both));
	state.start_indexer_wait(std::future::pending());
	state
		.poll_inputs(|_| async {
			Ok(Some(
				tangram_server_core::database::index::queue::BatchId::new(10),
			))
		})
		.await
		.unwrap();
	drop(receiver);
	state.remove_closed();
	assert!(state.indexer_waits.is_empty());
	state
		.poll_inputs(|_| async { panic!("idle waits must not read the queue") })
		.await
		.unwrap();
	let receiver = insert(&mut state, "later", RequestState::new(super::Writes::Both));
	state.start_indexer_wait(async { Ok(()) });
	let (ids, result) = state.indexer_waits.next().await.unwrap();
	assert_eq!(ids, ["later"]);
	state.handle_indexer_wait(ids, &result);
	state
		.poll_inputs(|target| {
			assert!(target.is_none());
			async { Ok(None) }
		})
		.await
		.unwrap();
	state
		.set_update_target_transactions(async { Ok(20) })
		.await
		.unwrap();
	state.poll_updates(|_| async { Ok(None) }).await.unwrap();
	receiver.await.unwrap().unwrap();
}

#[tokio::test]
async fn waits_without_the_database_do_not_read_the_queue() {
	let mut state = State::new();
	let _receiver = insert(
		&mut state,
		"first",
		RequestState::new(super::Writes::Indexers),
	);
	state
		.poll_inputs(|_| async { panic!("a wait without the database must not read the queue") })
		.await
		.unwrap();
}

#[tokio::test]
async fn an_indexer_error_only_fails_its_batch() {
	let mut state = State::new();
	let receiver = insert(&mut state, "first", RequestState::new(super::Writes::Both));
	state.start_indexer_wait(async { Err(tg::error!("test failure")) });
	let _later = insert(&mut state, "later", RequestState::new(super::Writes::Both));
	let (ids, result) = state.indexer_waits.next().await.unwrap();
	state.handle_indexer_wait(ids, &result);
	assert!(receiver.await.unwrap().is_err());
	assert!(matches!(
		state.waits["later"].state,
		RequestState::Inputs {
			indexers: Progress::Ready,
			..
		}
	));
}

#[tokio::test]
async fn database_writes_skip_private_queues_and_update_snapshot() {
	let mut state = State::new();
	let receiver = insert(
		&mut state,
		"database",
		RequestState::new(super::Writes::Database),
	);
	state.waits.get_mut("database").unwrap().updates.clear();
	state.start_indexer_wait(async { panic!("unexpected private queue wait") });
	assert!(state.indexer_waits.is_empty());
	state.poll_inputs(|_| async { Ok(None) }).await.unwrap();
	state
		.set_update_target_transactions(async { panic!("unexpected snapshot") })
		.await
		.unwrap();
	receiver.await.unwrap().unwrap();
}

#[tokio::test]
async fn share_the_update_snapshot_after_writes() {
	let mut state = State::new();
	let first = insert(
		&mut state,
		"first",
		RequestState::new(super::Writes::Database),
	);
	let second = insert(
		&mut state,
		"second",
		RequestState::new(super::Writes::Database),
	);
	for request in state.waits.values_mut() {
		request.updates.clear();
		request.want_snapshot = true;
	}
	state
		.set_update_target_transactions(async { panic!("writes still pending") })
		.await
		.unwrap();
	state.poll_inputs(|_| async { Ok(None) }).await.unwrap();
	state
		.set_update_target_transactions(async { Ok(42) })
		.await
		.unwrap();
	for receiver in [first, second] {
		assert_eq!(
			receiver.await.unwrap().unwrap(),
			Some(super::Snapshot { transaction_id: 42 })
		);
	}
	assert!(state.waits.is_empty());
}
