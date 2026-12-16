use {
	super::{Cache, Db, request::Request},
	heed as lmdb,
	std::collections::VecDeque,
	tangram_client::prelude::*,
};

pub(super) type RequestReceiver = tokio::sync::mpsc::Receiver<(Request, ResponseSender)>;
pub(super) type RequestSender = tokio::sync::mpsc::Sender<(Request, ResponseSender)>;
pub(super) type ResponseSender = tokio::sync::oneshot::Sender<tg::Result<()>>;

pub(super) struct Arg<'a> {
	pub db: &'a Db,
	pub env: &'a lmdb::Env,
	pub receiver: RequestReceiver,
	pub write_batch_size: usize,
}

struct RequestTracker {
	remaining: usize,
	response: tg::Result<()>,
	sender: Option<ResponseSender>,
}

struct Batch {
	requests: Vec<Request>,
	tracker_indices: Vec<usize>,
}

impl Cache {
	pub(super) fn writer_task(arg: Arg<'_>) {
		let Arg {
			db,
			env,
			mut receiver,
			write_batch_size,
		} = arg;
		let mut batches = VecDeque::new();
		let mut trackers = Vec::new();

		loop {
			// Drain pending requests into bounded batches.
			batches.extend(Self::create_batches(
				Self::drain_receiver(&mut receiver),
				&mut trackers,
				write_batch_size,
			));

			// Block until a request arrives when there is no queued work.
			if batches.is_empty() {
				let Some(request) = receiver.blocking_recv() else {
					break;
				};
				let mut requests = vec![request];
				requests.extend(Self::drain_receiver(&mut receiver));
				batches.extend(Self::create_batches(
					requests,
					&mut trackers,
					write_batch_size,
				));
			}

			let batch = batches.pop_front().unwrap();

			// Open one transaction for the batch.
			let transaction = env
				.write_txn()
				.map_err(|error| tg::error!(!error, "failed to begin a transaction"));
			let mut transaction = match transaction {
				Ok(transaction) => transaction,
				Err(error) => {
					Self::complete_batch(&mut trackers, &batch.tracker_indices, &Err(error));
					Self::remove_completed_trackers(&mut trackers);
					continue;
				},
			};

			// Execute every request against the shared transaction.
			let mut error = None;
			for request in batch.requests {
				if let Err(current) = Self::execute_request(db, &mut transaction, request)
					&& error.is_none()
				{
					error = Some(current);
				}
			}

			// Commit the transaction and complete the original requests.
			let result = if let Some(error) = error {
				Err(error)
			} else {
				transaction
					.commit()
					.map_err(|error| tg::error!(!error, "failed to commit the transaction"))
			};
			Self::complete_batch(&mut trackers, &batch.tracker_indices, &result);
			Self::remove_completed_trackers(&mut trackers);
		}
	}

	pub(super) async fn send_write_request(&self, request: Request) -> tg::Result<()> {
		let Some(sender) = &self.writer_sender else {
			return Err(tg::error!("the writer is unavailable"));
		};
		let (response_sender, response_receiver) = tokio::sync::oneshot::channel();
		sender
			.send((request, response_sender))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the write request"))?;
		response_receiver
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the write response"))??;

		Ok(())
	}

	fn drain_receiver(receiver: &mut RequestReceiver) -> Vec<(Request, ResponseSender)> {
		let mut requests = Vec::new();
		while let Ok(request) = receiver.try_recv() {
			requests.push(request);
		}

		requests
	}

	fn create_batches(
		requests: Vec<(Request, ResponseSender)>,
		trackers: &mut Vec<RequestTracker>,
		write_batch_size: usize,
	) -> Vec<Batch> {
		let mut batches = Vec::new();
		let mut current = Batch {
			requests: Vec::new(),
			tracker_indices: Vec::new(),
		};
		let mut current_size: usize = 0;

		for (request, sender) in requests {
			let tracker_index = trackers.len();
			trackers.push(RequestTracker {
				remaining: 0,
				response: Ok(()),
				sender: Some(sender),
			});
			for (request, size) in Self::split_request(request, write_batch_size) {
				if !current.requests.is_empty()
					&& current_size.saturating_add(size) > write_batch_size
				{
					batches.push(current);
					current = Batch {
						requests: Vec::new(),
						tracker_indices: Vec::new(),
					};
					current_size = 0;
				}
				current.requests.push(request);
				current.tracker_indices.push(tracker_index);
				trackers[tracker_index].remaining += 1;
				current_size = current_size.saturating_add(size);
				if current_size >= write_batch_size {
					batches.push(current);
					current = Batch {
						requests: Vec::new(),
						tracker_indices: Vec::new(),
					};
					current_size = 0;
				}
			}
		}

		if !current.requests.is_empty() {
			batches.push(current);
		}

		batches
	}

	fn split_request(request: Request, write_batch_size: usize) -> Vec<(Request, usize)> {
		match request {
			Request::DeleteArchiveQueueItemBatch(args) => {
				Self::split_items(args, write_batch_size, Request::DeleteArchiveQueueItemBatch)
			},
			Request::DeleteArchiveQueueItemRange(arg) => {
				vec![(Request::DeleteArchiveQueueItemRange(arg), 1)]
			},
			Request::DeleteIndexQueueItemBatch(args) => {
				Self::split_items(args, write_batch_size, Request::DeleteIndexQueueItemBatch)
			},
			Request::DeleteIndexQueueItemRange(arg) => {
				vec![(Request::DeleteIndexQueueItemRange(arg), 1)]
			},
			Request::DeleteLogCacheEntry(arg) => vec![(Request::DeleteLogCacheEntry(arg), 1)],
			Request::PutLogCacheEntry(arg) => vec![(Request::PutLogCacheEntry(arg), 1)],
			Request::DeleteLog(arg) => vec![(Request::DeleteLog(arg), 1)],
			Request::DeleteObject(request) => vec![(Request::DeleteObject(request), 1)],
			Request::DeleteObjectBatch(requests) => {
				Self::split_items(requests, write_batch_size, Request::DeleteObjectBatch)
			},
			Request::DeleteObjectCacheEntry(arg) => {
				vec![(Request::DeleteObjectCacheEntry(arg), 1)]
			},
			Request::PutArchiveQueueItem(arg) => vec![(Request::PutArchiveQueueItem(arg), 1)],
			request @ (Request::CleanObjectTokens(..) | Request::PutObjectTokens(..)) => {
				vec![(request, 1)]
			},
			Request::PutIndexQueueItem(arg) => {
				vec![(Request::PutIndexQueueItem(arg), 1)]
			},
			Request::PutLogBatch(args) => {
				Self::split_items(args, write_batch_size, Request::PutLogBatch)
			},
			Request::PutLogEnd(arg) => vec![(Request::PutLogEnd(arg), 1)],
			Request::PutObject(request) => vec![(Request::PutObject(request), 1)],
			Request::PutObjectBatch(requests) => {
				Self::split_items(requests, write_batch_size, Request::PutObjectBatch)
			},
			Request::PutObjectCacheEntry(arg) => vec![(Request::PutObjectCacheEntry(arg), 1)],
			Request::PutObjectCacheEntryWithObject(arg) => {
				vec![(Request::PutObjectCacheEntryWithObject(arg), 1)]
			},
		}
	}

	fn split_items<T>(
		items: Vec<T>,
		write_batch_size: usize,
		create_request: impl Fn(Vec<T>) -> Request,
	) -> Vec<(Request, usize)> {
		let mut items = items.into_iter();
		let mut requests = Vec::new();
		loop {
			let items = items.by_ref().take(write_batch_size).collect::<Vec<_>>();
			if items.is_empty() {
				break;
			}
			let size = items.len();
			requests.push((create_request(items), size));
		}
		if requests.is_empty() {
			requests.push((create_request(Vec::new()), 1));
		}

		requests
	}

	fn execute_request(
		db: &Db,
		transaction: &mut lmdb::RwTxn<'_>,
		request: Request,
	) -> tg::Result<()> {
		match request {
			Request::DeleteArchiveQueueItemBatch(args) => args.iter().try_for_each(|arg| {
				Self::delete_archive_queue_item_with_transaction(db, transaction, arg)
			}),
			Request::DeleteArchiveQueueItemRange(arg) => {
				Self::delete_archive_queue_item_range_with_transaction(db, transaction, &arg)
			},
			Request::DeleteIndexQueueItemBatch(args) => args.iter().try_for_each(|arg| {
				Self::delete_index_queue_item_with_transaction(db, transaction, arg)
			}),
			Request::DeleteIndexQueueItemRange(arg) => {
				Self::delete_index_queue_item_range_with_transaction(db, transaction, &arg)
			},
			Request::DeleteLogCacheEntry(arg) => {
				Self::delete_log_cache_entry_with_transaction(db, transaction, arg)
			},
			Request::PutLogCacheEntry(arg) => {
				Self::put_log_cache_entry_with_transaction(db, transaction, arg)
			},
			Request::DeleteLog(arg) => Self::delete_log_with_transaction(db, transaction, &arg),
			Request::DeleteObject(request) => {
				Self::delete_inner_with_transaction(db, transaction, request)
			},
			Request::DeleteObjectBatch(requests) => requests.into_iter().try_for_each(|request| {
				Self::delete_inner_with_transaction(db, transaction, request)
			}),
			Request::DeleteObjectCacheEntry(arg) => {
				Self::delete_object_cache_entry_with_transaction(db, transaction, arg)
			},
			Request::PutArchiveQueueItem(arg) => {
				Self::put_archive_queue_item_with_transaction(db, transaction, arg)
			},
			Request::CleanObjectTokens(now, limit) => {
				Self::clean_object_tokens_with_transaction(db, transaction, now, limit)
			},
			Request::PutObjectTokens(key, value) => {
				db.put(transaction, &key.key, &value)
					.map_err(|error| tg::error!(!error, "failed to put the object tokens"))?;
				db.put(transaction, &key.expiration(), &[])
					.map_err(|error| {
						tg::error!(!error, "failed to put the object token expiration")
					})?;
				Ok(())
			},
			Request::PutIndexQueueItem(arg) => {
				Self::put_index_queue_item_with_transaction(db, transaction, arg)
			},
			Request::PutLogBatch(args) => args
				.iter()
				.try_for_each(|arg| Self::put_log_with_transaction(db, transaction, arg)),
			Request::PutLogEnd(arg) => Self::put_log_end_with_transaction(db, transaction, &arg),
			Request::PutObject(request) => {
				Self::put_inner_with_transaction(db, transaction, request)
			},
			Request::PutObjectBatch(requests) => requests
				.into_iter()
				.try_for_each(|request| Self::put_inner_with_transaction(db, transaction, request)),
			Request::PutObjectCacheEntry(arg) => {
				Self::put_object_cache_entry_with_transaction(db, transaction, arg)
			},
			Request::PutObjectCacheEntryWithObject(arg) => {
				Self::put_object_cache_entry_with_object_with_transaction(db, transaction, arg)
			},
		}
	}

	fn complete_batch(
		trackers: &mut [RequestTracker],
		tracker_indices: &[usize],
		result: &tg::Result<()>,
	) {
		for &tracker_index in tracker_indices {
			Self::complete_tracker(&mut trackers[tracker_index], result.clone());
		}
	}

	fn complete_tracker(tracker: &mut RequestTracker, result: tg::Result<()>) {
		tracker.remaining -= 1;
		if tracker.response.is_ok() && result.is_err() {
			tracker.response = result;
		}
		if tracker.remaining == 0 {
			let response = std::mem::replace(&mut tracker.response, Ok(()));
			tracker.sender.take().unwrap().send(response).ok();
		}
	}

	fn remove_completed_trackers(trackers: &mut Vec<RequestTracker>) {
		while trackers
			.last()
			.is_some_and(|tracker| tracker.remaining == 0 && tracker.sender.is_none())
		{
			trackers.pop();
		}
	}
}
