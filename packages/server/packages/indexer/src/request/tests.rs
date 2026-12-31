use {
	super::{Request, RequestArg, ResponseOutput, queue},
	crate::{
		Indexer, IndexerState,
		queue::{Queue, Queues},
	},
	futures::{FutureExt as _, StreamExt as _},
	std::sync::{Arc, Mutex},
	tangram_client::prelude::*,
	tangram_server_core::service::Ack,
};

type ClientMessage = tangram_server_core::service::ClientMessage<ResponseOutput>;

type ServerMessage = tangram_server_core::service::ServerMessage<RequestArg>;

#[tokio::test]
async fn full_reply_channel_does_not_block_reception() {
	let (sender, _receiver) = tokio::sync::mpsc::channel(1);
	let ack = Ack { id: "first".into() };
	sender
		.send(Box::new(ClientMessage::Ack(ack)))
		.await
		.unwrap();
	let duplicate = Request {
		arg: RequestArg::Wait,
		id: "first".into(),
	};
	let next = Request {
		arg: RequestArg::Wait,
		id: "next".into(),
	};
	let messages = futures::stream::iter([
		Ok(ServerMessage::Request(duplicate)),
		Ok(ServerMessage::Request(next)),
	])
	.boxed();
	let options = tangram_server_core::control::stream_options(
		&tangram_server_core::config::Control::default(),
	);
	let mut control = tangram_server_core::control::Stream::new(messages, sender, options);
	control.acknowledge_now("first".into());
	let message = tokio::time::timeout(
		std::time::Duration::from_secs(1),
		control.recv_without_ack(),
	)
	.await
	.unwrap()
	.unwrap()
	.unwrap();
	assert!(matches!(message, ServerMessage::Request(Request { id, .. }) if id == "next"));
}
#[tokio::test]
async fn cancelling_a_handler_releases_its_write() {
	let state = IndexerState {
		available: true,
		enqueues: 1,
	};
	let state = Arc::new(Mutex::new(state));
	let changed = Arc::new(tokio::sync::Notify::new());
	let guard = super::Guard {
		changed: changed.clone(),
		enqueue: true,
		state: state.clone(),
	};
	let mut requests = tokio::task::JoinSet::new();
	requests.spawn(async move {
		let _guard = guard;
		std::future::pending::<()>().await;
	});
	requests.shutdown().await;
	assert_eq!(state.lock().unwrap().enqueues, 0);
}

#[test]
fn messages_round_trip() {
	let write = tangram_server_core::archive::Write {
		object: tangram_client::prelude::tg::blob::Id::new(b"blob").into(),
		put: [0; 16],
	};
	let archive = tangram_server_core::archive::write::Arg {
		writes: vec![write],
	};
	let arg = tangram_server_core::indexer::EnqueueArg {
		archive,
		index: tangram_index::write::Arg::default(),
	};
	let request = Request {
		arg: RequestArg::Enqueue(arg),
		id: "request".into(),
	};
	let message = ServerMessage::Request(request);
	let bytes = tangram_messenger::Payload::serialize(&message).unwrap();
	let message = <ServerMessage as tangram_messenger::Payload>::deserialize(bytes).unwrap();
	let ServerMessage::Request(Request {
		arg: RequestArg::Enqueue(arg),
		id,
	}) = message
	else {
		panic!("expected an enqueue request");
	};
	assert_eq!(id, "request");
	assert_eq!(arg.archive.writes.len(), 1);
	assert!(arg.index.is_empty());
}

fn archive_arg() -> tangram_server_core::indexer::EnqueueArg {
	let write = tangram_server_core::archive::Write {
		object: tangram_client::prelude::tg::blob::Id::new(b"blob").into(),
		put: [0; 16],
	};
	let archive = tangram_server_core::archive::write::Arg {
		writes: vec![write],
	};
	tangram_server_core::indexer::EnqueueArg {
		archive,
		index: tangram_index::write::Arg::default(),
	}
}

fn index_arg() -> tangram_server_core::indexer::EnqueueArg {
	let write =
		tangram_index::Write::DeleteCheckout(Box::new(tangram_index::checkout::delete::Arg {
			id: tg::tag::Id::new().into(),
		}));
	let index = tangram_index::write::Arg {
		writes: vec![write],
	};
	tangram_server_core::indexer::EnqueueArg {
		archive: tangram_server_core::archive::write::Arg::default(),
		index,
	}
}

/// Create the three non-durable queues and their receivers.
fn queues() -> (Queues, queue::Receiver, queue::Receiver, queue::Receiver) {
	let (archive, archive_receiver) = Queue::with_capacity(queue::Kind::Archive, usize::MAX, false);
	let (index, index_receiver) = Queue::with_capacity(queue::Kind::Index, usize::MAX, false);
	let (priority, priority_receiver) =
		Queue::with_capacity(queue::Kind::Priority, usize::MAX, false);
	let queues = Queues {
		archive: Arc::new(archive),
		index: Arc::new(index),
		priority: Arc::new(priority),
	};
	(queues, archive_receiver, index_receiver, priority_receiver)
}

/// Answer a request to a queue task with the given overflow, completing its sequence, and get the sender of its queue item write's result.
async fn answer(
	queue: &Queue,
	receiver: &mut queue::Receiver,
	overflowed: bool,
) -> tokio::sync::oneshot::Sender<tg::Result<()>> {
	let request = receiver.recv().await.unwrap();
	let sequence = {
		let mut state = queue.state.lock().unwrap();
		let sequence = state.try_allocate_sequence().unwrap();
		state.complete(sequence);
		sequence
	};
	let assignment = queue::Assignment {
		overflowed,
		sequences: vec![sequence],
	};
	request.assigned.send(Ok(assignment)).ok();
	request.written
}

/// Handle an enqueue request of index writes against a queue task that assigns its writes with the given overflow, completes their sequence, and answers the queue item write with the given result.
async fn handle_enqueue(overflowed: bool, written: tg::Result<()>) -> tg::Result<()> {
	let (queues, _archive_receiver, mut index_receiver, _) = queues();
	let task = tokio::spawn({
		let queue = queues.index.clone();
		async move {
			let sender = answer(&queue, &mut index_receiver, overflowed).await;
			sender.send(written).ok();
		}
	});
	let result = Indexer::handle_enqueue_request(&queues, index_arg()).await;
	task.await.unwrap();
	result
}

#[tokio::test]
async fn accepts_an_overflowed_request_only_when_its_queue_item_write_succeeds() {
	// The cache holds the only copy of an overflowed request's writes, so a failed write fails the request even though its sequence completed.
	assert!(handle_enqueue(true, Ok(())).await.is_ok());
	assert!(
		handle_enqueue(true, Err(tg::error!("failed")))
			.await
			.is_err()
	);

	// A request whose writes are in memory is accepted when its writes are processed, even if its queue item write failed.
	assert!(
		handle_enqueue(false, Err(tg::error!("failed")))
			.await
			.is_ok()
	);
}

#[tokio::test]
async fn a_pending_queue_item_write_of_one_queue_does_not_block_the_other_queue() {
	let (queues, mut archive_receiver, mut index_receiver, _) = queues();

	// Overflow an archive request, whose queue item write stays pending.
	let mut archive = Indexer::handle_enqueue_request(&queues, archive_arg()).boxed();
	assert!(futures::poll!(&mut archive).is_pending());
	let archive_written = answer(&queues.archive, &mut archive_receiver, true).await;
	assert!(futures::poll!(&mut archive).is_pending());

	// Accept an index request while the archive queue item write is pending.
	let mut index = Indexer::handle_enqueue_request(&queues, index_arg()).boxed();
	assert!(futures::poll!(&mut index).is_pending());
	let index_written = answer(&queues.index, &mut index_receiver, true).await;
	index_written.send(Ok(())).ok();
	index.await.unwrap();
	assert!(futures::poll!(&mut archive).is_pending());

	// Accept the archive request once its queue item write finishes.
	archive_written.send(Ok(())).ok();
	archive.await.unwrap();
}

#[tokio::test]
async fn accepts_a_request_with_both_kinds_only_when_both_queues_accept() {
	let (queues, mut archive_receiver, mut index_receiver, _) = queues();

	// Enqueue a request with archive writes and index writes, which both overflow.
	let mut arg = archive_arg();
	arg.index = index_arg().index;
	let mut request = Indexer::handle_enqueue_request(&queues, arg).boxed();
	assert!(futures::poll!(&mut request).is_pending());
	let archive_written = answer(&queues.archive, &mut archive_receiver, true).await;
	let index_written = answer(&queues.index, &mut index_receiver, true).await;
	assert!(futures::poll!(&mut request).is_pending());

	// The request is not accepted when only the index queue has accepted its writes.
	index_written.send(Ok(())).ok();
	assert!(futures::poll!(&mut request).is_pending());

	// The request is accepted when the archive queue has accepted its writes too.
	archive_written.send(Ok(())).ok();
	request.await.unwrap();
}

#[tokio::test]
async fn routes_a_mixed_request_to_independent_index_queues() {
	let (queues, _, mut default, mut priority) = queues();
	let mut arg = index_arg();
	let delete = tangram_index::sandbox::delete::Arg {
		id: tg::sandbox::Id::new(),
	};
	arg.index
		.writes
		.push(tangram_index::Write::DeleteSandbox(Box::new(delete)));
	let mut request = Indexer::handle_enqueue_request(&queues, arg).boxed();
	assert!(futures::poll!(&mut request).is_pending());
	let queue::Writes::Index(index) = default.try_recv().unwrap().writes else {
		panic!("expected index writes")
	};
	assert!(matches!(
		index.writes.as_slice(),
		[tangram_index::Write::DeleteCheckout(_)]
	));
	let queue::Writes::Index(index) = priority.try_recv().unwrap().writes else {
		panic!("expected index writes")
	};
	assert!(matches!(
		index.writes.as_slice(),
		[tangram_index::Write::DeleteSandbox(_)]
	));
}
