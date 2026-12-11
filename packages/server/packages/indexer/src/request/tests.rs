use {
	super::{Request, RequestArg, ResponseOutput, queue},
	crate::IndexerState,
	futures::StreamExt as _,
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
	sender.send(ClientMessage::Ack(ack)).await.unwrap();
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
		queues: queue::Queues::with_capacity(usize::MAX),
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

/// Handle an enqueue request against a queue task that assigns its writes with the given overflow, completes their sequence, and answers the queue item write with the given result.
async fn handle_enqueue(overflowed: bool, written: tg::Result<()>) -> tg::Result<()> {
	let state = IndexerState {
		available: true,
		enqueues: 0,
		queues: queue::Queues::new(usize::MAX),
	};
	let state = Arc::new(Mutex::new(state));
	let changed = Arc::new(tokio::sync::Notify::new());
	let (queue_sender, mut queue_receiver) = tokio::sync::mpsc::channel::<queue::Request>(1);
	let task = tokio::spawn({
		let state = state.clone();
		async move {
			let request = queue_receiver.recv().await.unwrap();
			let sequence = state
				.lock()
				.unwrap()
				.queues
				.try_allocate_sequence(queue::Kind::Index)
				.unwrap();
			state
				.lock()
				.unwrap()
				.queues
				.complete(queue::Kind::Index, sequence);
			let assignment = queue::Assignment {
				overflowed,
				sequences: vec![(queue::Kind::Index, sequence)],
			};
			request.assigned.send(Ok(assignment)).ok();
			request.written.send(written).ok();
		}
	});
	let arg = tangram_server_core::indexer::EnqueueArg::default();
	let result = crate::Indexer::handle_enqueue_request(&state, &changed, &queue_sender, arg).await;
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

	// A held request is accepted when its writes are processed, even if its queue item write failed.
	assert!(
		handle_enqueue(false, Err(tg::error!("failed")))
			.await
			.is_ok()
	);
}
