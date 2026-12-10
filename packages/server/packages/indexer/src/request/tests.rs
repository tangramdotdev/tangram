use {
	super::{Request, RequestArg, ResponseOutput, queue},
	crate::IndexerState,
	futures::StreamExt as _,
	std::sync::{Arc, Mutex},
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
		queues: queue::Queues::with_memory_limit(usize::MAX),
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
