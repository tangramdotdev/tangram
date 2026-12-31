use {
	super::*,
	bytes::Bytes,
	std::{sync::Mutex, time::Duration},
	tangram_messenger::service::Ignore,
};

/// An observer that records the names of the events.
#[derive(Default)]
struct Record {
	events: Mutex<Vec<&'static str>>,
}

impl Observer<Bytes> for Record {
	fn observe<'a>(&'a self, event: Event<'a, Bytes>) -> BoxFuture<'a, ()> {
		let name = match event {
			Event::Received { .. } => "received",
			Event::ResponseStarted { .. } => "acknowledged",
			Event::Attempt { .. } => "attempt",
			Event::Cancelled { .. } => "cancelled",
			Event::HeartbeatResponded { .. } => "heartbeat_responded",
			Event::HeartbeatSent { .. } => "heartbeat_sent",
			Event::RequestSent { .. } => "request_sent",
			Event::Responded { .. } => "responded",
			Event::ResponseAcknowledged { .. } => "response_acknowledged",
			Event::Started { .. } => "started",
		};
		self.events.lock().unwrap().push(name);
		async {}.boxed()
	}
}

impl Record {
	fn count(&self, name: &str) -> usize {
		self.events
			.lock()
			.unwrap()
			.iter()
			.filter(|event| **event == name)
			.count()
	}
}

type Messenger = tangram_messenger_memory::Messenger;

fn messenger() -> Messenger {
	let config = tangram_messenger_memory::Config {
		subscription_capacity: 1024,
	};
	Messenger::new(&config)
}

fn options() -> Options {
	Options {
		attempt_time_to_live: Duration::from_millis(200),
		heartbeat_interval: Duration::from_millis(20),
		idle_timeout: Duration::from_millis(100),
		request_ack_timeout: Duration::from_millis(50),
		retry: tangram_futures::retry::Options {
			backoff: Duration::from_millis(10),
			jitter: Duration::ZERO,
			max_delay: Duration::from_millis(50),
			max_retries: 8,
		},
	}
}

fn client(
	messenger: &Messenger,
	record: Arc<Record>,
) -> Arc<Client<String, Bytes, Bytes, Messenger>> {
	let client = Client::new(messenger.clone(), "test", options(), record).unwrap();
	Arc::new(client)
}

fn server(messenger: &Messenger, key: &str) -> Server<Bytes, Bytes> {
	Server::start(messenger, "test", &key, options(), Arc::new(Ignore))
}

/// Answer every request with the request.
fn spawn_echo(server: &Server<Bytes, Bytes>) -> tokio::task::JoinHandle<()> {
	let server = server.clone();
	tokio::spawn(async move {
		while let Some((request, reply)) = server.next().await {
			reply.send((*request).clone());
		}
	})
}

#[tokio::test]
async fn a_request_to_a_local_server_skips_the_messenger() {
	let messenger = messenger();
	let record = Arc::new(Record::default());
	let client = client(&messenger, record.clone());
	let server = server(&messenger, "key");
	let echo = spawn_echo(&server);
	let response = client
		.request(&"key".to_owned(), Some(&server), Bytes::from("hello"))
		.await
		.unwrap();
	assert_eq!(response, Bytes::from("hello"));
	assert_eq!(record.count("request_sent"), 1);
	assert_eq!(record.count("responded"), 1);
	assert_eq!(record.count("started"), 0);
	echo.abort();
}

#[tokio::test]
async fn a_request_without_a_local_server_is_answered_over_the_messenger() {
	let messenger = messenger();
	let record = Arc::new(Record::default());
	let client = client(&messenger, record.clone());
	let server = server(&messenger, "key");
	let echo = spawn_echo(&server);
	let response = client
		.request(&"key".to_owned(), None, Bytes::from("hello"))
		.await
		.unwrap();
	assert_eq!(response, Bytes::from("hello"));
	assert_eq!(record.count("started"), 1);
	echo.abort();
}

#[tokio::test]
async fn an_acknowledged_local_request_waits_for_its_response() {
	let messenger = messenger();
	let record = Arc::new(Record::default());
	let client = client(&messenger, record.clone());
	let server = server(&messenger, "key");
	let request = tokio::spawn({
		let client = client.clone();
		let server = server.clone();
		async move {
			client
				.request(&"key".to_owned(), Some(&server), Bytes::from("hello"))
				.await
		}
	});
	let (_, reply) = server.next().await.unwrap();
	assert!(reply.accept());
	tokio::time::timeout(Duration::from_secs(5), async {
		while record.count("acknowledged") == 0 {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.unwrap();
	assert!(!reply.is_cancelled());
	reply.send(Bytes::from("world"));
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("world"));
}

#[tokio::test]
async fn a_request_to_a_stopped_local_server_falls_back_to_the_messenger() {
	let messenger = messenger();
	let record = Arc::new(Record::default());
	let client = client(&messenger, record.clone());
	let stopped = server(&messenger, "key");
	stopped.stop();
	let server = server(&messenger, "key");
	let echo = spawn_echo(&server);
	let response = client
		.request(&"key".to_owned(), Some(&stopped), Bytes::from("hello"))
		.await
		.unwrap();
	assert_eq!(response, Bytes::from("hello"));
	assert_eq!(record.count("started"), 1);
	echo.abort();
}

#[tokio::test]
async fn a_local_request_falls_back_to_the_messenger_when_the_local_server_stops_before_answering()
{
	let messenger = messenger();
	let client = client(&messenger, Arc::new(Record::default()));
	let local = server(&messenger, "key");
	let request = tokio::spawn({
		let client = client.clone();
		let local = local.clone();
		async move {
			client
				.request(&"key".to_owned(), Some(&local), Bytes::from("hello"))
				.await
		}
	});
	let (_, reply) = local.next().await.unwrap();
	local.stop();
	drop(reply);
	let server = server(&messenger, "key");
	let echo = spawn_echo(&server);
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("hello"));
	echo.abort();
}

#[tokio::test]
async fn a_stopped_server_yields_no_more_requests_and_finishes() {
	let messenger = messenger();
	let server = server(&messenger, "key");
	server.stop();
	assert!(server.is_stopped());
	assert!(server.next().await.is_none());
	tokio::time::timeout(Duration::from_secs(5), server.wait())
		.await
		.expect("the server must finish");
}

#[tokio::test]
async fn local_acceptance_prevents_fallback_even_if_stop_wins_the_select() {
	let messenger = messenger();
	let record = Arc::new(Record::default());
	let client = client(&messenger, record.clone());
	let local = server(&messenger, "key");
	let server = local.clone();
	let task = tokio::spawn(async move {
		client
			.request(&"key".to_owned(), Some(&server), Bytes::from("value"))
			.await
	});
	let (_, reply) = local.next().await.unwrap();
	assert!(reply.accept());
	local.stop();
	drop(reply);
	assert!(matches!(task.await.unwrap(), Err(Error::OwnerLost)));
	assert_eq!(record.count("started"), 0);
}

#[tokio::test]
async fn a_local_decline_allows_a_remote_subscriber_to_answer() {
	let messenger = messenger();
	let client = client(&messenger, Arc::new(Record::default()));
	let local = server(&messenger, "key");
	let remote = server(&messenger, "key");
	remote.ready().await.unwrap();
	let key = "key".to_owned();
	let request = client.request(&key, Some(&local), Bytes::from("request"));
	let answer = async {
		let (_, reply) = local.next().await.unwrap();
		drop(reply);
		let (_, reply) = remote.next().await.unwrap();
		assert!(reply.accept());
		reply.send(Bytes::from("remote"));
	};
	let (output, ()) = tokio::join!(request, answer);
	assert_eq!(output.unwrap(), Bytes::from("remote"));
}

#[tokio::test]
async fn a_silent_local_holder_cannot_block_the_current_holder() {
	let messenger = messenger();
	let client = client(&messenger, Arc::new(Record::default()));
	let local = server(&messenger, "key");
	let remote = server(&messenger, "key");
	remote.ready().await.unwrap();
	let key = "key".to_owned();
	let request = client.request(&key, Some(&local), Bytes::from("request"));
	let answer = async {
		let (_, stale) = local.next().await.unwrap();
		let (_, reply) = remote.next().await.unwrap();
		assert!(stale.is_cancelled());
		reply.send(Bytes::from("remote"));
	};
	let (output, ()) = tokio::time::timeout(Duration::from_secs(2), async {
		tokio::join!(request, answer)
	})
	.await
	.unwrap();
	assert_eq!(output.unwrap(), Bytes::from("remote"));
}

#[tokio::test]
async fn only_acceptance_allows_a_remote_request_to_outlive_its_budget() {
	let messenger = messenger();
	let record = Arc::new(Record::default());
	let client = client(&messenger, record.clone());
	let other = server(&messenger, "key");
	let holder = server(&messenger, "key");
	other.ready().await.unwrap();
	holder.ready().await.unwrap();
	let key = "key".to_owned();
	let retry = tangram_futures::retry::Options {
		max_retries: 0,
		..Default::default()
	};
	let mut wakeups = futures::stream::pending().boxed();
	let accepted = Notify::new();
	let request = client.request_shared(
		&key,
		None,
		Arc::new(Bytes::from("spawn")),
		Some(&accepted),
		Some(RequestOptions {
			timeout: Duration::from_millis(100),
			retry: &retry,
			wakeups: &mut wakeups,
		}),
	);
	let answer = async {
		let (_, ignored) = other.next().await.unwrap();
		let (_, reply) = holder.next().await.unwrap();
		while record.count("received") < 2 {
			tokio::task::yield_now().await;
		}
		assert_eq!(record.count("acknowledged"), 0);
		drop(ignored);
		assert!(reply.accept());
		accepted.notified().await;
		// Deliberately exceed the delivery timeout after acceptance.
		tokio::time::sleep(Duration::from_millis(150)).await;
		reply.send(Bytes::from("spawned"));
	};
	let (output, ()) = tokio::time::timeout(Duration::from_secs(3), async {
		tokio::join!(request, answer)
	})
	.await
	.unwrap();
	assert_eq!(output.unwrap(), Bytes::from("spawned"));
}
