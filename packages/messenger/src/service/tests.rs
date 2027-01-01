use {
	super::*,
	crate::{Messenger as _, test::TestMessenger},
	std::sync::Mutex,
};

/// An observer that records the names of the events.
#[derive(Default)]
struct Record {
	events: Mutex<Vec<&'static str>>,
}

impl Observer<Bytes> for Record {
	fn observe<'a>(&'a self, event: Event<'a, Bytes>) -> BoxFuture<'a, ()> {
		let name = match event {
			Event::RequestAcknowledged { .. } => "acknowledged",
			Event::Attempt { .. } => "attempt",
			Event::Cancelled { .. } => "cancelled",
			Event::HeartbeatAcknowledged { .. } => "heartbeat_responded",
			Event::HeartbeatSent { .. } => "heartbeat_sent",
			Event::RequestSent { .. } => "request_sent",
			Event::Responded { .. } => "responded",
			Event::ResponseAcknowledged { .. } => "response_acknowledged",
			Event::Started { .. } => "started",
		};
		self.events.lock().unwrap().push(name);
		Box::pin(async {})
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

async fn server(messenger: &TestMessenger, options: Options) -> Server<Bytes, Bytes> {
	Server::start(messenger, "test", options, Arc::new(Ignore))
		.await
		.unwrap()
}

fn client(messenger: &TestMessenger, options: Options) -> Arc<Client<Bytes, Bytes, TestMessenger>> {
	Arc::new(Client::new(messenger.clone(), "test.service", options, Arc::new(Ignore)).unwrap())
}

fn spawn_request(
	client: &Arc<Client<Bytes, Bytes, TestMessenger>>,
	payload: &'static str,
) -> tokio::task::JoinHandle<Result<Bytes, Error>> {
	let client = client.clone();
	tokio::spawn(async move { client.request("test", Bytes::from(payload)).await })
}

async fn cancelled(responder: &Responder<Bytes>) {
	while !responder.is_cancelled() {
		tokio::time::sleep(Duration::from_millis(1)).await;
	}
}

#[tokio::test]
async fn a_request_is_answered() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "hello");
	let (payload, responder) = server.next().await.unwrap();
	assert_eq!(payload, Bytes::from("hello"));
	responder.respond(&Bytes::from("world")).unwrap();
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("world"));
}

#[tokio::test]
async fn a_request_is_answered_without_waiting_for_a_heartbeat() {
	// Use a heartbeat interval far longer than the test, so that the request must establish its attempt itself.
	let options = Options {
		heartbeat_interval: Duration::from_secs(60),
		..options()
	};
	let messenger = TestMessenger::default();
	let server = server(&messenger, options.clone()).await;
	let record = Arc::new(Record::default());
	let client =
		Arc::new(Client::new(messenger.clone(), "test.service", options, record.clone()).unwrap());
	let request = spawn_request(&client, "hello");
	let (_, responder) = server.next().await.unwrap();
	responder.ack();
	responder.respond(&Bytes::from("world")).unwrap();
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("world"));
	assert_eq!(record.count("heartbeat_sent"), 0);
}

#[tokio::test]
async fn the_connections_of_a_client_share_one_response_subscription() {
	let messenger = TestMessenger::default();
	let mut answers = Vec::new();
	for subject in ["first", "second"] {
		let server =
			Server::<Bytes, Bytes>::start(&messenger, subject, options(), Arc::new(Ignore))
				.await
				.unwrap();
		answers.push(tokio::spawn(async move {
			while let Some((request, responder)) = server.next().await {
				responder.respond(&request).unwrap();
			}
		}));
	}
	let client = client(&messenger, options());
	for subject in ["first", "second"] {
		let response = client.request(subject, Bytes::from(subject)).await.unwrap();
		assert_eq!(response, Bytes::from(subject));
	}
	assert_eq!(messenger.subscriptions("test.service."), 1);
	for answer in answers {
		answer.abort();
	}
}

#[tokio::test]
async fn a_request_sent_before_the_server_starts_is_resent_when_the_server_announces() {
	// Use an ack timeout and retry backoff far longer than the test, so that only the announcement can deliver the request in time.
	let options = Options {
		attempt_time_to_live: Duration::from_secs(60),
		heartbeat_interval: Duration::from_secs(30),
		idle_timeout: Duration::from_secs(60),
		request_ack_timeout: Duration::from_secs(60),
		retry: tangram_futures::retry::Options {
			backoff: Duration::from_secs(30),
			jitter: Duration::ZERO,
			max_delay: Duration::from_secs(30),
			max_retries: 3,
		},
	};
	let messenger = TestMessenger::default();
	let client = client(&messenger, options.clone());
	let request = spawn_request(&client, "early");
	tokio::time::sleep(Duration::from_millis(50)).await;
	let server = server(&messenger, options).await;
	let (_, responder) = tokio::time::timeout(Duration::from_secs(5), server.next())
		.await
		.expect("the announcement must resend the request")
		.unwrap();
	responder.respond(&Bytes::from("late")).unwrap();
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("late"));
}

#[tokio::test]
async fn heartbeats_keep_a_request_alive_while_the_server_takes_longer_than_the_attempt_time_to_live()
 {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "slow");
	let (_, responder) = server.next().await.unwrap();
	responder.ack();
	tokio::time::sleep(options().attempt_time_to_live * 3).await;
	assert!(!responder.is_cancelled());
	responder.respond(&Bytes::from("done")).unwrap();
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("done"));
}

#[tokio::test]
async fn each_request_is_delivered_once_and_answered_under_loss_duplication_and_reordering() {
	let messenger = TestMessenger::with_faults(3, 4, 5);
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let payloads = Vec::from_fn(16, |index| index.to_string());
	let requests = payloads
		.iter()
		.map(|payload| {
			let client = client.clone();
			let payload = Bytes::from(payload.clone());
			tokio::spawn(async move { client.request("test", payload).await })
		})
		.collect::<Vec<_>>();
	let answer = tokio::spawn(async move {
		let mut delivered = Vec::new();
		while delivered.len() < 16 {
			let (payload, responder) = server.next().await.unwrap();
			delivered.push(payload.clone());
			responder.respond(&payload).unwrap();
		}
		(server, delivered)
	});
	for (payload, request) in payloads.iter().zip(requests) {
		assert_eq!(
			request.await.unwrap().unwrap(),
			Bytes::from(payload.clone())
		);
	}
	let (_server, mut delivered) = answer.await.unwrap();
	delivered.sort();
	delivered.dedup();
	assert_eq!(
		delivered.len(),
		16,
		"each request must be delivered exactly once"
	);
}

#[tokio::test]
async fn a_request_is_resent_until_the_server_acknowledges_it() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let record = Arc::new(Record::default());
	let client = Arc::new(
		Client::new(messenger.clone(), "test.service", options(), record.clone()).unwrap(),
	);
	let request = spawn_request(&client, "retained");
	let (_, responder) = server.next().await.unwrap();

	// The server holds the acknowledgment, so the client resends.
	tokio::time::sleep(options().request_ack_timeout * 3).await;
	assert!(record.count("request_sent") > 1);
	assert_eq!(record.count("acknowledged"), 0);

	// Once acknowledged, the client stops resending.
	responder.ack();
	tokio::time::timeout(Duration::from_secs(5), async {
		while record.count("acknowledged") == 0 {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.unwrap();
	let sent = record.count("request_sent");
	tokio::time::sleep(options().request_ack_timeout * 3).await;
	assert_eq!(record.count("request_sent"), sent);
	responder.respond(&Bytes::from("done")).unwrap();
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("done"));
}

#[tokio::test]
async fn dropping_a_request_cancels_it_at_the_server() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "drop");
	let (_, responder) = server.next().await.unwrap();
	request.abort();
	tokio::time::timeout(Duration::from_secs(5), cancelled(&responder))
		.await
		.expect("the request must be cancelled");
}

#[tokio::test]
async fn the_server_cancels_the_requests_of_an_attempt_whose_heartbeats_stop() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let _request = spawn_request(&client, "abandoned");
	let (_, responder) = server.next().await.unwrap();
	client.stop();
	tokio::time::timeout(options().attempt_time_to_live * 5, cancelled(&responder))
		.await
		.expect("the attempt must expire");
}

#[tokio::test]
async fn a_request_times_out_without_a_server() {
	let messenger = TestMessenger::default();
	let client = client(&messenger, options());
	let result = spawn_request(&client, "nobody").await.unwrap();
	assert!(matches!(result, Err(Error::Timeout)));
}

#[tokio::test]
async fn requests_on_one_subject_have_distinct_owners() {
	let messenger = TestMessenger::default();
	let first = server(&messenger, options()).await;
	let second = server(&messenger, options()).await;
	let client = client(&messenger, options());
	for (name, owner, other) in [("one", &first, &second), ("two", &second, &first)] {
		let request = spawn_request(&client, name);
		drop(other.next().await.unwrap());
		let (payload, responder) = owner.next().await.unwrap();
		responder.ack();
		responder.respond(&payload).unwrap();
		assert_eq!(request.await.unwrap().unwrap(), Bytes::from(name));
	}
}

#[tokio::test]
async fn an_accepted_request_is_not_reassigned() {
	let messenger = TestMessenger::default();
	let first = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let ack = Arc::new(tokio::sync::Notify::new());
	let signal = ack.clone();
	let request = tokio::spawn(async move {
		client
			.request_with_ack("test", Bytes::from("one"), Some(&signal))
			.await
	});
	let (_, responder) = first.next().await.unwrap();
	responder.ack();
	ack.notified().await;
	drop(first);
	let _second = server(&messenger, options()).await;
	assert!(matches!(request.await.unwrap(), Err(Error::OwnerLost)));
}
#[tokio::test]
async fn stopping_the_client_fails_its_pending_requests() {
	let messenger = TestMessenger::default();
	let _server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "stop");
	tokio::time::sleep(Duration::from_millis(50)).await;
	client.stop();
	let result = request.await.unwrap();
	assert!(matches!(result, Err(Error::Stopped)));
}

#[tokio::test]
async fn requests_to_a_subject_share_one_connection_until_it_is_idle() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let record = Arc::new(Record::default());
	let client = Arc::new(
		Client::new(messenger.clone(), "test.service", options(), record.clone()).unwrap(),
	);
	let answer = tokio::spawn(async move {
		while let Some((request, responder)) = server.next().await {
			responder.respond(&request).unwrap();
		}
	});

	// Concurrent requests share one connection.
	let first = spawn_request(&client, "first");
	let second = spawn_request(&client, "second");
	first.await.unwrap().unwrap();
	second.await.unwrap().unwrap();
	assert_eq!(record.count("started"), 1);

	// A request after the connection has been idle starts a new one.
	tokio::time::sleep(options().idle_timeout * 3).await;
	spawn_request(&client, "third").await.unwrap().unwrap();
	assert_eq!(record.count("started"), 2);
	answer.abort();
}

#[tokio::test]
async fn the_server_status_counts_unacknowledged_responses_until_they_are_acknowledged() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "status");
	let (_, responder) = server.next().await.unwrap();
	assert_eq!(server.status().attempts, 1);
	let payload = Bytes::from(vec![42; 65536]);
	responder.respond(&payload).unwrap();
	request.await.unwrap().unwrap();
	tokio::time::timeout(Duration::from_secs(5), async {
		while server.status().unacknowledged != 0 || !payload.is_unique() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("the response must be acknowledged");
}

#[tokio::test]
async fn a_stopped_server_finishes_once_its_responses_are_acknowledged() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "drain");
	let (_, responder) = server.next().await.unwrap();
	responder.respond(&Bytes::from("ok")).unwrap();
	server.stop();
	tokio::time::timeout(options().attempt_time_to_live * 5, server.wait())
		.await
		.expect("the server must finish");
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("ok"));
	assert!(server.next().await.is_none());
}

#[tokio::test]
async fn a_stopped_server_does_not_deliver_new_requests() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	server.stop();
	server.wait().await;
	let client = client(&messenger, options());
	let result = spawn_request(&client, "late").await.unwrap();
	assert!(matches!(result, Err(Error::Timeout)));
	assert!(server.next().await.is_none());
}

#[tokio::test]
async fn a_stray_cancellation_does_not_affect_a_request() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "mine");
	let (_, responder) = server.next().await.unwrap();
	let message = Message::Cancel {
		attempt: Some("unknown".to_owned()),
		client: "unknown".to_owned(),
		id: "unknown".to_owned(),
	};
	messenger
		.publish(server_subject("test"), message)
		.await
		.unwrap();
	responder.respond(&Bytes::from("ok")).unwrap();
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("ok"));
}

#[tokio::test]
async fn invalid_options_are_rejected() {
	let messenger = TestMessenger::default();
	let invalid = [
		Options {
			request_ack_timeout: Duration::ZERO,
			..options()
		},
		Options {
			retry: tangram_futures::retry::Options {
				backoff: Duration::ZERO,
				..options().retry
			},
			..options()
		},
		Options {
			retry: tangram_futures::retry::Options {
				max_delay: Duration::ZERO,
				..options().retry
			},
			..options()
		},
	];
	for options in invalid {
		let result =
			Server::<Bytes, Bytes>::start(&messenger, "test", options, Arc::new(Ignore)).await;
		assert!(matches!(result, Err(Error::Options(_))));
	}
}

#[test]
fn messages_roundtrip() {
	let string = || "value".to_owned();
	for message in [
		Message::ResponseAck {
			attempt: string(),
			id: string(),
		},
		Message::Announce,
		Message::Cancel {
			attempt: Some(string()),
			client: string(),
			id: string(),
		},
		Message::Cancel {
			attempt: None,
			client: string(),
			id: string(),
		},
		Message::Heartbeat {
			client: string(),
			id: string(),
		},
		Message::HeartbeatAck {
			attempt: string(),
			id: string(),
			time_to_live: Duration::from_millis(1234),
		},
		Message::Request {
			client: string(),
			id: String::new(),
			request: Bytes::from("request"),
		},
		Message::Request {
			client: string(),
			id: string(),
			request: Bytes::new(),
		},
		Message::RequestAck {
			attempt: string(),
			id: string(),
			time_to_live: Duration::from_millis(1234),
		},
		Message::Response {
			attempt: string(),
			id: string(),
			response: Bytes::new(),
		},
	] {
		let bytes = message.serialize().unwrap();
		assert_eq!(Message::deserialize(bytes).unwrap(), message);
	}
}

#[tokio::test]
async fn a_declined_request_can_be_accepted_after_handoff() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "handoff");
	let (_, responder) = server.next().await.unwrap();
	drop(responder);
	let (value, responder) = server.next().await.unwrap();
	responder.respond(&value).unwrap();
	assert_eq!(request.await.unwrap().unwrap(), Bytes::from("handoff"));
}

#[tokio::test]
async fn a_relay_waits_for_the_response_ack() {
	let messenger = TestMessenger::default();
	let server = server(&messenger, options()).await;
	let client = client(&messenger, options());
	let request = spawn_request(&client, "relay");
	let (_, responder) = server.next().await.unwrap();
	let payload = Bytes::from("ok");
	let mut delivery = std::pin::pin!(responder.respond_confirmed(&payload));
	assert!(futures::poll!(&mut delivery).is_pending());
	assert_eq!(request.await.unwrap().unwrap(), payload);
	assert!(delivery.await.unwrap());
}
