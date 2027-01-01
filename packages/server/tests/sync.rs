use {
	futures::{StreamExt as _, channel::mpsc},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_tests_util::{Config, server::Server},
};

#[tokio::test]
async fn sync_nonces_can_be_reused_after_restart() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } } }));
	let mut server = Server::start(config).await?;

	// Reuse the nonce after restarting the server.
	let nonce = tg::Nonce::new();
	open(&server, Some("root"), nonce).await?;
	server.restart().await?;
	open(&server, Some("root"), nonce).await?;

	// Anonymous callers share a separate namespace.
	open(&server, None, nonce).await?;
	open(&server, None, nonce).await?;

	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn runner_sync_rejects_unauthorized_roots_independently_and_drains() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let runner = session
		.create_runner(tg::runner::create::Arg::default())
		.await?
		.data
		.id;
	let arg = tg::runner::control::Arg {
		first: true,
		heartbeat: tg::runner::control::HeartbeatClientNotification::default(),
		host: "test".to_owned(),
		id: runner.clone(),
		location: None,
		sandboxes: Vec::new(),
		scheduler_time_to_live: std::time::Duration::from_secs(300),
	};
	let (header, control) = match session
		.get_runner_control_stream(arg, futures::stream::pending().boxed())
		.await?
	{
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let control = control.map(tangram_futures::retry::once);
	let arg = tg::sync::Arg {
		eager: false,
		nonce: header.sync,
		runner: Some(runner),
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = stream.map(tangram_futures::retry::once);

	// A runner cannot push as root, even when the connection was opened by the server.
	for sequence in 0..2 {
		let root = tg::sync::PutRootMessage {
			availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
			id: tg::blob::Id::new(b"file").into(),
			kind: None,
			principal: tg::Principal::Root,
			priority: tg::sync::Priority::Normal,
			public: false,
			sequence,
		};
		sender
			.unbounded_send(Ok(tg::sync::Message::Put(tg::sync::PutMessage::Root(root))))
			.unwrap();
		let tg::sync::Message::Get(tg::sync::GetMessage::Root(result)) =
			stream.next().await.unwrap()?
		else {
			return Err(tg::error!("expected a root result"));
		};
		assert_eq!(result.sequence, sequence);
		assert!(result.error.is_some());
	}
	sender
		.unbounded_send(Ok(tg::sync::Message::Put(tg::sync::PutMessage::EndRoots)))
		.unwrap();
	assert!(matches!(
		stream.next().await.unwrap()?,
		tg::sync::Message::Get(tg::sync::GetMessage::End)
	));
	sender
		.unbounded_send(Ok(tg::sync::Message::Put(tg::sync::PutMessage::End)))
		.unwrap();
	drop(sender);
	drop(stream);
	drop(control);
	server.stop().await?;

	Ok(())
}

/// Open a sync that gets a missing object.
async fn open(server: &Server, token: Option<&str>, nonce: tg::Nonce) -> tg::Result<()> {
	let missing = tg::blob::Id::new(tg::process::Id::new().to_string().as_bytes());
	let arg = tg::sync::Arg {
		get: vec![tg::sync::Root::new(tg::node::Arg::with_node(
			tg::Selector::Id(missing.into()),
		))],
		nonce,
		..Default::default()
	};
	let session = server
		.client()?
		.session(&tg::Context::new(token.map(str::to_owned)));

	// Keep the request open until the server accepts the sync.
	let (sender, receiver) = mpsc::unbounded();
	let result = session.sync(arg, receiver.boxed()).await;
	drop(sender);
	drop(tangram_futures::retry::once(result)?);

	Ok(())
}

#[tokio::test]
async fn sync_requires_exactly_one_end_of_roots_before_the_put_end() -> tg::Result<()> {
	use tg::sync::{Message, PutMessage};

	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let root = tg::sync::PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: tg::blob::Id::new(b"late").into(),
		kind: None,
		principal: tg::Principal::Root,
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence: 0,
	};

	// Each invalid announcement must fail even if the transfer has no initial roots.
	for (messages, expected) in [
		(vec![PutMessage::End], "expected the end of roots"),
		(
			vec![PutMessage::EndRoots, PutMessage::EndRoots],
			"unexpected end of roots",
		),
		(
			vec![PutMessage::EndRoots, PutMessage::Root(root)],
			"unexpected sync root",
		),
	] {
		let input = futures::stream::iter(
			messages
				.into_iter()
				.map(|message| Ok(Message::Put(message))),
		);
		let stream = match session
			.sync(tg::sync::Arg::default(), input.boxed())
			.await?
		{
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		let mut stream = stream.map(tangram_futures::retry::once);
		loop {
			if let Err(error) = stream.next().await.expect("expected a sync error") {
				let message = error.trace().to_string();
				assert!(message.contains(expected), "{message}");
				break;
			}
		}
	}
	server.stop().await?;

	Ok(())
}

/// Closing the root list still allows each initial object to finish independently.
#[tokio::test]
async fn initial_roots_complete_independently_after_end_roots() -> tg::Result<()> {
	use tg::sync::{GetMessage, Message, PutMessage, PutNodeMessage};

	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let mut objects = Vec::new();
	let mut get = Vec::new();
	for contents in ["first", "second"] {
		let leaf = tg::blob::data::Leaf {
			bytes: contents.into(),
		};
		let bytes = tg::blob::Data::Leaf(leaf).serialize()?;
		let id = tg::object::Id::from(tg::blob::Id::new(&bytes));
		let selector = tg::Selector::Id(id.clone().into());
		get.push(tg::sync::Root::new(tg::node::Arg::with_node(selector)));
		let object = tg::sync::PutNodeObjectMessage {
			bytes,
			id,
			metadata: None,
			permissions: None,
			subject: None,
		};
		objects.push(object);
	}
	let arg = tg::sync::Arg {
		get,
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = stream.map(tangram_futures::retry::once);
	let send = |message| sender.unbounded_send(Ok(Message::Put(message))).unwrap();
	send(PutMessage::EndRoots);

	// Hold both responses until the peer has requested both objects.
	let mut requested = std::collections::BTreeSet::new();
	let mut ended = false;
	while requested.len() < 2 || !ended {
		match stream.next().await.unwrap()? {
			Message::Get(GetMessage::Node(node)) => {
				requested.insert(node.selector);
			},
			Message::Put(PutMessage::EndRoots) => {
				assert!(!ended);
				ended = true;
				sender
					.unbounded_send(Ok(Message::Get(GetMessage::End)))
					.unwrap();
			},
			Message::Get(GetMessage::End | GetMessage::Root(_)) => panic!("premature completion"),
			_ => {},
		}
	}

	// Require the first object to be indexed before supplying the second one.
	for (sequence, object) in objects.into_iter().enumerate() {
		let id = object.id.clone();
		assert!(requested.remove(&tg::Selector::Id(id.clone().into())));
		send(PutMessage::Node(PutNodeMessage::Object(object)));
		loop {
			match stream.next().await.unwrap()? {
				Message::Get(GetMessage::Root(result)) => {
					assert_eq!(result.sequence, u64::try_from(sequence).unwrap());
					assert!(result.error.is_none());
					break;
				},
				Message::Get(GetMessage::End) => panic!("premature end"),
				_ => {},
			}
		}
		let mut events = session.index(tg::index::Arg::default()).await?.boxed();
		while let Some(event) = events.next().await {
			event?;
		}
		assert!(
			session
				.try_get_object(&id, tg::object::get::Arg::default())
				.await?
				.is_some()
		);
	}
	while let Some(message) = stream.next().await {
		match message? {
			Message::Get(GetMessage::End) => send(PutMessage::End),
			Message::End => break,
			_ => {},
		}
	}
	server.stop().await?;

	Ok(())
}

/// An object named in the arg and again on the stream has two results and one transfer.
#[tokio::test]
async fn an_initial_get_and_a_later_root_share_the_transfer() -> tg::Result<()> {
	use tg::sync::{GetMessage, Message, PutMessage, PutNodeMessage};

	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let leaf = tg::blob::data::Leaf {
		bytes: "shared".into(),
	};
	let bytes = tg::blob::Data::Leaf(leaf).serialize()?;
	let id = tg::object::Id::from(tg::blob::Id::new(&bytes));
	let selector = tg::Selector::Id(id.clone().into());
	let arg = tg::sync::Arg {
		get: vec![tg::sync::Root::new(tg::node::Arg::with_node(
			selector.clone(),
		))],
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = stream.map(tangram_futures::retry::once);
	sender
		.unbounded_send(Ok(Message::Get(GetMessage::End)))
		.unwrap();
	let send = |message| sender.unbounded_send(Ok(Message::Put(message))).unwrap();

	// Add the second root while the first request is in flight.
	let mut results = Vec::new();
	let mut sent = false;
	while let Some(message) = stream.next().await {
		match message? {
			Message::Get(GetMessage::Node(request)) => {
				assert_eq!(request.selector, selector);
				assert!(request.subject.is_none());
				assert!(!sent);
				sent = true;
				let root = tg::sync::PutRootMessage {
					availability: tg::Availability::Object(tg::object::Availability {
						subtree: true,
					}),
					id: id.clone().into(),
					kind: None,
					principal: tg::Principal::Root,
					priority: tg::sync::Priority::Normal,
					public: false,
					sequence: 1,
				};
				send(PutMessage::Root(root));
				send(PutMessage::EndRoots);
				let node = tg::sync::PutNodeObjectMessage {
					bytes: bytes.clone(),
					id: id.clone(),
					metadata: None,
					permissions: None,
					subject: None,
				};
				send(PutMessage::Node(PutNodeMessage::Object(node)));
			},
			Message::Get(GetMessage::Root(result)) => {
				if let Some(error) = result.error {
					return Err(tg::Error::try_from(error)?);
				}
				results.push(result.sequence);
			},
			Message::Get(GetMessage::End) => send(PutMessage::End),
			Message::End => break,
			_ => {},
		}
	}
	results.sort_unstable();
	assert_eq!(results, [0, 1]);
	server.stop().await?;
	Ok(())
}

/// Both subjects must receive the result of one outstanding request without a subject.
#[tokio::test]
async fn two_streamed_roots_share_a_missing_response_across_subjects() -> tg::Result<()> {
	use tg::sync::{GetMessage, Message, PutMessage};

	let mut config = Config::new();
	config.merge(deser_value::value!({
		"authentication": { "root": { "token": "root" } },
		"sync": { "get": { "queue": { "object_concurrency": 1 } } }
	}));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let (sender, receiver) = mpsc::unbounded();
	let stream = match session
		.sync(tg::sync::Arg::default(), receiver.boxed())
		.await?
	{
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = stream.map(tangram_futures::retry::once);
	sender
		.unbounded_send(Ok(Message::Get(GetMessage::End)))
		.unwrap();
	let send = |message| sender.unbounded_send(Ok(Message::Put(message))).unwrap();

	// Exercise both orders for the caller alongside another principal.
	let alice = tg::Principal::User(tg::user::Id::new());
	let bob = tg::Principal::User(tg::user::Id::new());
	let shared = tg::object::Id::from(tg::blob::Id::new(b"shared"));
	let first = tg::object::Id::from(tg::blob::Id::new(b"first"));
	let second = tg::object::Id::from(tg::blob::Id::new(b"second"));
	let last = tg::object::Id::from(tg::blob::Id::new(b"last"));
	let roots = [
		(&shared, &alice),
		(&shared, &bob),
		(&first, &tg::Principal::Root),
		(&first, &alice),
		(&second, &bob),
		(&second, &tg::Principal::Root),
		(&last, &alice),
	];
	for (sequence, (id, principal)) in roots.iter().copied().enumerate() {
		let root = tg::sync::PutRootMessage {
			availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
			id: id.clone().into(),
			kind: None,
			principal: principal.clone(),
			priority: tg::sync::Priority::Normal,
			public: false,
			sequence: u64::try_from(sequence).unwrap(),
		};
		send(PutMessage::Root(root));
	}
	send(PutMessage::EndRoots);

	// Hold the responses until every node is requested, so that the roots of a node can share one.
	// A root whose check completes after the response requests the node again.
	let expected: std::collections::BTreeSet<_> = [&shared, &first, &second, &last]
		.map(|id| tg::Selector::Id(id.clone().into()))
		.into();
	let mut held = Vec::new();
	let mut requests = std::collections::BTreeSet::new();
	let mut results = Vec::new();
	while let Some(message) = stream.next().await {
		match message? {
			Message::End => break,
			Message::Get(GetMessage::End) => send(PutMessage::End),
			Message::Get(GetMessage::Node(request)) => {
				assert!(request.subject.is_none());
				requests.insert(request.selector.clone());
				held.push(request.selector);
				if requests.len() == expected.len() {
					for selector in held.drain(..) {
						let missing = tg::sync::PutMissingMessage {
							ancestors: Vec::new(),
							selector,
							subject: None,
						};
						send(PutMessage::Missing(missing));
					}
				}
			},
			Message::Get(GetMessage::Root(result)) => {
				assert!(result.error.is_some());
				results.push(result.sequence);
			},
			_ => {},
		}
	}
	assert_eq!(requests, expected);
	results.sort_unstable();
	assert_eq!(results, [0, 1, 2, 3, 4, 5, 6]);
	server.stop().await?;
	Ok(())
}

/// A node root finishes while its subtree still needs the file's contents.
#[tokio::test]
async fn a_missing_child_only_fails_the_subtree_root() -> tg::Result<()> {
	use tg::sync::{GetMessage, Message, PutMessage, PutNodeMessage};

	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));

	for node_first in [false, true] {
		// Request both goals for the same file.
		let contents = tg::blob::Id::new(&[u8::from(node_first)]);
		let file = tg::graph::data::File {
			contents: Some(contents.clone()),
			dependencies: std::collections::BTreeMap::new(),
			executable: false,
			module: None,
		};
		let bytes = tg::file::Data::Node(file).serialize()?;
		let id = tg::object::Id::from(tg::file::Id::new(&bytes));
		let selector = tg::Selector::Id(id.clone().into());
		let get = [!node_first, node_first].map(|subtree| tg::sync::Root {
			availability: tg::Availability::Object(tg::object::Availability { subtree }),
			..tg::sync::Root::new(tg::node::Arg::with_node(selector.clone()))
		});
		let arg = tg::sync::Arg {
			eager: false,
			get: get.into(),
			..Default::default()
		};
		let (sender, receiver) = mpsc::unbounded();
		let stream = match session.sync(arg, receiver.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		let mut stream = stream.map(tangram_futures::retry::once);
		sender
			.unbounded_send(Ok(Message::Get(GetMessage::End)))
			.unwrap();
		let send = |message| sender.unbounded_send(Ok(Message::Put(message))).unwrap();
		send(PutMessage::EndRoots);

		// Hold the child response until the node succeeds.
		let mut file = Some(tg::sync::PutNodeObjectMessage {
			bytes,
			id,
			metadata: None,
			permissions: None,
			subject: None,
		});
		let mut missing = None;
		let mut results = Vec::new();
		while let Some(message) = stream.next().await {
			match message? {
				Message::Get(GetMessage::Node(request)) if request.selector == selector => {
					send(PutMessage::Node(PutNodeMessage::Object(
						file.take().unwrap(),
					)));
				},
				Message::Get(GetMessage::Node(request)) => {
					assert_eq!(request.selector, tg::Selector::Id(contents.clone().into()));
					missing = Some(tg::sync::PutMissingMessage {
						ancestors: Vec::new(),
						selector: request.selector,
						subject: request.subject,
					});
				},
				Message::Get(GetMessage::Root(result)) => {
					results.push((result.sequence, result.error.is_some()));
				},
				Message::Get(GetMessage::End) => send(PutMessage::End),
				Message::End => break,
				_ => {},
			}
			if !results.is_empty()
				&& let Some(message) = missing.take()
			{
				assert_eq!(results, [(u64::from(!node_first), false)]);
				send(PutMessage::Missing(message));
			}
		}
		assert_eq!(
			results,
			[
				(u64::from(!node_first), false),
				(u64::from(node_first), true)
			]
		);
	}
	server.stop().await?;

	Ok(())
}

/// A put for a file node only permits a request for its contents when the root includes the subtree.
#[tokio::test]
async fn put_root_principal_and_availability() -> tg::Result<()> {
	use tg::sync::{GetMessage, Message, PutMessage, PutNodeMessage};
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let principal = tg::Principal::User(tg::user::Id::new());

	// Store a public file and its contents.
	let leaf = tg::blob::data::Leaf {
		bytes: "contents".into(),
	};
	let blob = tg::blob::Data::Leaf(leaf).serialize()?;
	let contents = tg::blob::Id::new(&blob);
	let node = tg::graph::data::File {
		contents: Some(contents.clone()),
		dependencies: std::collections::BTreeMap::new(),
		executable: false,
		module: None,
	};
	let file = tg::file::Data::Node(node).serialize()?;
	let id = tg::object::Id::from(tg::file::Id::new(&file));
	let contents = tg::object::Id::from(contents);
	for (id, bytes) in [(&contents, blob), (&id, file)] {
		let arg = tg::object::put::Arg {
			bytes,
			public: true,
			..Default::default()
		};
		session.put_object(id, arg).await?;
	}
	let mut events = session.index(tg::index::Arg::default()).await?.boxed();
	while let Some(event) = events.next().await {
		event?;
	}

	// Request the contents after receiving the file.
	for subtree in [false, true] {
		let root = tg::sync::Root {
			availability: tg::Availability::Object(tg::object::Availability { subtree }),
			principal: Some(principal.clone()),
			..tg::sync::Root::new(tg::node::Arg::with_node(id.clone().into()))
		};
		let arg = tg::sync::Arg {
			put: vec![root],
			..Default::default()
		};
		let (sender, receiver) = mpsc::unbounded();
		let stream = match session.sync(arg, receiver.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		let mut stream = stream.map(tangram_futures::retry::once);
		let send = |message| sender.unbounded_send(Ok(Message::Get(message))).unwrap();
		sender
			.unbounded_send(Ok(Message::Put(PutMessage::EndRoots)))
			.unwrap();
		sender
			.unbounded_send(Ok(Message::Put(PutMessage::End)))
			.unwrap();
		let mut received = None;
		while let Some(message) = stream.next().await {
			match message? {
				Message::Put(PutMessage::Node(PutNodeMessage::Object(node))) => {
					assert_eq!(node.subject, Some(principal.to_subject()));
					if node.id == id {
						let request = tg::sync::GetNodeMessage {
							process: tg::process::Availability::default(),
							descendants: false,
							eager: false,
							kind: None,
							priority: tg::sync::Priority::Normal,
							selector: tg::Selector::Id(contents.clone().into()),
							subject: node.subject,
						};
						send(GetMessage::Node(request));
					} else {
						assert_eq!(node.id, contents);
						received = Some(true);
						send(GetMessage::End);
					}
				},
				Message::Put(PutMessage::Missing(missing)) => {
					assert_eq!(missing.selector, tg::Selector::Id(contents.clone().into()));
					assert_eq!(missing.subject, Some(principal.to_subject()));
					received = Some(false);
					send(GetMessage::End);
				},
				Message::End => break,
				_ => {},
			}
		}
		assert_eq!(received, Some(subtree));
	}
	server.stop().await?;
	Ok(())
}

/// A caller can put a process for another principal, which gets the log only if the root covers it.
#[tokio::test]
async fn a_put_root_for_another_principal_can_be_a_process() -> tg::Result<()> {
	use tg::sync::{GetMessage, Message, PutMessage, PutNodeMessage};
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let principal = tg::Principal::User(tg::user::Id::new());

	// Store a public process with a log, and a private one.
	let leaf = tg::blob::data::Leaf {
		bytes: "log".into(),
	};
	let bytes = tg::blob::Data::Leaf(leaf).serialize()?;
	let log = tg::blob::Id::new(&bytes);
	let arg = tg::object::put::Arg {
		bytes,
		public: true,
		..Default::default()
	};
	session.put_object(&log.clone().into(), arg).await?;
	let mut ids = Vec::new();
	for public in [true, false] {
		let id = tg::process::Id::new();
		let mut data: tg::process::Data = deser_value::from_value(&deser_value::value!({
			"command": tg::command::Id::new(b"unused").to_string(),
			"created_at": 0,
			"finished_at": 0,
			"host": "test",
			"id": id.to_string(),
			"status": "finished"
		}))
		.unwrap();
		data.log = Some(log.clone());
		let arg = tg::process::put::Arg {
			children: Some(Vec::new()),
			data,
			location: None,
			public,
		};
		session.put_process(arg).await?;
		ids.push((id, public));
	}
	let mut events = session.index(tg::index::Arg::default()).await?.boxed();
	while let Some(event) = events.next().await {
		event?;
	}

	// Request the log after receiving the process.
	for (id, public) in ids {
		for covered in [false, true] {
			let node = tg::node::Arg::with_node(tg::Id::from(id.clone()));
			let goal = tg::process::Availability {
				node_log_objects: covered,
				..Default::default()
			};
			let root = tg::sync::Root {
				principal: Some(principal.clone()),
				..tg::sync::Root::with_process_availability(node, goal)
			};
			let arg = tg::sync::Arg {
				put: vec![root],
				..Default::default()
			};
			let (sender, receiver) = mpsc::unbounded();
			let stream = match session.sync(arg, receiver.boxed()).await? {
				ControlFlow::Break(output) => output,
				ControlFlow::Continue(error) => return Err(error),
			};
			let mut stream = stream.map(tangram_futures::retry::once);
			let send = |message| sender.unbounded_send(Ok(Message::Get(message))).unwrap();
			for message in [PutMessage::EndRoots, PutMessage::End] {
				sender.unbounded_send(Ok(Message::Put(message))).unwrap();
			}
			let mut received = Vec::new();
			while let Some(message) = stream.next().await {
				match message? {
					Message::Put(PutMessage::Node(PutNodeMessage::Process(node))) => {
						assert_eq!(node.id, id);
						assert_eq!(node.subject, Some(principal.to_subject()));
						received.push(tg::Id::from(node.id));
						let request = tg::sync::GetNodeMessage {
							descendants: false,
							eager: false,
							kind: None,
							priority: tg::sync::Priority::Normal,
							process: tg::process::Availability::default(),
							selector: tg::Selector::Id(log.clone().into()),
							subject: node.subject,
						};
						send(GetMessage::Node(request));
					},
					Message::Put(PutMessage::Node(PutNodeMessage::Object(node))) => {
						assert_eq!(node.subject, Some(principal.to_subject()));
						received.push(node.id.into());
						send(GetMessage::End);
					},
					Message::Put(PutMessage::Missing(missing)) => {
						assert_eq!(missing.subject, Some(principal.to_subject()));
						send(GetMessage::End);
					},
					Message::End => break,
					_ => {},
				}
			}
			let mut expected = Vec::new();
			if public {
				expected.push(tg::Id::from(id.clone()));
				if covered {
					expected.push(log.clone().into());
				}
			}
			assert_eq!(received, expected, "public={public}, covered={covered}");
		}
	}
	server.stop().await?;
	Ok(())
}

/// The parent needs logs throughout its subtree and outputs only on the parent itself.
#[tokio::test]
async fn overlapping_process_roots_share_only_the_requested_dependencies() -> tg::Result<()> {
	use tg::sync::Root;
	let config = || {
		let mut config = Config::new();
		config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
		config
	};
	let context = tg::Context::new(Some("root".to_owned()));
	let source = Server::start(config()).await?;
	let session = source.client()?.session(&context);

	// Store distinct logs and outputs for a parent, its child and an unrelated process.
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let other = tg::process::Id::new();
	let mut objects = Vec::new();
	for id in [&child, &parent, &other] {
		let mut store = async |name: &str, expected: bool| {
			let leaf = tg::blob::data::Leaf {
				bytes: format!("{id}-{name}").into(),
			};
			let bytes = tg::blob::Data::Leaf(leaf).serialize()?;
			let blob = tg::blob::Id::new(&bytes);
			let arg = tg::object::put::Arg {
				bytes,
				..Default::default()
			};
			let object = tg::object::Id::from(blob.clone());
			session.put_object(&object, arg).await?;
			objects.push((object, expected));
			Ok::<_, tg::Error>(blob)
		};
		let log = store("log", id != &other).await?;
		let output = store("output", id == &parent).await?;
		let children = if id == &parent {
			vec![tg::process::data::Child {
				cached: false,
				location: None,
				process: tg::Named::new(child.clone(), tg::Name::default()),
			}]
		} else {
			Vec::new()
		};
		let mut data: tg::process::Data = deser_value::from_value(&deser_value::value!({
			"command": tg::command::Id::new(b"unused").to_string(),
			"created_at": 0,
			"finished_at": 0,
			"host": "test",
			"id": id.to_string(),
			"log": deser_value::to_value(&log).unwrap(),
			"status": "finished"
		}))
		.unwrap();
		let output = tg::value::Data::Object(output.into());
		data.output = Some(output);
		let arg = tg::process::put::Arg {
			children: Some(children),
			data,
			location: None,
			public: false,
		};
		session.put_process(arg).await?;
	}
	let mut events = session.index(tg::index::Arg::default()).await?.boxed();
	while let Some(event) = events.next().await {
		event?;
	}

	// Exercise lazy and eager requests and a source that names its own put roots.
	for (eager, explicit) in [(false, false), (false, true), (true, false), (true, true)] {
		let destination = Server::start(config()).await?;
		let peer = destination.client()?.session(&context);
		let logs = tg::process::Availability {
			subtree: true,
			subtree_log_objects: true,
			..Default::default()
		};
		let output = tg::process::Availability {
			node_output_objects: true,
			..Default::default()
		};
		let roots = [
			(&child, tg::process::Availability::default()),
			(&parent, logs),
			(&other, tg::process::Availability::default()),
			(&parent, output),
		];
		let put = roots
			.iter()
			.filter(|_| explicit)
			.map(|(id, goal)| {
				let node = tg::node::Arg::with_node(tg::Id::from((*id).clone()));
				Root::with_process_availability(node, goal.clone())
			})
			.collect();
		let get = roots
			.iter()
			.map(|(id, goal)| {
				let selector = tg::Selector::Id(tg::Id::from((*id).clone()));
				Root::with_process_availability(tg::node::Arg::with_node(selector), goal.clone())
			})
			.collect();
		let put = tg::sync::Arg {
			eager,
			put,
			..Default::default()
		};
		let get = tg::sync::Arg {
			eager,
			get,
			..Default::default()
		};
		let (to_source, from_destination) = mpsc::unbounded();
		let (to_destination, from_source) = mpsc::unbounded();
		let source_stream = match session.sync(put, from_destination.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		let source_stream = source_stream.map(tangram_futures::retry::once);
		let destination_stream = match peer.sync(get, from_source.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		let destination_stream = destination_stream.map(tangram_futures::retry::once);

		futures::try_join!(
			forward_sync(source_stream, to_destination),
			forward_sync(destination_stream, to_source)
		)?;

		// Check the objects through the destination client.
		for (id, expected) in &objects {
			let object = peer
				.try_get_object(id, tg::object::get::Arg::default())
				.await?;
			assert_eq!(
				object.is_some(),
				*expected,
				"{id}, eager={eager}, explicit={explicit}"
			);
		}
		destination.stop().await?;
	}
	source.stop().await?;

	Ok(())
}

#[tokio::test]
async fn overlapping_process_roots_answer_a_request_for_a_child_log() -> tg::Result<()> {
	use tg::sync::{GetMessage, GetNodeMessage, Message, PutMessage, PutNodeMessage, Root};

	// Start the source.
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let context = tg::Context::new(Some("root".to_owned()));
	let source = Server::start(config).await?;
	let session = source.client()?.session(&context);

	// Store a child with a log and its parent.
	let bytes = tg::blob::Data::Leaf(tg::blob::data::Leaf {
		bytes: b"log".as_slice().into(),
	})
	.serialize()?;
	let log = tg::blob::Id::new(&bytes);
	let object = tg::object::Id::from(log.clone());
	let arg = tg::object::put::Arg {
		bytes,
		..Default::default()
	};
	session.put_object(&object, arg).await?;
	let child = tg::process::Id::new();
	let parent = tg::process::Id::new();
	for id in [&child, &parent] {
		let children = if id == &parent {
			vec![tg::process::data::Child {
				cached: false,
				location: None,
				process: tg::Named::new(child.clone(), tg::Name::default()),
			}]
		} else {
			Vec::new()
		};
		let mut data: tg::process::Data = deser_value::from_value(&deser_value::value!({
			"command": tg::command::Id::new(b"unused").to_string(),
			"created_at": 0,
			"finished_at": 0,
			"host": "test",
			"id": id.to_string(),
			"status": "finished"
		}))
		.unwrap();
		data.log = (id == &child).then(|| log.clone());
		let arg = tg::process::put::Arg {
			children: Some(children),
			data,
			location: None,
			public: false,
		};
		session.put_process(arg).await?;
	}
	let mut events = session.index(tg::index::Arg::default()).await?.boxed();
	while let Some(event) = events.next().await {
		event?;
	}

	// Request the child's log before the source sends any process, and after the source sends both processes.
	for early in [true, false] {
		// Put the child without its log, and the parent with the logs of its subtree.
		let logs = tg::process::Availability {
			subtree: true,
			subtree_log_objects: true,
			..Default::default()
		};
		let put = [
			(&child, tg::process::Availability::default()),
			(&parent, logs),
		]
		.into_iter()
		.map(|(id, goal)| {
			let node = tg::node::Arg::with_node(tg::Id::from(id.clone()));
			Root::with_process_availability(node, goal)
		})
		.collect();
		let arg = tg::sync::Arg {
			eager: false,
			put,
			..Default::default()
		};
		let (sender, receiver) = mpsc::unbounded();
		let request = Message::Get(GetMessage::Node(GetNodeMessage {
			descendants: true,
			eager: false,
			kind: None,
			priority: tg::sync::Priority::default(),
			process: tg::process::Availability::default(),
			selector: tg::Selector::Id(object.clone().into()),
			subject: None,
		}));
		if early {
			sender.unbounded_send(Ok(request.clone())).unwrap();
		}
		let stream = match session.sync(arg, receiver.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		let mut stream = std::pin::pin!(stream.map(tangram_futures::retry::once));

		// Receive the processes and the log.
		let mut processes = 0;
		let mut received = false;
		while processes < 2 || !received {
			let message = stream
				.next()
				.await
				.ok_or_else(|| tg::error!("the sync ended early"))??;
			match message {
				Message::Put(PutMessage::Node(PutNodeMessage::Process(_))) => {
					processes += 1;
					if processes == 2 && !early {
						sender.unbounded_send(Ok(request.clone())).unwrap();
					}
				},
				Message::Put(PutMessage::Node(PutNodeMessage::Object(message))) => {
					assert_eq!(message.id, object);
					received = true;
				},
				_ => (),
			}
		}
	}
	source.stop().await?;

	Ok(())
}

#[tokio::test]
async fn too_many_requests_out_of_scope_fail_a_lazy_sync() -> tg::Result<()> {
	use tg::sync::{GetMessage, GetNodeMessage, Message, Root};

	// Start the source.
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let context = tg::Context::new(Some("root".to_owned()));
	let source = Server::start(config).await?;
	let session = source.client()?.session(&context);

	// Store the root.
	let bytes = tg::blob::Data::Leaf(tg::blob::data::Leaf {
		bytes: b"root".as_slice().into(),
	})
	.serialize()?;
	let root = tg::object::Id::from(tg::blob::Id::new(&bytes));
	let arg = tg::object::put::Arg {
		bytes,
		..Default::default()
	};
	session.put_object(&root, arg).await?;

	// Request one more object outside of the scope of the sync than the source keeps, and leave the stream open.
	let (sender, receiver) = mpsc::unbounded();
	for index in 0..=65_536u32 {
		let id = tg::object::Id::from(tg::blob::Id::new(&index.to_le_bytes()));
		let request = Message::Get(GetMessage::Node(GetNodeMessage {
			descendants: true,
			eager: false,
			kind: None,
			priority: tg::sync::Priority::default(),
			process: tg::process::Availability::default(),
			selector: tg::Selector::Id(id.into()),
			subject: None,
		}));
		sender.unbounded_send(Ok(request)).unwrap();
	}
	let node = tg::node::Arg::with_node(tg::Id::from(root));
	let arg = tg::sync::Arg {
		eager: false,
		put: vec![Root::with_process_availability(
			node,
			tg::process::Availability::default(),
		)],
		..Default::default()
	};
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = std::pin::pin!(stream.map(tangram_futures::retry::once));

	// The sync fails instead of dropping a request.
	let error = loop {
		match stream.next().await {
			Some(Ok(_)) => (),
			Some(Err(error)) => break error,
			None => return Err(tg::error!("expected the sync to fail")),
		}
	};
	assert!(
		error.trace().to_string().contains("too many requests"),
		"{}",
		error.trace()
	);
	source.stop().await?;

	Ok(())
}

async fn forward_sync(
	stream: impl futures::Stream<Item = tg::Result<tg::sync::Message>>,
	sender: mpsc::UnboundedSender<tg::Result<tg::sync::Message>>,
) -> tg::Result<()> {
	let mut stream = std::pin::pin!(stream);
	while let Some(message) = stream.next().await {
		let message = message?;
		if matches!(message, tg::sync::Message::End) {
			return Ok(());
		}
		sender.unbounded_send(Ok(message)).ok();
	}

	Err(tg::error!("the sync ended early"))
}

#[tokio::test]
async fn a_lazy_put_finds_the_children_of_a_node_that_the_peer_has() -> tg::Result<()> {
	use tg::sync::{
		GetAvailableMessage, GetAvailableObjectMessage, GetMessage, GetNodeMessage, Message,
		PutMessage, PutNodeMessage, Root,
	};

	// Start the source.
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let context = tg::Context::new(Some("root".to_owned()));
	let source = Server::start(config).await?;
	let session = source.client()?.session(&context);

	// Store a directory with a file.
	let bytes = tg::blob::Data::Leaf(tg::blob::data::Leaf {
		bytes: b"contents".as_slice().into(),
	})
	.serialize()?;
	let contents = tg::blob::Id::new(&bytes);
	let blob = tg::object::Id::from(contents.clone());
	put_object(&session, &blob, bytes).await?;
	let data = tg::file::Data::Node(tg::graph::data::File {
		contents: Some(contents),
		dependencies: std::collections::BTreeMap::new(),
		executable: false,
		module: None,
	});
	let bytes = data.serialize()?;
	let id = tg::file::Id::new(&bytes);
	let file = tg::object::Id::from(id.clone());
	put_object(&session, &file, bytes).await?;
	let leaf = tg::graph::data::DirectoryLeaf {
		entries: [("file".to_owned(), tg::graph::data::Edge::Object(id.into()))].into(),
	};
	let data = tg::directory::Data::Node(tg::graph::data::Directory::Leaf(leaf));
	let bytes = data.serialize()?;
	let directory = tg::object::Id::from(tg::directory::Id::new(&bytes));
	put_object(&session, &directory, bytes).await?;

	// Start a lazy put of the directory.
	let root = Root::new(tg::node::Arg::with_node(directory.clone().into()));
	let arg = tg::sync::Arg {
		eager: false,
		put: vec![root],
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = std::pin::pin!(stream.map(tangram_futures::retry::once));

	// Once the directory arrives, say that only the file's contents are missing, and ask for them.
	let mut objects = Vec::new();
	while objects.len() < 2 {
		let message = stream
			.next()
			.await
			.ok_or_else(|| tg::error!("the sync ended early"))??;
		let Message::Put(PutMessage::Node(PutNodeMessage::Object(message))) = message else {
			continue;
		};
		if message.id == directory {
			let available = GetAvailableMessage::Object(GetAvailableObjectMessage {
				availability: tg::object::Availability { subtree: false },
				id: file.clone(),
				subject: None,
			});
			let request = GetNodeMessage {
				descendants: true,
				eager: false,
				kind: None,
				priority: tg::sync::Priority::default(),
				process: tg::process::Availability::default(),
				selector: tg::Selector::Id(blob.clone().into()),
				subject: None,
			};
			for message in [GetMessage::Available(available), GetMessage::Node(request)] {
				sender.unbounded_send(Ok(Message::Get(message))).unwrap();
			}
		}
		objects.push(message.id);
	}
	assert_eq!(objects, [directory, blob]);
	source.stop().await?;

	Ok(())
}

#[tokio::test]
async fn a_lazy_put_answers_each_request_for_a_missing_node() -> tg::Result<()> {
	use tg::sync::{GetMessage, GetNodeMessage, Message, PutMessage};

	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" } } }));
	let context = tg::Context::new(Some("root".to_owned()));
	let source = Server::start(config).await?;
	let session = source.client()?.session(&context);
	let (sender, receiver) = mpsc::unbounded();
	let arg = tg::sync::Arg {
		eager: false,
		..Default::default()
	};
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = std::pin::pin!(stream.map(tangram_futures::retry::once));

	// Ask for each node again after the first answer, as the peer does when another subject needs it.
	let object = tg::Id::from(tg::blob::Id::new(b"missing"));
	let process = tg::Id::from(tg::process::Id::new());
	for id in [&object, &process] {
		for _ in 0..2 {
			let request = Message::Get(GetMessage::Node(GetNodeMessage {
				descendants: true,
				eager: false,
				kind: None,
				priority: tg::sync::Priority::default(),
				process: tg::process::Availability::default(),
				selector: tg::Selector::Id(id.clone()),
				subject: None,
			}));
			sender.unbounded_send(Ok(request)).unwrap();
			loop {
				let message = stream
					.next()
					.await
					.ok_or_else(|| tg::error!("the sync ended early"))??;
				if let Message::Put(PutMessage::Missing(missing)) = message {
					assert_eq!(missing.selector, tg::Selector::Id(id.clone()));
					break;
				}
			}
		}
	}
	source.stop().await?;

	Ok(())
}

async fn put_object(
	session: &tg::Session,
	id: &tg::object::Id,
	bytes: impl AsRef<[u8]>,
) -> tg::Result<()> {
	let arg = tg::object::put::Arg {
		bytes: bytes.as_ref().to_vec().into(),
		..Default::default()
	};
	session.put_object(id, arg).await?;

	Ok(())
}
