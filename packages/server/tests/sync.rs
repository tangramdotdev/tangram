use {
	futures::{StreamExt as _, channel::mpsc},
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_tests_util::{Config, server::Server},
};

/// Joining a sync requires the sync's own proof, so a sync's ID alone, another sync's proof, or a forged proof is rejected.
#[tokio::test]
async fn joining_a_sync_requires_its_proof() -> tg::Result<()> {
	// Start a server with a root token.
	let root_token = "root";
	let mut config = Config::new();
	config.merge(serde_json::json!({ "authentication": { "root": { "token": root_token } } }));
	let server = Server::start(config).await?;

	// A sync returns a referent with a proof, and joining it with that referent returns the same referent.
	let referent = open(&server, root_token, None).await?;
	let joined = open(&server, root_token, Some(referent.clone())).await?;
	assert_eq!(
		joined.node, referent.node,
		"a join should return the joined sync"
	);

	// Forge the proof by changing a character of its signature.
	let token = referent
		.options
		.tokens
		.local()
		.and_then(|entry| entry.authorization.first())
		.ok_or_else(|| tg::error!("expected the sync's proof"))?
		.to_string();
	let index = token.len() - 2;
	let replacement = if token.as_bytes()[index] == b'0' {
		"1"
	} else {
		"0"
	};
	let mut forged = token.clone();
	forged.replace_range(index..=index, replacement);
	let forged = forged.parse::<tg::authorization::Token>()?;
	let entry = tg::authorization::tokens::Entry {
		authorization: vec![forged],
	};
	let forged = tg::Referent::with_node_and_tokens(
		referent.node.clone(),
		tg::authorization::Tokens::with_local_entry(entry),
	);

	// Joining with the ID alone, another sync's proof, or the forged proof is rejected.
	let other = open(&server, root_token, None).await?;
	let without_proof = tg::Referent::with_node(referent.node.clone());
	let mismatched = tg::Referent::new(other.node.clone(), referent.options.clone());
	for join in [without_proof, mismatched, forged] {
		let error = open(&server, root_token, Some(join))
			.await
			.expect_err("an invalid join should be rejected");
		let message = error.trace().to_string();
		assert!(message.contains("invalid sync authorization"), "{message}");
	}

	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn runner_sync_rejects_unauthorized_roots_independently_and_drains() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(serde_json::json!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let runner = tg::runner::Id::new();
	let arg = tg::sync::Arg {
		eager: false,
		sync: Some(tg::sync::Join::Runner(runner.clone())),
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let (header, mut stream) = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	assert_eq!(
		header.sync.unwrap().node,
		tg::sync::Id::with_runner(&runner)
	);

	// A runner cannot push as root, even when the connection was opened by the server.
	for sequence in 0..2 {
		let root = tg::sync::PutRootMessage {
			availability: tg::object::Availability { subtree: true },
			id: tg::blob::Id::new(b"file").into(),
			kind: None,
			principal: tg::Principal::Root,
			priority: tg::sync::Priority::Normal,
			public: false,
			sequence,
			tokens: tg::authorization::Tokens::default(),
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
	server.stop().await?;

	Ok(())
}

/// Open a sync that gets a missing object, joining a sync if one is given, and return the sync's referent from the header.
async fn open(
	server: &Server,
	token: &str,
	join: Option<tg::Referent<tg::sync::Id>>,
) -> tg::Result<tg::Referent<tg::sync::Id>> {
	let missing = tg::blob::Id::new(tg::process::Id::new().to_string().as_bytes());
	let arg = tg::sync::Arg {
		get: vec![tg::sync::Root::new(tg::Referent::with_node(
			tg::Selector::Id(missing.into()),
		))],
		sync: join.map(tg::sync::Join::Sync),
		..Default::default()
	};
	let session = server
		.client()?
		.session(&tg::Context::new(Some(token.to_owned())));

	// Keep the request open until the header arrives, then end it.
	let (sender, receiver) = mpsc::unbounded::<tg::Result<tg::sync::Message>>();
	let result = session.sync(arg, receiver.boxed()).await;
	drop(sender);
	let header = match result? {
		ControlFlow::Break((header, _)) => header,
		ControlFlow::Continue(error) => return Err(error),
	};
	let referent = header
		.sync
		.ok_or_else(|| tg::error!("expected the sync's referent"))?;

	Ok(referent)
}

#[tokio::test]
async fn sync_requires_exactly_one_end_of_roots_before_the_put_end() -> tg::Result<()> {
	use tg::sync::{Message, PutMessage};

	let mut config = Config::new();
	config.merge(serde_json::json!({ "authentication": { "root": { "token": "root" } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let root = tg::sync::PutRootMessage {
		availability: tg::object::Availability { subtree: true },
		id: tg::blob::Id::new(b"late").into(),
		kind: None,
		principal: tg::Principal::Root,
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence: 0,
		tokens: tg::authorization::Tokens::default(),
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
		let (_, mut stream) = match session
			.sync(tg::sync::Arg::default(), input.boxed())
			.await?
		{
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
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
	config.merge(serde_json::json!({ "authentication": { "root": { "token": "root" } } }));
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
		get.push(tg::sync::Root::new(tg::Referent::with_node(selector)));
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
	let (_, mut stream) = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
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
	config.merge(serde_json::json!({ "authentication": { "root": { "token": "root" } } }));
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
		get: vec![tg::sync::Root::new(tg::Referent::with_node(
			selector.clone(),
		))],
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let (_, mut stream) = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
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
					availability: tg::object::Availability { subtree: true },
					id: id.clone(),
					kind: None,
					principal: tg::Principal::Root,
					priority: tg::sync::Priority::Normal,
					public: false,
					sequence: 1,
					tokens: tg::authorization::Tokens::default(),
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
	config.merge(serde_json::json!({
		"authentication": { "root": { "token": "root" } },
		"sync": { "get": { "queue": { "object_concurrency": 1 } } }
	}));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let (sender, receiver) = mpsc::unbounded();
	let (_, mut stream) = match session
		.sync(tg::sync::Arg::default(), receiver.boxed())
		.await?
	{
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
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
			availability: tg::object::Availability { subtree: true },
			id: id.clone(),
			kind: None,
			principal: principal.clone(),
			priority: tg::sync::Priority::Normal,
			public: false,
			sequence: u64::try_from(sequence).unwrap(),
			tokens: tg::authorization::Tokens::default(),
		};
		send(PutMessage::Root(root));
	}
	send(PutMessage::EndRoots);

	// Wait for the last request before replying so each pair shares an outstanding request.
	let mut requests = Vec::new();
	let mut results = Vec::new();
	while let Some(message) = stream.next().await {
		match message? {
			Message::End => break,
			Message::Get(GetMessage::End) => send(PutMessage::End),
			Message::Get(GetMessage::Node(request)) => {
				assert!(request.subject.is_none());
				requests.push(request.selector.clone());
				if request.selector == tg::Selector::Id(last.clone().into()) {
					for selector in &requests {
						let missing = tg::sync::PutMissingMessage {
							selector: selector.clone(),
							subject: None,
							tokens: Vec::new(),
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
	assert_eq!(
		requests,
		[shared, first, second, last].map(|id| tg::Selector::Id(id.into()))
	);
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
	config.merge(serde_json::json!({ "authentication": { "root": { "token": "root" } } }));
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
			..tg::sync::Root::new(tg::Referent::with_node(selector.clone()))
		});
		let arg = tg::sync::Arg {
			eager: false,
			get: get.into(),
			..Default::default()
		};
		let (sender, receiver) = mpsc::unbounded();
		let (_, mut stream) = match session.sync(arg, receiver.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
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
						selector: request.selector,
						subject: request.subject,
						tokens: Vec::new(),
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
	config.merge(serde_json::json!({ "authentication": { "root": { "token": "root" } } }));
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
			..tg::sync::Root::new(id.clone().into())
		};
		let arg = tg::sync::Arg {
			put: vec![root],
			..Default::default()
		};
		let (sender, receiver) = mpsc::unbounded();
		let (_, mut stream) = match session.sync(arg, receiver.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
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
							tokens: tg::authorization::Tokens::default(),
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

/// The parent needs logs throughout its subtree and outputs only on the parent itself.
#[tokio::test]
async fn overlapping_process_roots_share_only_the_requested_dependencies() -> tg::Result<()> {
	use tg::{authorization::permission::process::Permission, sync::Root};
	let config = || {
		let mut config = Config::new();
		config.merge(serde_json::json!({ "authentication": { "root": { "token": "root" } } }));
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
			vec![serde_json::json!({"process":child})]
		} else {
			Vec::new()
		};
		let mut data: tg::process::Data = serde_json::from_value(serde_json::json!({
			"children": children,
			"command": tg::command::Id::new(b"unused"),
			"created_at": 0,
			"finished_at": 0,
			"host": "test",
			"log": log,
			"status": "finished"
		}))
		.unwrap();
		let output = tg::value::Data::Object(tg::Referent::with_node(output.into()));
		data.output = Some(tg::Referent::with_node(output));
		let arg = tg::process::put::Arg {
			data,
			location: None,
			public: false,
		};
		session.put_process(id, arg).await?;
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
				Root::with_process_availability(tg::Id::from((*id).clone()), goal.clone())
			})
			.collect();
		let get = roots
			.iter()
			.map(|(id, goal)| {
				let selector = tg::Selector::Id(tg::Id::from((*id).clone()));
				Root::with_process_availability(tg::Referent::with_node(selector), goal.clone())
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
		let (_, source_stream) = match session.sync(put, from_destination.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		let (header, destination_stream) = match peer.sync(get, from_source.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};

		// Each token covers just the permissions requested for its process.
		let permissions = |id: &tg::process::Id| {
			header.tokens[&tg::Id::from(id.clone())]
				.body
				.permissions
				.clone()
		};
		for id in [&child, &other] {
			assert_eq!(
				permissions(id),
				vec![tg::authorization::Permission::Process(Permission::Node)]
			);
		}
		assert_eq!(
			permissions(&parent),
			[
				Permission::NodeOutputObjects,
				Permission::Subtree,
				Permission::SubtreeLogObjects
			]
			.map(tg::authorization::Permission::Process)
		);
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
