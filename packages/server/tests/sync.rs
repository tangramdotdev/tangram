use {
	futures::{StreamExt as _, TryStreamExt as _, channel::mpsc},
	std::{collections::BTreeMap, ops::ControlFlow},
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

/// Open a sync that gets a missing object, joining a sync if one is given, and return the sync's referent from the header.
async fn open(
	server: &Server,
	token: &str,
	join: Option<tg::Referent<tg::sync::Id>>,
) -> tg::Result<tg::Referent<tg::sync::Id>> {
	let missing = tg::blob::Id::new(tg::process::Id::new().to_string().as_bytes());
	let arg = tg::sync::Arg {
		get: vec![tg::Referent::with_node(tg::Selector::Id(missing.into()))],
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

/// On a runner sync, an already-stored subtree is reused via `stored: true` + `PutAvailable` without recursing into its children, rejected when the runner replies `PutMissing`, and resolved with zero round-trips when a same-sync scoped token names the principal that already proved it.
#[tokio::test]
async fn runner_sync_reuses_stored_subtree_via_available_and_same_sync_token() -> tg::Result<()> {
	// Start a server with a root token and create a runner.
	let root_token = "root";
	let mut config = Config::new();
	config.merge(serde_json::json!({ "authentication": { "root": { "token": root_token } } }));
	let server = Server::start(config).await?;
	let client = server.client()?;
	let session = client.session(&tg::Context::new(Some(root_token.to_owned())));
	let runner = session
		.create_runner(tg::runner::create::Arg::default())
		.await?
		.data
		.id;
	let runner_sync = tg::sync::Id::with_runner(&runner);

	// Build a nested child subtree `child_dir -> file -> leaf` and three distinct parent directories wrapping `child_dir`.
	let leaf_data = tg::object::Data::Blob(tg::blob::Data::Leaf(tg::blob::data::Leaf {
		bytes: b"child-leaf".to_vec().into(),
	}));
	let leaf_bytes = leaf_data.serialize()?;
	let leaf_id = tg::blob::Id::new(&leaf_bytes);
	let file_data = tg::object::Data::File(tg::file::Data::Node(tg::file::data::Node {
		contents: Some(leaf_id.clone()),
		dependencies: BTreeMap::new(),
		executable: false,
		module: None,
	}));
	let file_bytes = file_data.serialize()?;
	let file_id = tg::file::Id::new(&file_bytes);
	let child_dir_data = tg::object::Data::Directory(tg::directory::Data::Node(
		tg::graph::data::Directory::Leaf(tg::graph::data::DirectoryLeaf {
			entries: BTreeMap::from([(
				"a.txt".to_owned(),
				tg::graph::data::Edge::Object(tg::artifact::Id::from(file_id.clone())),
			)]),
		}),
	));
	let child_dir_bytes = child_dir_data.serialize()?;
	let child_dir_id = tg::directory::Id::new(&child_dir_bytes);

	let make_parent_dir = |name: &str| -> tg::Result<(tg::object::Id, _)> {
		let data = tg::object::Data::Directory(tg::directory::Data::Node(
			tg::graph::data::Directory::Leaf(tg::graph::data::DirectoryLeaf {
				entries: BTreeMap::from([(
					name.to_owned(),
					tg::graph::data::Edge::Object(tg::artifact::Id::from(child_dir_id.clone())),
				)]),
			}),
		));
		let bytes = data.serialize()?;
		let id = tg::object::Id::from(tg::directory::Id::new(&bytes));
		Ok((id, bytes))
	};
	let (parent_available_id, parent_available_bytes) = make_parent_dir("available")?;
	let (parent_missing_id, parent_missing_bytes) = make_parent_dir("missing")?;
	let (parent_token_id, parent_token_bytes) = make_parent_dir("token")?;

	let objects = BTreeMap::from([
		(tg::object::Id::from(leaf_id.clone()), leaf_bytes),
		(tg::object::Id::from(file_id.clone()), file_bytes),
		(tg::object::Id::from(child_dir_id.clone()), child_dir_bytes),
		(parent_available_id.clone(), parent_available_bytes),
		(parent_missing_id.clone(), parent_missing_bytes),
		(parent_token_id.clone(), parent_token_bytes),
	]);

	// Open the runner sync stream.
	let arg = tg::sync::Arg {
		eager: false,
		sync: Some(tg::sync::Join::Runner(runner)),
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded::<tg::Result<tg::sync::Message>>();
	let output = session.sync(arg, receiver.boxed()).await?;
	let (_, mut stream) = match output {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};

	let send = |message: tg::sync::PutMessage| -> tg::Result<()> {
		sender
			.unbounded_send(Ok(tg::sync::Message::Put(message)))
			.map_err(|_| tg::error!("failed to send sync message"))
	};

	let principal_1 = tg::Principal::Process(tg::process::Id::new());
	let principal_2 = tg::Principal::Process(tg::process::Id::new());
	let principal_3 = tg::Principal::Process(tg::process::Id::new());
	let principal_4 = tg::Principal::Process(tg::process::Id::new());

	// 0. Principal 1 pushes `child_dir -> file -> leaf` normally.
	let root_0 = tg::sync::PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: tg::Id::from(child_dir_id.clone()),
		principal: Some(principal_1.clone()),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence: 0,
		tokens: tg::authorization::Tokens::default(),
	};
	send(tg::sync::PutMessage::Root(root_0))?;
	while let Some(message) = stream.try_next().await? {
		match message {
			tg::sync::Message::Get(tg::sync::GetMessage::Node(message)) => {
				assert!(!message.stored, "initial push should request bytes");
				let tg::Selector::Id(id) = message.selector else {
					return Err(tg::error!("expected an id selector"));
				};
				let id = tg::object::Id::try_from(id)?;
				let bytes = objects
					.get(&id)
					.cloned()
					.ok_or_else(|| tg::error!(%id, "unexpected requested object"))?;
				let node = tg::sync::PutNodeObjectMessage {
					bytes,
					id,
					metadata: None,
					principal: message.principal,
				};
				send(tg::sync::PutMessage::Node(
					tg::sync::PutNodeMessage::Object(node),
				))?;
			},
			tg::sync::Message::Get(tg::sync::GetMessage::Root(message)) => {
				assert_eq!(message.sequence, 0);
				assert!(message.error.is_none(), "root 0 should succeed");
				break;
			},
			_ => {},
		}
	}

	// 1. Principal 2 wraps `child_dir`: `child_dir` is requested with `stored: true` and completes in O(1) via `PutAvailable` without requesting `file` or `leaf`.
	let root_1 = tg::sync::PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: parent_available_id.clone().into(),
		principal: Some(principal_2.clone()),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence: 1,
		tokens: tg::authorization::Tokens::default(),
	};
	send(tg::sync::PutMessage::Root(root_1))?;
	let mut saw_child_stored = false;
	while let Some(message) = stream.try_next().await? {
		match message {
			tg::sync::Message::Get(tg::sync::GetMessage::Node(message)) => {
				let tg::Selector::Id(id) = message.selector else {
					return Err(tg::error!("expected an id selector"));
				};
				let id = tg::object::Id::try_from(id)?;
				if id == parent_available_id {
					assert!(!message.stored);
					let node = tg::sync::PutNodeObjectMessage {
						bytes: objects[&id].clone(),
						id,
						metadata: None,
						principal: message.principal,
					};
					send(tg::sync::PutMessage::Node(
						tg::sync::PutNodeMessage::Object(node),
					))?;
				} else if id == tg::object::Id::from(child_dir_id.clone()) {
					assert!(
						message.stored,
						"already-stored child_dir should be requested with stored: true"
					);
					saw_child_stored = true;
					let available = tg::sync::PutAvailableMessage {
						availability: tg::Availability::Object(tg::object::Availability {
							subtree: true,
						}),
						id: id.into(),
						principal: message.principal,
					};
					send(tg::sync::PutMessage::Available(available))?;
				} else {
					return Err(
						tg::error!(%id, "should not recurse into stored child_dir's descendants"),
					);
				}
			},
			tg::sync::Message::Get(tg::sync::GetMessage::Root(message)) => {
				assert_eq!(message.sequence, 1);
				assert!(message.error.is_none(), "root 1 should succeed");
				break;
			},
			_ => {},
		}
	}
	assert!(
		saw_child_stored,
		"expected a stored: true check for child_dir"
	);

	// 2. Principal 3 wraps `child_dir` but fails local authorization (`PutMissing`): its root must fail.
	let root_2 = tg::sync::PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: parent_missing_id.clone().into(),
		principal: Some(principal_3.clone()),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence: 2,
		tokens: tg::authorization::Tokens::default(),
	};
	send(tg::sync::PutMessage::Root(root_2))?;
	while let Some(message) = stream.try_next().await? {
		match message {
			tg::sync::Message::Get(tg::sync::GetMessage::Node(message)) => {
				let tg::Selector::Id(id) = message.selector else {
					return Err(tg::error!("expected an id selector"));
				};
				let id = tg::object::Id::try_from(id)?;
				if id == parent_missing_id {
					assert!(!message.stored);
					let node = tg::sync::PutNodeObjectMessage {
						bytes: objects[&id].clone(),
						id,
						metadata: None,
						principal: message.principal,
					};
					send(tg::sync::PutMessage::Node(
						tg::sync::PutNodeMessage::Object(node),
					))?;
				} else if id == tg::object::Id::from(child_dir_id.clone()) {
					assert!(message.stored);
					let missing = tg::sync::PutMissingMessage {
						principal: message.principal,
						selector: tg::Selector::Id(id.into()),
						tokens: Vec::new(),
					};
					send(tg::sync::PutMessage::Missing(missing))?;
				} else {
					return Err(
						tg::error!(%id, "unexpected node request for unauthorized principal"),
					);
				}
			},
			tg::sync::Message::Get(tg::sync::GetMessage::Root(message)) => {
				assert_eq!(message.sequence, 2);
				assert!(
					message.error.is_some(),
					"root 2 should fail when the runner reports missing"
				);
				break;
			},
			_ => {},
		}
	}

	// 3. Principal 4 wraps `child_dir` with a same-sync scoped token naming Principal 1: `child_dir` resolves directly in the graph with zero `GetNodeMessage` round-trips.
	let key_bytes = tokio::fs::read(server.path().join("authorization.key"))
		.await
		.map_err(|error| tg::error!(!error, "failed to read authorization.key"))?;
	let secret =
		tg::authorization::Secret::from_slice(0, tg::authorization::Algorithm::Blake3, &key_bytes)?;
	let expires_at = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map_err(|error| tg::error!(!error, "failed to get the current time"))?
		.as_secs()
		.cast_signed()
		+ 3600;
	let body = tg::authorization::Body {
		expires_at,
		permissions: vec![tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		)],
		principal: Some(principal_1),
		resource: tg::Id::from(child_dir_id.clone()),
		sync: Some(runner_sync),
	};
	let token = tg::authorization::Token::sign(body, &secret)?;
	let tokens = tg::authorization::Tokens::with_local_entry(tg::authorization::tokens::Entry {
		authorization: vec![token],
	});
	let root_3 = tg::sync::PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: parent_token_id.clone().into(),
		principal: Some(principal_4),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence: 3,
		tokens,
	};
	send(tg::sync::PutMessage::Root(root_3))?;
	while let Some(message) = stream.try_next().await? {
		match message {
			tg::sync::Message::Get(tg::sync::GetMessage::Node(message)) => {
				let tg::Selector::Id(id) = message.selector else {
					return Err(tg::error!("expected an id selector"));
				};
				let id = tg::object::Id::try_from(id)?;
				if id == parent_token_id {
					assert!(!message.stored);
					let node = tg::sync::PutNodeObjectMessage {
						bytes: objects[&id].clone(),
						id,
						metadata: None,
						principal: message.principal,
					};
					send(tg::sync::PutMessage::Node(
						tg::sync::PutNodeMessage::Object(node),
					))?;
				} else {
					return Err(tg::error!(
						%id,
						"same-sync token should resolve child_dir in-graph with zero round-trips"
					));
				}
			},
			tg::sync::Message::Get(tg::sync::GetMessage::Root(message)) => {
				assert_eq!(message.sequence, 3);
				assert!(
					message.error.is_none(),
					"root 3 should succeed via same-sync token"
				);
				break;
			},
			_ => {},
		}
	}

	drop(sender);
	server.stop().await?;

	Ok(())
}
