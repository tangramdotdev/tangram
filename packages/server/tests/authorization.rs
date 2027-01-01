use {
	futures::{StreamExt as _, channel::mpsc},
	std::ops::ControlFlow,
	tangram_client::{
		prelude::*,
		sync::{GetMessage, Message, PutMessage, PutNodeMessage},
	},
	tangram_tests_util::{Config, server::Server},
};

#[tokio::test]
async fn mixed_principal_gets_check_the_cached_objects_independently() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(deser_value::value!({ "authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } } }));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let bob = tg::Principal::User(tg::user::Id::new());

	// Cache a private and a public blob. Only Alice may read the private blob.
	let (alice, private) = private_blob(&session, &server).await?;
	let public = put(&session, "public", true).await?;
	let mut events = session.index(tg::index::Arg::default()).await?.boxed();
	while let Some(event) = events.next().await {
		event?;
	}
	let root = |id: &tg::object::Id, principal: &tg::Principal| tg::sync::Root {
		principal: Some(principal.clone()),
		..tg::sync::Root::new(tg::node::Arg::with_node(tg::Selector::Id(
			id.clone().into(),
		)))
	};
	let first = root(&private, &alice);
	let arg = tg::sync::Arg {
		get: vec![first, root(&private, &bob), root(&public, &bob)],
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

	// The peer cannot supply the private blob for Bob.
	let send = |message| sender.unbounded_send(Ok(Message::Put(message))).unwrap();
	send(PutMessage::EndRoots);
	let mut results = Vec::new();
	while let Some(message) = stream.next().await {
		match message? {
			Message::End => break,
			Message::Get(GetMessage::End) => send(PutMessage::End),
			Message::Get(GetMessage::Node(request)) => {
				assert_eq!(request.selector, tg::Selector::Id(private.clone().into()));
				let missing = tg::sync::PutMissingMessage {
					ancestors: Vec::new(),
					selector: request.selector,
					subject: request.subject,
				};
				send(PutMessage::Missing(missing));
			},
			Message::Get(GetMessage::Root(result)) => {
				results.push((result.sequence, result.error.is_none()));
			},
			_ => {},
		}
	}
	results.sort_unstable();
	assert_eq!(results, [(0, true), (1, false), (2, true)]);
	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn mixed_principal_gets_share_outstanding_object_and_missing_replies() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(deser_value::value!({
		"authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } },
		"sync": { "get": { "queue": { "object_concurrency": 1 } } }
	}));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));

	// Both principals need two absent blobs from the same peer.
	let alice = tg::Principal::User(tg::user::Id::new());
	let bob = tg::Principal::User(tg::user::Id::new());
	let leaf = tg::blob::data::Leaf {
		bytes: "shared".into(),
	};
	let bytes = tg::blob::Data::Leaf(leaf).serialize()?;
	let shared = tg::object::Id::from(tg::blob::Id::new(&bytes));
	let missing = tg::object::Id::from(tg::blob::Id::new(b"missing"));
	let last = tg::object::Id::from(tg::blob::Id::new(b"last"));
	let root = |id: &tg::object::Id, principal: &tg::Principal| tg::sync::Root {
		principal: Some(principal.clone()),
		..tg::sync::Root::new(tg::node::Arg::with_node(tg::Selector::Id(
			id.clone().into(),
		)))
	};
	let arg = tg::sync::Arg {
		get: vec![
			root(&shared, &alice),
			root(&shared, &bob),
			root(&missing, &alice),
			root(&missing, &bob),
			root(&last, &alice),
		],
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

	// Wait for all three requests before replying to either shared request.
	let send = |message| sender.unbounded_send(Ok(Message::Put(message))).unwrap();
	send(PutMessage::EndRoots);
	// Root checks complete concurrently, even with one object queue worker.
	let mut expected = [&shared, &missing, &last].map(|id| tg::Selector::Id(id.clone().into()));
	let mut requests = Vec::new();
	let mut results = Vec::new();
	while let Some(message) = stream.next().await {
		match message? {
			Message::End => break,
			Message::Get(GetMessage::End) => send(PutMessage::End),
			Message::Get(GetMessage::Node(request)) => {
				assert!(request.subject.is_none());
				requests.push(request.selector);
				if requests.len() == expected.len() {
					let node = tg::sync::PutNodeObjectMessage {
						bytes: bytes.clone(),
						id: shared.clone(),
						metadata: None,
						permissions: None,
						subject: None,
					};
					send(PutMessage::Node(PutNodeMessage::Object(node)));
					for id in [&missing, &last] {
						let message = tg::sync::PutMissingMessage {
							ancestors: Vec::new(),
							selector: tg::Selector::Id(id.clone().into()),
							subject: None,
						};
						send(PutMessage::Missing(message));
					}
				}
			},
			Message::Get(GetMessage::Root(result)) => {
				results.push((result.sequence, result.error.is_none()));
			},
			_ => {},
		}
	}
	requests.sort_unstable();
	expected.sort_unstable();
	assert_eq!(requests, expected);
	results.sort_unstable();
	assert_eq!(
		results,
		[(0, true), (1, true), (2, false), (3, false), (4, false)]
	);
	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn mixed_principal_puts_preserve_order_and_isolate_permissions() -> tg::Result<()> {
	// Use a single store worker so different batches cannot complete out of order.
	let mut config = Config::new();
	config.merge(deser_value::value!({
		"authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } },
		"sync": { "put": { "store": { "object_concurrency": 1 } } }
	}));
	let server = Server::start(config).await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some("root".to_owned())));
	let bob = tg::Principal::User(tg::user::Id::new());

	// Give only Alice access to the private blob.
	let (alice, private) = private_blob(&session, &server).await?;
	let public = put(&session, "public", true).await?;
	let mut events = session.index(tg::index::Arg::default()).await?.boxed();
	while let Some(event) = events.next().await {
		event?;
	}
	let root = |id: &tg::object::Id, principal: &tg::Principal| tg::sync::Root {
		principal: Some(principal.clone()),
		..tg::sync::Root::new(tg::node::Arg::with_node(id.clone().into()))
	};
	let first = root(&private, &alice);
	let arg = tg::sync::Arg {
		put: vec![
			first,
			root(&public, &bob),
			root(&public, &alice),
			root(&private, &bob),
		],
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = stream.map(tangram_futures::retry::once);
	sender
		.unbounded_send(Ok(Message::Put(PutMessage::EndRoots)))
		.unwrap();
	sender
		.unbounded_send(Ok(Message::Put(PutMessage::End)))
		.unwrap();

	// The successful reads retain their input order. Bob cannot use Alice's permission or the session's root access.
	let mut objects = Vec::new();
	let mut missing = Vec::new();
	while let Some(message) = stream.next().await {
		match message? {
			Message::End => break,
			Message::Put(PutMessage::Missing(node)) => missing.push((node.selector, node.subject)),
			Message::Put(PutMessage::Node(PutNodeMessage::Object(node))) => {
				objects.push((node.id, node.subject));
			},
			_ => continue,
		}
		if objects.len() + missing.len() == 4 {
			sender
				.unbounded_send(Ok(Message::Get(GetMessage::End)))
				.unwrap();
		}
	}
	assert_eq!(
		objects,
		[
			(private.clone(), Some(alice.to_subject())),
			(public.clone(), Some(bob.to_subject())),
			(public, Some(alice.to_subject())),
		]
	);
	assert_eq!(
		missing,
		[(tg::Selector::Id(private.into()), Some(bob.to_subject()))]
	);
	server.stop().await?;

	Ok(())
}

async fn put(
	session: &tg::Session,
	contents: &'static str,
	public: bool,
) -> tg::Result<tg::object::Id> {
	let leaf = tg::blob::data::Leaf {
		bytes: contents.into(),
	};
	let bytes = tg::blob::Data::Leaf(leaf).serialize()?;
	let id = tg::object::Id::from(tg::blob::Id::new(&bytes));
	let arg = tg::object::put::Arg {
		bytes,
		public,
		..Default::default()
	};
	session.put_object(&id, arg).await?;
	Ok(id)
}

async fn private_blob(
	session: &tg::Session,
	server: &Server,
) -> tg::Result<(tg::Principal, tg::object::Id)> {
	let arg = tg::user::login::create::Arg {
		name: Some("alice".parse()?),
		..Default::default()
	};
	let login = session.create_login(arg).await?;
	let arg = tg::user::login::wait::Arg {
		code: login.code,
		location: None,
	};
	let login = session.wait_login(arg).await?;
	let alice = server
		.client()?
		.session(&tg::Context::new(Some(login.token)));
	let blob = put(&alice, "private", false).await?;
	Ok((tg::Principal::User(login.user.id), blob))
}
