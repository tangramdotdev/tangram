use {
	futures::{StreamExt as _, channel::mpsc},
	std::{ops::ControlFlow, time::Duration},
	tangram_client::{
		prelude::*,
		sync::{GetMessage, Message, PutMessage, PutNodeMessage},
	},
	tangram_tests_util::{Config, cli::Server},
};

enum Scenario {
	Live,
	Missing,
	Reconnect,
	ReconnectDuringRead,
	Search,
	StalledSearch,
}

#[tokio::test]
async fn a_missing_object_rechecks_the_subject_after_indexing_on_the_same_sync() -> tg::Result<()> {
	verify(Scenario::Missing).await?;
	Ok(())
}

#[tokio::test]
async fn verification_uses_the_index_when_a_sync_reconnects_during_a_read() -> tg::Result<()> {
	verify(Scenario::ReconnectDuringRead).await?;
	Ok(())
}

#[tokio::test]
async fn verification_uses_the_index_after_a_sync_reconnects() -> tg::Result<()> {
	verify(Scenario::Reconnect).await?;
	Ok(())
}

#[tokio::test]
async fn verification_uses_the_graph_while_indexing_is_stalled() -> tg::Result<()> {
	verify(Scenario::Live).await?;
	Ok(())
}

#[tokio::test]
async fn a_permission_search_can_prove_the_subjects_access_while_the_sync_is_open() -> tg::Result<()>
{
	verify(Scenario::Search).await?;
	Ok(())
}

#[tokio::test]
async fn verification_uses_the_graph_while_the_initial_search_is_stalled() -> tg::Result<()> {
	verify(Scenario::StalledSearch).await?;
	Ok(())
}

async fn verify(scenario: Scenario) -> tg::Result<()> {
	let reconnect = matches!(
		scenario,
		Scenario::Missing | Scenario::Reconnect | Scenario::ReconnectDuringRead
	);

	// Delay the index write past completion of the root.
	let mut config = Config::new();
	config.merge(deser_value::value!({
		"checkpoints": true,
		"authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } },
	}));
	if matches!(scenario, Scenario::Search) {
		config.merge(deser_value::value!({
			"verification": { "permissions": { "searches": { "unnamed": { "final": false } } } },
		}));
	}
	let server = Server::start(env!("CARGO_BIN_EXE_tangram"), config).await?;
	let root = Some("root");
	let alice = server.login("alice").await?;

	let client = server.client()?;
	let subject = alice.user.id.to_string();
	let alice = client.session(&tg::Context::new(Some(alice.token)));

	server.tg(root, ["index", "--database"]).await?;
	let write = server
		.watch_checkpoint(root, "index.write", deser_value::value!({}))
		.await?;
	let leaf = tg::blob::data::Leaf {
		bytes: "contents".into(),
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
	let (mut sender, receiver) = mpsc::unbounded();
	let nonce = arg.nonce;
	let stream = match alice.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = stream.map(tangram_futures::retry::once).boxed();
	// Alice can use the cached permission while her upload is in progress.
	let arg = tg::object::get::Arg {
		..Default::default()
	};
	let read = alice.try_get_object(&id, arg);
	tokio::pin!(read);

	// Give Alice access through the file without ever sending its blob through the sync.
	if matches!(scenario, Scenario::Search) {
		server
			.unwatch_checkpoint(root, "index.write", write)
			.await?;
		let file = server.tg(root, ["put", r#"tg.file("contents")"#]).await?;
		server
			.tg(root, ["grant", &subject, "object_subtree", &file])
			.await?;
		server.tg(root, ["index", "--database"]).await?;
		let wait = server
			.watch_checkpoint(root, "verification.index.wait", deser_value::value!({}))
			.await?;
		let output = tokio::time::timeout(Duration::from_secs(10), read)
			.await
			.unwrap()?
			.unwrap();
		assert_eq!(output.bytes, bytes);
		server
			.unwatch_checkpoint(root, "verification.index.wait", wait)
			.await?;
		drop(sender);
		drop(stream);
		server.stop().await?;
		return Ok(());
	}

	// Hold the initial search while the graph receives the missing object.
	let search = if matches!(scenario, Scenario::StalledSearch) {
		let name = "verification.index";
		let watch = server
			.watch_checkpoint(
				root,
				name,
				deser_value::value!({"resource": id.to_string()}),
			)
			.await?;
		tokio::select! {
			result = &mut read => panic!("the read finished before the transfer: {result:?}"),
			result = server.wait_checkpoint(root, name, watch) => result?,
		}
		Some(watch)
	} else {
		None
	};

	// Delay the request until the new service is listening, so the first index wait precedes the root write.
	let delayed = if matches!(scenario, Scenario::ReconnectDuringRead) {
		let request = server
			.watch_checkpoint(
				root,
				"sync.service.request",
				deser_value::value!({"node": id.to_string()}),
			)
			.await?;
		let barrier = server
			.watch_checkpoint(root, "indexer.wait.complete", deser_value::value!({}))
			.await?;
		tokio::select! {
			result = &mut read => panic!("the read finished before the transfer: {result:?}"),
			result = server.wait_checkpoint(root, "sync.service.request", request) => result?,
		}
		server
			.wait_checkpoint(root, "indexer.wait.complete", barrier)
			.await?;
		server
			.unwatch_checkpoint(root, "indexer.wait.complete", barrier)
			.await?;
		Some(request)
	} else {
		None
	};

	// Send the object and wait for the root to complete.
	loop {
		let message = stream.next().await.unwrap();
		match message? {
			Message::Get(GetMessage::Node(request)) => {
				assert_eq!(request.selector, selector);
				let object = tg::sync::PutNodeObjectMessage {
					bytes: bytes.clone(),
					id: id.clone(),
					metadata: None,
					permissions: None,
					subject: request.subject,
				};
				sender
					.unbounded_send(Ok(Message::Put(PutMessage::Node(PutNodeMessage::Object(
						object,
					)))))
					.unwrap();
			},
			Message::Get(GetMessage::Root(result)) => {
				assert!(result.error.is_none());
				break;
			},
			_ => {},
		}
	}
	server.wait_checkpoint(root, "index.write", write).await?;

	// Rejoin the same sync with an empty graph and leave it open without sending another object.
	if reconnect {
		let stopped = server
			.watch_checkpoint(root, "sync.service.stopped", deser_value::value!({}))
			.await?;
		drop(sender);
		drop(stream);
		server
			.wait_checkpoint(root, "sync.service.stopped", stopped)
			.await?;
		server
			.unwatch_checkpoint(root, "sync.service.stopped", stopped)
			.await?;
		// Bob cannot send the blob and relies on Alice's permission from the previous connection.
		if matches!(scenario, Scenario::Missing) {
			let get = tg::sync::Root::new(tg::node::Arg::with_node(selector));

			let arg = tg::sync::Arg {
				get: vec![get],
				nonce,
				..Default::default()
			};
			let (sender, receiver) = mpsc::unbounded();
			let stream = match alice.sync(arg, receiver.boxed()).await? {
				ControlFlow::Break(output) => output,
				ControlFlow::Continue(error) => return Err(error),
			};
			let mut stream = stream.map(tangram_futures::retry::once);
			let name = "verification.index.wait";
			let wait = server
				.watch_checkpoint(root, name, deser_value::value!({}))
				.await?;
			loop {
				if let Message::Get(GetMessage::Node(request)) = stream.next().await.unwrap()? {
					let missing = tg::sync::PutMissingMessage {
						ancestors: Vec::new(),
						selector: request.selector,
						subject: request.subject,
					};
					sender
						.unbounded_send(Ok(Message::Put(PutMessage::Missing(missing))))
						.unwrap();
					break;
				}
			}
			server.wait_checkpoint(root, name, wait).await?;
			server
				.unwatch_checkpoint(root, "index.write", write)
				.await?;
			server.unwatch_checkpoint(root, name, wait).await?;
			let completion = async {
				loop {
					if let Message::Get(GetMessage::Root(result)) = stream.next().await.unwrap()? {
						return Ok::<_, tg::Error>(result);
					}
				}
			};
			let result = tokio::time::timeout(Duration::from_secs(10), completion)
				.await
				.unwrap()?;
			assert!(result.error.is_none());
			drop(sender);
			drop(stream);
			server.stop().await?;
			return Ok(());
		}
		let arg = tg::sync::Arg {
			nonce,
			..Default::default()
		};
		let (next, receiver) = mpsc::unbounded();
		sender = next;
		let output = match alice.sync(arg, receiver.boxed()).await? {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};
		stream = output.map(tangram_futures::retry::once).boxed();
	}

	// Wait for the empty graph to retain the request before allowing the index write.
	if reconnect {
		let name = "sync.service.ack";
		let watch = server
			.watch_checkpoint(root, name, deser_value::value!({ "node": id.to_string() }))
			.await?;
		if let Some(request) = delayed {
			server
				.unwatch_checkpoint(root, "sync.service.request", request)
				.await?;
		}
		tokio::select! {
			result = &mut read => panic!("the read finished before the index write: {result:?}"),
			result = server.wait_checkpoint(root, name, watch) => result?,
		}
		server.unwatch_checkpoint(root, name, watch).await?;
		server
			.unwatch_checkpoint(root, "index.write", write)
			.await?;
	}
	let output = tokio::time::timeout(Duration::from_secs(10), read)
		.await
		.unwrap()?
		.unwrap();
	assert_eq!(output.bytes, bytes);
	if let Some(watch) = search {
		server
			.unwatch_checkpoint(root, "verification.index", watch)
			.await?;
	}
	if !reconnect {
		server
			.unwatch_checkpoint(root, "index.write", write)
			.await?;
	}
	drop(sender);
	drop(stream);
	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn a_later_root_shares_a_missing_object_after_a_grant() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(deser_value::value!({
		"checkpoints": true,
		"authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } },
	}));
	let server = Server::start(env!("CARGO_BIN_EXE_tangram"), config).await?;
	let root = Some("root");
	let alice = server.login("alice").await?;
	let bob = server.login("bob").await?;
	let session = server.client()?.session(&tg::Context::new(Some(bob.token)));
	let blob = server
		.tg(Some(&alice.token), ["put", r#"tg.blob("private")"#])
		.await?
		.parse::<tg::Referent<tg::object::Id>>()?;

	server.tg(root, ["index", "--database"]).await?;

	// Request the private blob as Bob.
	let selector = tg::Selector::Id(blob.node.clone().into());
	let arg = tg::sync::Arg {
		get: vec![tg::sync::Root::new(tg::node::Arg::with_node(selector))],
		..Default::default()
	};
	let (sender, receiver) = mpsc::unbounded();
	let stream = match session.sync(arg, receiver.boxed()).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut stream = stream.map(tangram_futures::retry::once);
	let request = loop {
		if let Message::Get(GetMessage::Node(request)) = stream.next().await.unwrap()? {
			break request;
		}
	};
	let name = "verification.index.wait";
	let wait = server
		.watch_checkpoint(root, name, deser_value::value!({}))
		.await?;
	let missing = tg::sync::PutMissingMessage {
		ancestors: Vec::new(),
		selector: request.selector,
		subject: request.subject,
	};
	sender
		.unbounded_send(Ok(Message::Put(PutMessage::Missing(missing))))
		.unwrap();
	server.wait_checkpoint(root, name, wait).await?;

	// Grant Bob access before submitting the second root.
	server
		.tg(
			root,
			[
				"grant",
				&bob.user.id.to_string(),
				"object_subtree",
				&blob.node.to_string(),
			],
		)
		.await?;
	server.tg(root, ["index", "--database"]).await?;
	let message = tg::sync::PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: blob.node.into(),
		kind: None,
		principal: tg::Principal::User(bob.user.id),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence: 1,
	};
	sender
		.unbounded_send(Ok(Message::Put(PutMessage::Root(message))))
		.unwrap();
	sender
		.unbounded_send(Ok(Message::Put(PutMessage::EndRoots)))
		.unwrap();
	server.unwatch_checkpoint(root, name, wait).await?;
	let mut sequences = Vec::new();
	while sequences.len() < 2 {
		match tokio::time::timeout(Duration::from_secs(5), stream.next())
			.await
			.unwrap()
			.unwrap()?
		{
			Message::Get(GetMessage::Root(result)) => {
				assert!(result.error.is_none());
				sequences.push(result.sequence);
			},
			Message::Get(GetMessage::Node(_)) => panic!("the blob was requested twice"),
			_ => {},
		}
	}
	sequences.sort_unstable();
	assert_eq!(sequences, [0, 1]);
	drop(sender);
	drop(stream);
	server.stop().await?;
	Ok(())
}
