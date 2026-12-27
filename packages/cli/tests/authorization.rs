use {
	futures::StreamExt as _,
	std::ops::ControlFlow,
	tangram_client::{
		prelude::*,
		sync::{GetMessage, Message, PutMessage, PutNodeMessage},
	},
	tangram_tests_util::{Config, cli::Server},
};

#[tokio::test]
async fn only_a_region_can_forward_tag_permissions() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(deser_value::value!({
		"authentication": { "users": { "providers": { "insecure": true } } },
		"regions": { "secret": "region" },
	}));
	let server = Server::start(env!("CARGO_BIN_EXE_tangram"), config).await?;
	let alice = server.login("alice").await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some(alice.token.clone())));
	for secret in [None, Some("incorrect")] {
		let result = forward_tag_permissions(&session, secret).await;
		assert!(result.is_err());
		assert!(
			!server
				.output(Some(&alice.token), ["tag", "get", "shared"])
				.await?
				.status
				.success()
		);
	}
	Ok(())
}

async fn forward_tag_permissions(session: &tg::Session, secret: Option<&str>) -> tg::Result<()> {
	let permission = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let tag = tg::sync::PutNodeTagMessage {
		id: tg::tag::Id::new(),
		name: "shared".into(),
		parent: None,
		permissions: Some(vec![permission]),
		specifier: "shared".parse()?,
		target: tg::blob::Id::new(b"target").into(),
		target_included: false,
	};
	let messages = [
		Ok(Message::Put(PutMessage::EndRoots)),
		Ok(Message::Put(PutMessage::Node(PutNodeMessage::Tag(tag)))),
		Ok(Message::Get(GetMessage::End)),
		Ok(Message::Put(PutMessage::End)),
		Ok(Message::End),
	];
	let input = futures::stream::iter(messages).boxed();
	let (_, output) = match session
		.sync_with_region_secret(tg::sync::Arg::default(), secret, input)
		.await?
	{
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut output = output.map(tangram_futures::retry::once);
	while let Some(message) = output.next().await {
		message?;
	}
	Ok(())
}

#[tokio::test]
async fn syncing_a_tag_does_not_grant_access_to_its_private_target() -> tg::Result<()> {
	let server = start().await?;
	let bob = server.login("bob").await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some(bob.token.clone())));
	let root = Some("root");
	let id = put(&server, r#"tg.file("private")"#).await?;

	server.tg(root, ["index", "--database"]).await?;

	// Sync a tag without sending its target.
	let tag = tg::sync::PutNodeTagMessage {
		id: tg::tag::Id::new(),
		name: "shared".into(),
		parent: None,
		permissions: None,
		specifier: "shared".parse()?,
		target: id.clone().into(),
		target_included: false,
	};
	let messages = [
		Ok(Message::Put(PutMessage::EndRoots)),
		Ok(Message::Put(PutMessage::Node(PutNodeMessage::Tag(tag)))),
		Ok(Message::Get(GetMessage::End)),
		Ok(Message::Put(PutMessage::End)),
		Ok(Message::End),
	];
	let input = futures::stream::iter(messages).boxed();
	let (_, output) = match session.sync(tg::sync::Arg::default(), input).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	let mut output = output.map(tangram_futures::retry::once);
	while let Some(message) = output.next().await {
		message?;
	}
	server.tg(root, ["index", "--database"]).await?;

	// Bob can read the tag, but its target is private until he has permission.
	let subject = bob.user.id.to_string();
	let bob = Some(bob.token.as_str());
	server.tg(bob, ["tag", "get", "shared"]).await?;
	assert!(
		!server
			.output(bob, ["read", "shared"])
			.await?
			.status
			.success()
	);
	server
		.tg(root, ["grant", &subject, "object_subtree", &id.to_string()])
		.await?;
	server.tg(root, ["index", "--database"]).await?;
	assert_eq!(server.tg(bob, ["read", "shared"]).await?, "private");
	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn resolving_a_module_does_not_grant_access_to_a_private_dependency() -> tg::Result<()> {
	let server = start().await?;
	let bob = server.login("bob").await?;
	let session = server.client()?.session(&tg::Context::new(Some(bob.token)));
	let root = Some("root");
	let dependency = put(&server, r#"tg.file("private")"#).await?;
	let source = format!(
		r#"tg.file({{"contents":"wrapper","dependencies":{{"{dependency}":{{"node":{dependency}}}}}}})"#
	);
	let id = put(&server, &source).await?;
	server
		.tg(
			root,
			[
				"grant",
				&bob.user.id.to_string(),
				"object_node",
				&id.to_string(),
			],
		)
		.await?;
	server.tg(root, ["index", "--database"]).await?;

	// Resolve a dependency through a file that Bob can only read as a node.
	let edge = tg::graph::data::Edge::Object(id.clone());
	let source = tg::module::data::Source::Edge(edge);
	let referent = tg::Referent::with_node(source);
	let referrer = tg::module::Data {
		kind: tg::module::Kind::JavaScript,
		referent,
	};
	let import = tg::module::Import {
		kind: Some(tg::module::Kind::JavaScript),
		reference: dependency.to_string().parse()?,
	};
	let arg = tg::module::resolve::Arg {
		import,
		referrer: Some(referrer),
	};
	session.resolve_module(arg).await?;
	let output = session
		.try_get_object(&dependency, tg::object::get::Arg::default())
		.await?;
	assert!(output.is_none());
	server.stop().await?;

	Ok(())
}

async fn put(server: &Server, value: &str) -> tg::Result<tg::object::Id> {
	let output = server.tg(Some("root"), ["put", value]).await?;
	let referent = output.parse::<tg::Referent<tg::object::Id>>()?;
	Ok(referent.node)
}

async fn start() -> tg::Result<Server> {
	let mut config = Config::new();
	config.merge(deser_value::value!({
		"authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } },
		"sync": { "service": { "request_ack_timeout": 0.2, "retry": { "max_retries": 1 } } },
		"verification": { "permissions": { "searches": { "unnamed": true } } },
	}));
	let server = Server::start(env!("CARGO_BIN_EXE_tangram"), config).await?;
	Ok(server)
}
