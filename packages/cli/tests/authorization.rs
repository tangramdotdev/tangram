use {
	futures::StreamExt as _,
	std::ops::ControlFlow,
	tangram_client::{
		prelude::*,
		sync::{GetMessage, Message, PutMessage, PutNodeMessage},
	},
	tangram_tests_util::{Config, Temp, cli::Server},
};

#[tokio::test]
async fn only_a_region_can_forward_tag_permissions() -> tg::Result<()> {
	let mut config = Config::new();
	config.merge(serde_json::json!({
		"authentication": { "users": { "providers": { "insecure": true } } },
		"region_secret": "region",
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
		tokens: Vec::new(),
	};
	let messages = [
		Ok(Message::Put(PutMessage::EndRoots)),
		Ok(Message::Put(PutMessage::Node(PutNodeMessage::Tag(tag)))),
		Ok(Message::Get(GetMessage::End)),
		Ok(Message::Put(PutMessage::End)),
		Ok(Message::End),
	];
	let input = futures::stream::iter(messages).boxed();
	let (_, mut output) = match session
		.sync_with_region_secret(tg::sync::Arg::default(), secret, input)
		.await?
	{
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	while let Some(message) = output.next().await {
		message?;
	}
	Ok(())
}

#[tokio::test]
async fn syncing_a_tag_requires_the_token_subject_to_prove_access() -> tg::Result<()> {
	let (server, secret) = start().await?;
	let alice = server.login("alice").await?;
	let bob = server.login("bob").await?;
	let session = server
		.client()?
		.session(&tg::Context::new(Some(bob.token.clone())));
	let root = Some("root");
	let id = put(&server, r#"tg.file("private")"#).await?;
	let token = sign(&secret, id.clone().into(), alice.user.id.clone(), None)?;
	server.tg(root, ["index", "--database"]).await?;

	// Sync a tag without sending its target. Only the token can establish access.
	let tag = tg::sync::PutNodeTagMessage {
		id: tg::tag::Id::new(),
		name: "shared".into(),
		parent: None,
		permissions: None,
		specifier: "shared".parse()?,
		target: id.clone().into(),
		target_included: false,
		tokens: vec![token],
	};
	let messages = [
		Ok(Message::Put(PutMessage::EndRoots)),
		Ok(Message::Put(PutMessage::Node(PutNodeMessage::Tag(tag)))),
		Ok(Message::Get(GetMessage::End)),
		Ok(Message::Put(PutMessage::End)),
		Ok(Message::End),
	];
	let input = futures::stream::iter(messages).boxed();
	let (_, mut output) = match session.sync(tg::sync::Arg::default(), input).await? {
		ControlFlow::Break(output) => output,
		ControlFlow::Continue(error) => return Err(error),
	};
	while let Some(message) = output.next().await {
		message?;
	}
	server.tg(root, ["index", "--database"]).await?;

	// Bob can read the tag, but its target is private until Alice has permission.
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
		.tg(
			root,
			[
				"grant",
				&alice.user.id.to_string(),
				"object_subtree",
				&id.to_string(),
			],
		)
		.await?;
	server.tg(root, ["index", "--database"]).await?;
	assert_eq!(server.tg(bob, ["read", "shared"]).await?, "private");
	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn resolving_a_module_preserves_the_token_subject_and_root() -> tg::Result<()> {
	let (server, secret) = start().await?;
	let alice = server.login("alice").await?;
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

	// Bob can resolve the reference using the file node while Alice's subtree permission remains unproven.
	for original in [
		None,
		Some(tg::object::Id::from(tg::directory::Id::new(b"root"))),
	] {
		let token = sign(
			&secret,
			id.clone().into(),
			alice.user.id.clone(),
			original.clone(),
		)?;
		let edge = tg::graph::data::Edge::Object(id.clone());
		let source = tg::module::data::Source::Edge(edge);
		let referent = tg::Referent::with_node_and_local_tokens(source, vec![token.clone()]);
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
		let output = session.resolve_module(arg).await?;
		let tokens = output.module.referent.tokens().local_authorization();
		let target = tg::Id::from(dependency.clone());
		let mut found = false;
		for child in tokens.iter().filter(|child| child.body.resource == target) {
			assert_eq!(child.body.subject, token.body.subject);
			assert_eq!(child.body.sync, token.body.sync);
			assert_eq!(
				child.body.root,
				Some(original.clone().unwrap_or_else(|| id.clone()))
			);
			found = true;
		}
		assert!(found);
	}
	server.stop().await?;

	Ok(())
}

async fn put(server: &Server, value: &str) -> tg::Result<tg::object::Id> {
	let output = server
		.tg(Some("root"), ["put", "--no-tokens", value])
		.await?;
	let referent = output.parse::<tg::Referent<tg::object::Id>>()?;
	Ok(referent.node)
}

async fn start() -> tg::Result<(Server, tg::authorization::Secret)> {
	let temp = Temp::new().map_err(|error| tg::error!(!error, "failed to create the directory"))?;
	let path = temp.path().join("secret");
	let bytes = [7; 32];
	std::fs::write(&path, bytes)
		.map_err(|error| tg::error!(!error, "failed to write the secret"))?;
	let secret = tg::authorization::Secret::new(0, tg::authorization::Algorithm::HmacSha256, bytes);
	let mut config = Config::new();
	config.merge(serde_json::json!({
		"authentication": { "root": { "token": "root" }, "users": { "providers": { "insecure": true } } },
		"authorization": { "tokens": { "secret": { "algorithm": "hmac_sha256", "id": 0, "path": path } } },
		"sync": { "service": { "request_ack_timeout": 0.2, "retry": { "max_retries": 1 } } },
	}));
	let server = Server::start(env!("CARGO_BIN_EXE_tangram"), config).await?;
	Ok((server, secret))
}

fn sign(
	secret: &tg::authorization::Secret,
	resource: tg::Id,
	subject: tg::user::Id,
	root: Option<tg::object::Id>,
) -> tg::Result<tg::authorization::Token> {
	let permission = tg::authorization::Permission::Object(
		tg::authorization::permission::object::Permission::Subtree,
	);
	let body = tg::authorization::Body {
		expires_at: i64::MAX,
		permissions: vec![permission],
		resource,
		root,
		subject: Some(tg::authorization::Subject::User(subject)),
		sync: Some(tg::sync::Id::new()),
	};
	tg::authorization::Token::sign(body, secret)
}
