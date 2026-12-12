use {crate::Component, tangram_client::prelude::*};

#[test]
fn spawn_command_authorization_tokens_for_sync_survive_forwarding() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let sync = tg::sync::Id::new();
	let file = tg::file::Id::new(b"file");
	let blob = tg::blob::Id::new(b"input");
	let executable = tg::command::data::Executable {
		artifact: Some(file.into()),
		path: None,
	};
	let arg = tg::value::Data::Object(tg::Referent::with_node(
		tg::directory::Id::new(b"arg").into(),
	));
	let env = tg::value::Data::Object(tg::Referent::with_node(tg::file::Id::new(b"env").into()));
	let inline = tg::process::spawn::CommandArg {
		args: vec![tg::command::data::Value::Value(tg::value::Data::Array(
			vec![arg],
		))],
		cwd: None,
		env: [("INPUT".into(), tg::command::data::Value::Value(env))].into(),
		executable: tg::Referent::with_node(executable),
		host: None,
		stdin: Some(tg::Referent::with_node(blob)),
		user: None,
	};
	let locations = [
		tg::Location::Local(tg::location::Local {
			region: Some("east".into()),
		}),
		tg::Location::Remote(tg::location::Remote {
			name: "remote".into(),
			region: None,
		}),
	];
	for location in locations {
		for node in [
			tg::Either::Left(inline.clone()),
			tg::Either::Right(tg::command::Id::new(b"command")),
		] {
			let count = if node.is_left() { 4 } else { 1 };
			let mut command = tg::Referent::with_node(node);

			// The push header returns each node with its scoped sync token keyed by the destination.
			let mut expected = std::collections::BTreeMap::new();
			let mut nodes = Vec::new();
			for object in Component::spawn_process_command_objects(&command).unwrap() {
				let body = tg::authorization::Body {
					expires_at: i64::MAX,
					permissions: vec![tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Subtree,
					)],
					resource: object.node.clone().into(),
					root: None,
					subject: Some(tg::authorization::Subject::Root),
					sync: Some(sync.clone()),
				};
				let token = tg::authorization::Token::sign(body, &key).unwrap();
				let mut tokens = tg::authorization::Tokens::default();
				tokens.insert_authorization(location.clone(), token.clone());
				let options = tg::referent::Options {
					tokens,
					..Default::default()
				};
				nodes.push(tg::Referent::new(
					tg::Id::from(object.node.clone()),
					options,
				));
				expected.insert(object.node, token);
			}
			Component::set_spawn_process_command_node_tokens(&mut command, &nodes);
			Component::update_spawn_process_command_for_location(&mut command, &location);
			if let tg::Either::Left(command) = &command.node {
				assert!(command.host.is_none());
			}
			let json = serde_json::to_value(&command).unwrap();
			let command = serde_json::from_value(json).unwrap();
			let objects = Component::spawn_process_command_objects(&command).unwrap();
			assert_eq!(objects.len(), count);
			for object in objects {
				assert_eq!(
					object.options.tokens.local_authorization(),
					std::slice::from_ref(&expected[&object.node])
				);
			}
		}
	}
}

#[test]
fn spawn_command_uses_push_output_tokens() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let file = tg::file::Id::new(b"file");
	let blob = tg::blob::Id::new(b"input");
	let executable = tg::command::data::Executable {
		artifact: Some(file.into()),
		path: None,
	};
	let inline = tg::process::spawn::CommandArg {
		args: Vec::new(),
		cwd: None,
		env: std::collections::BTreeMap::new(),
		executable: tg::Referent::with_node(executable),
		host: Some("aarch64-darwin".into()),
		stdin: Some(tg::Referent::with_node(blob)),
		user: None,
	};
	let location = tg::Location::Remote(tg::location::Remote {
		name: "remote".into(),
		region: None,
	});
	for node in [
		tg::Either::Left(inline),
		tg::Either::Right(tg::command::Id::new(b"command")),
	] {
		// Create the push output nodes with the destination's authorization tokens from the get output.
		let mut command = tg::Referent::with_node(node);
		let mut expected = std::collections::BTreeMap::new();
		let mut tokens = tg::authorization::Tokens::default();
		for object in Component::spawn_process_command_objects(&command).unwrap() {
			let body = tg::authorization::Body {
				expires_at: i64::MAX,
				permissions: vec![tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				)],
				resource: object.node.clone().into(),
				root: None,
				subject: None,
				sync: None,
			};
			let token = tg::authorization::Token::sign(body, &key).unwrap();
			tokens.insert_authorization(location.clone(), token.clone());
			expected.insert(object.node, token);
		}

		// Inherit the authorization tokens and rebase the command for the destination.
		Component::inherit_spawn_process_command_tokens(&mut command, &tokens);
		Component::update_spawn_process_command_for_location(&mut command, &location);

		// Verify that each command object carries its authorization token from the push.
		let objects = Component::spawn_process_command_objects(&command).unwrap();
		assert_eq!(objects.len(), expected.len());
		for object in objects {
			assert_eq!(
				object.options.tokens.local_authorization(),
				std::slice::from_ref(&expected[&object.node])
			);
		}
	}
}
