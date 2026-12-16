use {
	crate::Component,
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::{authorization::permission::process::Permission, prelude::*},
	tangram_server_core::{Session, authorization::CreateObjectToken},
};

impl Component {
	pub(crate) async fn cache_process_children(
		session: &Session,
		output: &tg::process::get::Output,
	) {
		let permissions = output
			.permissions
			.iter()
			.filter(|permission| {
				*permission != Permission::Parent && *permission == permission.to_subtree()
			})
			.map(tg::authorization::Permission::Process)
			.collect::<Vec<_>>();
		if permissions.is_empty() {
			return;
		}
		for child in output.data.children.iter().flatten() {
			session
				.cache_permissions(
					child.process.node.clone().into(),
					permissions.clone(),
					None,
					None,
				)
				.await;
		}
	}

	pub(super) async fn add_tokens_to_process_get_output(
		session: &Session,
		id: &tg::process::Id,
		authorization: tangram_server_core::authorization::Output,
		output: &mut tg::process::get::Output,
	) -> tg::Result<()> {
		Self::cache_process_children(session, output).await;

		// Bound newly created tokens by the lifetime of the accepted authorization.
		let expires_at = Self::process_get_token_expires_at(session, authorization.expires_at)?;
		let permissions = authorization.permissions;
		if let Some(token) = session.server.components.authorization.create_token(
			session,
			id.clone().into(),
			permissions.iter().collect(),
			expires_at,
		)? {
			output.tokens.insert_local_authorization(token);
		}

		// Derive child tokens from the subtree permissions on this process.
		let child_permissions = permissions
			.iter()
			.filter(|permission| {
				matches!(permission, tg::authorization::Permission::Process(permission)
				if *permission != Permission::Parent && *permission == permission.to_subtree())
			})
			.collect::<Vec<_>>();
		if !child_permissions.is_empty() {
			for child in output.data.children.iter_mut().flatten() {
				if let Some(token) = session.server.components.authorization.create_token(
					session,
					child.process.node.clone().into(),
					child_permissions.clone(),
					expires_at,
				)? {
					child
						.process
						.options
						.tokens
						.insert_local_authorization(token);
				}
			}
		}

		// Derive object subtree tokens from the process field permissions.
		let object_time_to_live = i64::try_from(
			session
				.server
				.config
				.object
				.permission_time_to_live
				.as_secs(),
		)
		.map_err(|error| tg::error!(!error, "failed to convert the object permission ttl"))?;
		let object_expires_at = session
			.server
			.clock
			.unix_timestamp()
			.checked_add(object_time_to_live)
			.ok_or_else(|| tg::error!("the object permission expiration overflowed"))?
			.min(expires_at);
		let data = &mut output.data;
		let command = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeCommandObjects,
		));
		let error = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeErrorObjects,
		));
		let log = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeLogObjects,
		));
		let output = permissions.contains(tg::authorization::Permission::Process(
			Permission::NodeOutputObjects,
		));

		// Collect the objects of the permitted fields.
		let mut objects = BTreeSet::new();
		if command {
			objects.extend(data.command.objects().into_iter().map(|object| object.node));
		}
		if error && let Some(error) = &data.error {
			match &error.node {
				tg::Either::Left(data) => data.children(&mut objects),
				tg::Either::Right(id) => {
					objects.insert(id.clone().into());
				},
			}
		}
		if log && let Some(log) = &data.log {
			objects.insert(log.node.clone().into());
		}
		if output && let Some(output) = &data.output {
			output.node.children(&mut objects);
		}

		// Verify the objects as the process, so that a token authorizes only what the process has proven.
		let proofs = Self::verify_process_objects(session, id, objects).await?;
		let mut create_token = |object: &tg::object::Id, tokens: &mut tg::authorization::Tokens| {
			Self::create_process_object_token(session, &proofs, object, tokens, object_expires_at)
		};

		if command {
			match &mut data.command.node {
				tg::Either::Left(command) => {
					Self::add_tokens_to_process_get_command(session, command, &mut create_token)?;
				},
				tg::Either::Right(id) => {
					if let Some(token) =
						create_token(&id.clone().into(), &mut data.command.options.tokens)?
					{
						let resource = tg::Id::from(id.clone());
						data.command
							.options
							.tokens
							.insert_local_authorization(token);
						data.command.options.tokens.normalize(Some(&resource));
					}
				},
			}
		}
		if error && let Some(error) = &mut data.error {
			match &mut error.node {
				tg::Either::Left(data) => {
					Self::add_tokens_to_process_get_error(session, data, &mut create_token)?;
				},
				tg::Either::Right(id) => {
					if let Some(token) =
						create_token(&id.clone().into(), &mut error.options.tokens)?
					{
						error.options.tokens.insert_local_authorization(token);
					}
				},
			}
		}
		if log
			&& let Some(log) = &mut data.log
			&& let Some(token) = create_token(&log.node.clone().into(), &mut log.options.tokens)?
		{
			log.options.tokens.insert_local_authorization(token);
		}
		if output && let Some(output) = &mut data.output {
			session
				.server
				.components
				.authorization
				.add_tokens_to_value_data(&mut output.node, &mut create_token)?;
		}

		Ok(())
	}

	pub(crate) async fn add_tokens_to_process_outcome(
		session: &Session,
		id: &tg::process::Id,
		permissions: tg::authorization::permission::process::Set,
		authorization_expires_at: Option<i64>,
		outcome: &mut tg::process::outcome::Data,
	) -> tg::Result<()> {
		// Bound newly created object tokens by the lifetime of the accepted authorization.
		let expires_at = Self::process_get_token_expires_at(session, authorization_expires_at)?;
		let object_time_to_live = i64::try_from(
			session
				.server
				.config
				.object
				.permission_time_to_live
				.as_secs(),
		)
		.map_err(|error| tg::error!(!error, "failed to convert the object permission ttl"))?;
		let object_expires_at = session
			.server
			.clock
			.unix_timestamp()
			.checked_add(object_time_to_live)
			.ok_or_else(|| tg::error!("the object permission expiration overflowed"))?
			.min(expires_at);
		let error =
			permissions.contains(tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS);
		let output =
			permissions.contains(tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS);

		// Collect the objects of the permitted outcome fields.
		let mut objects = BTreeSet::new();
		if error && let Some(error) = &outcome.error {
			match error {
				tg::Either::Left(data) => data.children(&mut objects),
				tg::Either::Right(error) => {
					objects.insert(error.node.clone().into());
				},
			}
		}
		if output && let Some(output) = &outcome.output {
			output.children(&mut objects);
		}

		// Verify the objects as the process, so that a token authorizes only what the process has proven.
		let proofs = Self::verify_process_objects(session, id, objects).await?;
		let mut create_token = |object: &tg::object::Id, tokens: &mut tg::authorization::Tokens| {
			Self::create_process_object_token(session, &proofs, object, tokens, object_expires_at)
		};
		if error && let Some(error) = &mut outcome.error {
			match error {
				tg::Either::Left(data) => {
					Self::add_tokens_to_process_get_error(session, data, &mut create_token)?;
				},
				tg::Either::Right(error) => {
					if let Some(token) =
						create_token(&error.node.clone().into(), &mut error.options.tokens)?
					{
						error.options.tokens.insert_local_authorization(token);
					}
				},
			}
		}
		if output && let Some(output) = &mut outcome.output {
			session
				.server
				.components
				.authorization
				.add_tokens_to_value_data(output, &mut create_token)?;
		}

		Ok(())
	}

	pub(crate) fn add_tokens_to_process_get_command(
		session: &Session,
		data: &mut tg::process::data::Command,
		create_token: &mut CreateObjectToken<'_>,
	) -> tg::Result<()> {
		if let Some(artifact) = &data.executable.node.artifact {
			let id = tg::object::Id::from(artifact.clone());
			if let Some(token) = create_token(&id, &mut data.executable.options.tokens)? {
				let resource = tg::Id::from(id);
				data.executable
					.options
					.tokens
					.insert_local_authorization(token);
				data.executable.options.tokens.normalize(Some(&resource));
			}
		}
		for value in data.args.iter_mut().chain(data.env.values_mut()) {
			let (tg::command::data::Value::String(value) | tg::command::data::Value::Value(value)) =
				value;
			session
				.server
				.components
				.authorization
				.add_tokens_to_value_data(value, create_token)?;
		}
		if let Some(stdin) = &mut data.stdin {
			let id = tg::object::Id::from(stdin.node.clone());
			if let Some(token) = create_token(&id, &mut stdin.options.tokens)? {
				let resource = tg::Id::from(id);
				stdin.options.tokens.insert_local_authorization(token);
				stdin.options.tokens.normalize(Some(&resource));
			}
		}

		Ok(())
	}

	pub(crate) fn add_tokens_to_process_get_error(
		session: &Session,
		data: &mut tg::error::Data,
		create_token: &mut CreateObjectToken<'_>,
	) -> tg::Result<()> {
		for diagnostic in data.diagnostics.iter_mut().flatten() {
			if let Some(location) = &mut diagnostic.location {
				session
					.server
					.components
					.authorization
					.add_tokens_to_module_data(&mut location.module, create_token)?;
			}
		}
		for location in data
			.location
			.iter_mut()
			.chain(data.stack.iter_mut().flatten())
		{
			if let tg::error::data::File::Module(module) = &mut location.file {
				session
					.server
					.components
					.authorization
					.add_tokens_to_module_data(module, create_token)?;
			}
		}
		if let Some(source) = &mut data.source {
			match &mut source.node {
				tg::Either::Left(error) => {
					Self::add_tokens_to_process_get_error(session, error, create_token)?;
				},
				tg::Either::Right(id) => {
					if let Some(token) =
						create_token(&id.clone().into(), &mut source.options.tokens)?
					{
						let resource = tg::Id::from(id.clone());
						source.options.tokens.insert_local_authorization(token);
						source.options.tokens.normalize(Some(&resource));
					}
				},
			}
		}
		Ok(())
	}

	/// Verify the objects as the process with the permissions that the process has directly, without a search, and return the permissions that the process has proven on each.
	pub(crate) async fn verify_process_objects(
		session: &Session,
		id: &tg::process::Id,
		objects: BTreeSet<tg::object::Id>,
	) -> tg::Result<BTreeMap<tg::object::Id, tangram_server_core::verify::Output>> {
		if objects.is_empty() {
			return Ok(BTreeMap::new());
		}
		let mut permissions = tg::authorization::permission::object::Set::NODE;
		permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
		let permissions = tg::authorization::permission::Set::Object(permissions);
		// Check storage in the same batch before removing a token that can locate an in-progress push.
		let storage = tg::storage::Set::Object(tg::object::storage::Set::SUBTREE);
		let objects = objects.into_iter().collect::<Vec<_>>();
		let args = objects
			.iter()
			.map(|object| (object.clone(), permissions, storage))
			.collect::<Vec<_>>();
		let subject = tg::authorization::Subject::Process(id.clone());
		let outputs = session
			.verify_batch_with_subject_without_search(args, permissions.empty_like(), subject)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to verify the process objects"))?;
		let mut proofs = BTreeMap::new();
		for (object, proof) in std::iter::zip(objects, outputs) {
			// Keep the sync available to the reader until the process's objects are stored.
			let principal = tg::Principal::Process(id.clone());
			if session.context.principal != principal && !proof.storage.contains(storage) {
				let key = tangram_server_core::authorization::cache::Key {
					principal,
					resource: object.clone().into(),
				};
				let server = &session.server;
				for entry in server
					.authorization_cache
					.get(&key, server.clock.unix_timestamp())
					.await
				{
					if let Some(sync) = entry.sync {
						session
							.cache_permissions(
								key.resource.clone(),
								entry.permissions,
								Some(sync),
								Some(entry.expires_at),
							)
							.await;
					}
				}
			}
			if proof.permissions.is_empty() {
				continue;
			}
			session
				.cache_permissions(
					object.clone().into(),
					proof.permissions.iter().collect(),
					None,
					proof.expires_at,
				)
				.await;
			proofs.insert(object, proof);
		}

		Ok(proofs)
	}

	/// Create a token for an object with the permissions that the process has proven on it.
	pub(crate) fn create_process_object_token(
		session: &Session,
		proofs: &BTreeMap<tg::object::Id, tangram_server_core::verify::Output>,
		object: &tg::object::Id,
		tokens: &mut tg::authorization::Tokens,
		expires_at: i64,
	) -> tg::Result<Option<tg::authorization::Token>> {
		let Some(proof) = proofs.get(object) else {
			return Ok(None);
		};
		let expires_at = proof.expires_at.map_or(expires_at, |proof_expires_at| {
			proof_expires_at.min(expires_at)
		});
		let permissions = proof.permissions.iter().collect();
		let token = session.server.components.authorization.create_token(
			session,
			object.clone().into(),
			permissions,
			expires_at,
		)?;

		// A direct permission alone cannot tell a reader where to wait for missing bytes.
		if let Some(direct) = &token
			&& proof
				.storage
				.contains(tg::storage::Set::Object(tg::object::storage::Set::SUBTREE))
			&& let Some(mut entry) = tokens.remove_local()
		{
			entry.retain(|existing| {
				!existing.body.has_subject()
					|| existing.body.resource != direct.body.resource
					|| existing.body.expires_at > direct.body.expires_at
					|| !existing
						.body
						.permissions
						.iter()
						.all(|permission| direct.body.authorizes(*permission))
			});
			tokens.set_local(entry);
		}

		Ok(token)
	}
}
