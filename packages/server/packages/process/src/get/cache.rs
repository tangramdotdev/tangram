use {
	super::TryGetProcessRemoteArg,
	crate::Component,
	std::collections::BTreeMap,
	tangram_client::{
		authorization::{Token, Tokens, permission::process::Permission as Field},
		prelude::*,
	},
	tangram_index::{
		prelude::*,
		process::tokens::{Key, Put, Value},
	},
	tangram_server_core::{Session, location::Remote},
};

#[derive(Default)]
pub(crate) struct Children {
	fields: BTreeMap<Field, BTreeMap<tg::Id, Tokens>>,
	parents: Tokens,
}

impl Component {
	pub(super) async fn cache_process_tokens(
		session: &Session,
		name: &str,
		client: &tg::Session,
		verified: &[Token],
		output: &mut tg::process::get::Output,
	) -> tg::Result<()> {
		// Cache the remote's grants together, without splitting a combined grant across its proofs.
		let mut value = Value::default();
		visit(session, &mut output.data, |field, id, tokens| {
			let grants = tokens.local_authorization();
			if !grants.is_empty() {
				value
					.children
					.entry(field)
					.or_default()
					.insert(id, grants.to_vec());
			}
		})?;
		if value.children.is_empty() {
			return Ok(());
		}

		// Accept either the verified request or the process tokens issued with this response.
		let now = session.server.clock.unix_timestamp();
		let mut writes = Vec::new();
		let returned = output.tokens.local_authorization();
		for parents in [verified, returned] {
			let Some(expires_at) = parents.iter().map(|token| token.body.expires_at).min() else {
				continue;
			};
			if expires_at < now
				|| parents
					.iter()
					.any(|token| token.body.subject.is_some() || token.body.sync.is_some())
			{
				continue;
			}
			let key = Self::process_token_key(&output.id, name, client, parents)?;
			let put = Put {
				expires_at,
				key,
				value: value.serialize()?,
			};
			writes.push(tangram_index::Write::PutProcessTokens(Box::new(put)));
			if verified == returned {
				break;
			}
		}
		if !writes.is_empty() {
			let arg = tangram_index::write::Arg { writes };
			session.server.index.write(arg).await??;
		}
		Ok(())
	}

	fn process_token_key(
		id: &tg::process::Id,
		name: &str,
		client: &tg::Session,
		tokens: &[Token],
	) -> tg::Result<Key> {
		let authority = tg::authorization::Authority::tokens(client.context(), tokens)?;
		let url = client.client().url().to_string();
		Ok(Key::new(id, name, &url, &authority))
	}

	pub(super) async fn restore_process_tokens(
		&self,
		session: &Session,
		tokens: &Tokens,
		remotes: &[Remote],
		output: &mut tg::process::get::Output,
	) -> tg::Result<()> {
		let Some(location @ tg::Location::Remote(_)) = &output.location else {
			return Ok(());
		};
		let children = self
			.process_tokens(session, &output.id, tokens, remotes, location)
			.await?;
		output.tokens.inherit(&children.parents);
		children.apply_to_data(session, &mut output.data)?;
		Ok(())
	}

	pub(crate) async fn indexed_process_tokens(
		&self,
		session: &Session,
		id: &tg::process::Id,
		tokens: &Tokens,
		location_arg: Option<&tg::location::Arg>,
	) -> tg::Result<Children> {
		if !tokens.iter().any(|(location, _)| location.is_remote()) {
			return Ok(Children::default());
		}
		let Some(location @ tg::Location::Remote(_)) = session
			.server
			.index
			.try_get_process(id)
			.await?
			.and_then(|process| process.location)
		else {
			return Ok(Children::default());
		};
		let locations = session.locations(location_arg).await?;
		self.process_tokens(session, id, tokens, &locations.remotes, &location)
			.await
	}

	async fn process_tokens(
		&self,
		session: &Session,
		id: &tg::process::Id,
		tokens: &Tokens,
		remotes: &[Remote],
		location: &tg::Location,
	) -> tg::Result<Children> {
		let mut children = Children::default();
		let tg::Location::Remote(source) = location else {
			return Ok(children);
		};
		let Some(remote) = remotes.iter().find(|remote| remote.name == source.name) else {
			return Ok(children);
		};
		let now = session.server.clock.unix_timestamp();
		let mut proofs = tokens.for_location(location);
		proofs.retain_unexpired(now);
		if proofs.is_empty() {
			return Ok(children);
		}
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &source.name)
			.await?;
		let parents = proofs.local_authorization();
		let key = Self::process_token_key(id, &source.name, &client, parents)?;
		let mut missing = false;
		if let Some(bytes) = session.server.index.try_get_process_tokens(key).await? {
			let value = Value::deserialize(&bytes)?;
			for parent in parents {
				children
					.parents
					.insert_authorization(location.clone(), parent.clone());
			}
			for (field, entries) in value.children {
				for (id, entry) in entries {
					let mut grants = Tokens::with_authorization(entry);
					grants.retain_unexpired(now);
					if grants.is_empty() {
						missing = true;
						continue;
					}
					session
						.server
						.components
						.authorization
						.update_tokens_and_location(
							session,
							&mut grants,
							None,
							location,
							client.trusted(),
						)?;
					children.insert(field, id, &grants);
				}
			}
		} else {
			missing = true;
		}
		if missing {
			let arg = TryGetProcessRemoteArg {
				availability: false,
				id,
				metadata: false,
				remote,
				tokens,
			};
			if let Ok(Some(mut output)) = self.try_get_process_remote(session, arg).await {
				children.parents.inherit(&output.tokens);
				visit(session, &mut output.data, |field, id, tokens| {
					children.insert(field, id, tokens);
				})?;
			}
		}
		Ok(children)
	}
}

impl Children {
	pub(crate) fn apply_to_data(
		&self,
		session: &Session,
		data: &mut tg::process::Data,
	) -> tg::Result<()> {
		if !self.fields.is_empty() {
			visit(session, data, |field, id, tokens| {
				self.apply(field, &id, tokens);
			})?;
		}
		Ok(())
	}

	pub(crate) fn apply_to_outcome(&self, outcome: &mut tg::process::outcome::Data) {
		if self.fields.is_empty() {
			return;
		}
		if let Some(error) = &mut outcome.error {
			match error {
				tg::Either::Left(error) => {
					tangram_server_process_common::update_process_error_tokens(
						error,
						&mut |tokens, id| {
							self.apply(Field::NodeErrorObjects, &id.clone().into(), tokens);
						},
					);
				},
				tg::Either::Right(error) => self.apply(
					Field::NodeErrorObjects,
					&error.node.clone().into(),
					&mut error.options.tokens,
				),
			}
		}
		if let Some(output) = &mut outcome.output {
			tangram_server_process_common::update_process_value_tokens(
				output,
				&mut |tokens, id| self.apply(Field::NodeOutputObjects, &id.clone().into(), tokens),
			);
		}
	}

	fn insert(&mut self, field: Field, id: tg::Id, tokens: &Tokens) {
		self.fields
			.entry(field)
			.or_default()
			.entry(id)
			.or_default()
			.inherit(tokens);
	}

	pub(crate) fn apply(&self, field: Field, id: &tg::Id, tokens: &mut Tokens) {
		if let Some(grants) = self.fields.get(&field).and_then(|entries| entries.get(id)) {
			tokens.inherit(grants);
		}
	}
}

fn visit(
	session: &Session,
	data: &mut tg::process::Data,
	mut update: impl FnMut(Field, tg::Id, &mut Tokens),
) -> tg::Result<()> {
	for child in data.children.iter_mut().flatten() {
		update(
			Field::Subtree,
			child.process.node.clone().into(),
			&mut child.process.options.tokens,
		);
	}
	match &mut data.command.node {
		tg::Either::Left(command) => {
			Component::add_tokens_to_process_get_command(session, command, &mut |id, tokens| {
				update(Field::NodeCommandObjects, id.clone().into(), tokens);
				Ok(None)
			})?;
		},
		tg::Either::Right(id) => update(
			Field::NodeCommandObjects,
			id.clone().into(),
			&mut data.command.options.tokens,
		),
	}
	if let Some(error) = &mut data.error {
		match &mut error.node {
			tg::Either::Left(error) => tangram_server_process_common::update_process_error_tokens(
				error,
				&mut |tokens, id| update(Field::NodeErrorObjects, id.clone().into(), tokens),
			),
			tg::Either::Right(id) => update(
				Field::NodeErrorObjects,
				id.clone().into(),
				&mut error.options.tokens,
			),
		}
	}
	if let Some(log) = &mut data.log {
		update(
			Field::NodeLogObjects,
			log.node.clone().into(),
			&mut log.options.tokens,
		);
	}
	if let Some(output) = &mut data.output {
		tangram_server_process_common::update_process_value_tokens(
			&mut output.node,
			&mut |tokens, id| update(Field::NodeOutputObjects, id.clone().into(), tokens),
		);
	}
	Ok(())
}
