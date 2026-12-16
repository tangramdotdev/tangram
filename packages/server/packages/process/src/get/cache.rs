use {
	super::TryGetProcessRemoteArg,
	crate::Component,
	std::collections::BTreeMap,
	tangram_client::{
		authorization::{Permission, Token, Tokens, permission::process::Permission as Field},
		prelude::*,
	},
	tangram_index::{
		prelude::*,
		process::tokens::{Key, Put, Value},
	},
	tangram_server_core::{Session, location::Remote},
};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(crate) struct Children {
	fields: BTreeMap<Field, BTreeMap<tg::Id, Tokens>>,
	parents: Tokens,
}

impl Component {
	pub(super) async fn cache_process_tokens(
		session: &Session,
		name: &str,
		url: &str,
		mut parents: Vec<Token>,
		output: &mut tg::process::get::Output,
	) -> tg::Result<()> {
		let now = session.server.clock.unix_timestamp();
		let resource = tg::Id::from(output.id.clone());
		parents.extend_from_slice(output.tokens.local_authorization());
		parents.sort();
		parents.dedup();
		let mut writes = Vec::new();
		for parent in parents {
			if !eligible(&parent, &resource, now) {
				continue;
			}
			// Store only the grants that this proof alone can derive.
			let mut value = Value::default();
			visit(session, &mut output.data, |field, id, tokens| {
				for token in tokens.local_authorization() {
					cache_grant(&mut value, &parent, field, &id, token, now);
				}
			})?;
			if value
				.children
				.values()
				.flat_map(|entries| entries.values())
				.all(Vec::is_empty)
			{
				continue;
			}
			let key = Key::new(&output.id, name, url, &parent)?;
			let value = value.serialize()?;
			let put = Put {
				expires_at: parent.body.expires_at,
				key,
				value,
			};
			writes.push(tangram_index::Write::PutProcessTokens(Box::new(put)));
		}
		if !writes.is_empty() {
			let arg = tangram_index::write::Arg { writes };
			session.server.index.write(arg).await??;
		}
		Ok(())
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
		let url = client.client().url().to_string();
		let resource = tg::Id::from(id.clone());
		let mut missing = false;
		for parent in proofs.local_authorization() {
			if !eligible(parent, &resource, now) {
				missing = true;
				continue;
			}
			let key = Key::new(id, &source.name, &url, parent)?;
			let Some(bytes) = session.server.index.try_get_process_tokens(key).await? else {
				missing = true;
				continue;
			};
			let value = Value::deserialize(&bytes)?;
			children
				.parents
				.insert_authorization(location.clone(), parent.clone());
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

fn eligible(parent: &Token, id: &tg::Id, now: i64) -> bool {
	parent.body.expires_at >= now
		&& parent.body.subject.is_none()
		&& parent.body.sync.is_none()
		&& parent.authorizes(id, Permission::Process(Field::Node))
}

fn cache_grant(
	value: &mut Value,
	parent: &Token,
	field: Field,
	id: &tg::Id,
	token: &Token,
	now: i64,
) {
	if !permits(parent, field, id, token) {
		return;
	}

	// Leave a missing grant empty so a partial hit still refreshes the process.
	let entries = value
		.children
		.entry(field)
		.or_default()
		.entry(id.clone())
		.or_default();
	if (now..=parent.body.expires_at).contains(&token.body.expires_at) {
		tg::authorization::tokens::inherit(entries, std::slice::from_ref(token));
	}
}

fn permits(parent: &Token, field: Field, id: &tg::Id, token: &Token) -> bool {
	if token.body.resource != *id || token.body.subject.is_some() || token.body.sync.is_some() {
		return false;
	}
	if field == Field::Subtree {
		// Only the parent may receive the child's original spawn token.
		return token.body.permissions.iter().all(|permission| {
			let Permission::Process(permission) = permission else {
				return false;
			};
			parent
				.body
				.authorizes(Permission::Process(permission.to_subtree()))
		});
	}
	let subtree = Permission::Object(tg::authorization::permission::object::Permission::Subtree);
	parent.body.authorizes(Permission::Process(field))
		&& token
			.body
			.permissions
			.iter()
			.all(|permission| subtree.implies(*permission))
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
