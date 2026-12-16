use {
	crate::Component,
	tangram_cache::object::tokens::{Key, Value},
	tangram_client::prelude::*,
	tangram_server_core::{Session, location::Remote},
};

impl Component {
	pub(super) async fn cache_object_tokens(
		session: &Session,
		id: &tg::object::Id,
		name: &str,
		url: &str,
		verified: &[tg::authorization::Token],
		output: &tg::object::get::Output,
	) -> tg::Result<()> {
		if output.children.is_empty() {
			return Ok(());
		}
		let now = session.server.clock.unix_timestamp();
		let resource = tg::Id::from(id.clone());
		let mut parents = verified.to_vec();
		parents.extend_from_slice(output.tokens.local_authorization());
		parents.sort();
		parents.dedup();
		for parent in parents {
			if !parent.authorizes_object_subtree(&resource) || parent.body.expires_at < now {
				continue;
			}
			let mut children = std::collections::BTreeMap::new();
			for (id, child) in &output.children {
				let resource = tg::Id::from(id.clone());
				let tokens = child
					.tokens
					.local_authorization()
					.iter()
					.filter(|token| {
						token.authorizes_object_subtree(&resource)
							&& token.body.expires_at >= now
							&& token.body.expires_at <= parent.body.expires_at
					})
					.cloned()
					.collect::<Vec<_>>();
				if !tokens.is_empty() {
					children.insert(id.clone(), tokens);
				}
			}
			if children.len() != output.children.len() {
				continue;
			}
			let key = Key::new(id, name, url, &parent)?;
			let value = Value { children };
			session
				.server
				.cache
				.put_object_tokens(key, value.serialize()?)
				.await?;
		}
		Ok(())
	}

	pub(super) async fn restore_object_tokens(
		&self,
		session: &Session,
		id: &tg::object::Id,
		remotes: &[Remote],
		tokens: &tg::authorization::Tokens,
		output: &mut tg::object::get::Output,
	) {
		// A leaf has no child grants to recover, even when its bytes came from a remote.
		if remotes.is_empty() || !tokens.iter().any(|(location, _)| location.is_remote()) {
			return;
		}
		if output.children.is_empty()
			&& let Ok(data) = tg::object::Data::deserialize(id.kind(), output.bytes.clone())
		{
			let mut ids = std::collections::BTreeSet::new();
			data.children(&mut ids);
			if ids.is_empty() {
				return;
			}
		}
		for remote in remotes {
			let location = tg::Location::Remote(tg::location::Remote {
				name: remote.name.clone(),
				region: None,
			});
			let now = session.server.clock.unix_timestamp();
			let mut proofs = tokens.for_location(&location);
			proofs.retain_unexpired(now);
			if proofs.is_empty() {
				continue;
			}
			let result = Self::try_restore_object_tokens(
				session,
				id,
				&location,
				&remote.name,
				&proofs,
				output,
			)
			.await;
			if matches!(result, Ok(true)) {
				continue;
			}
			// Keep an independently authorized local read available when the remote is offline.
			if let Ok(Some(remote)) = self
				.try_get_object_remote(session, id, remote, false, false, tokens)
				.await
			{
				output.tokens.inherit(&remote.tokens);
				for (id, child) in remote.children {
					output
						.children
						.entry(id)
						.or_default()
						.tokens
						.inherit(&child.tokens);
				}
			}
		}
	}

	async fn try_restore_object_tokens(
		session: &Session,
		id: &tg::object::Id,
		location: &tg::Location,
		name: &str,
		proofs: &tg::authorization::Tokens,
		output: &mut tg::object::get::Output,
	) -> tg::Result<bool> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, name)
			.await?;
		let url = client.client().url().to_string();
		let now = session.server.clock.unix_timestamp();
		let resource = tg::Id::from(id.clone());
		let mut hit = false;
		for parent in proofs.local_authorization() {
			if !parent.authorizes_object_subtree(&resource) {
				continue;
			}
			let key = Key::new(id, name, &url, parent)?;
			let Some(bytes) = session.server.cache.try_get_object_tokens(key).await? else {
				continue;
			};
			let value = Value::deserialize(&bytes)?;
			if value
				.children
				.values()
				.any(|tokens| tokens.iter().all(|token| token.body.expires_at < now))
			{
				continue;
			}
			output
				.tokens
				.insert_authorization(location.clone(), parent.clone());
			for (id, children) in value.children {
				let mut tokens = tg::authorization::Tokens::default();
				tokens.set_local(children);
				tokens.retain_unexpired(now);
				session
					.server
					.components
					.authorization
					.update_tokens_and_location(
						session,
						&mut tokens,
						None,
						location,
						client.trusted(),
					)?;
				output
					.children
					.entry(id)
					.or_default()
					.tokens
					.inherit(&tokens);
			}
			hit = true;
		}
		Ok(hit)
	}
}
