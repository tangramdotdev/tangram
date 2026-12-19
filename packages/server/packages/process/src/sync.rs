use {
	crate::Component,
	std::collections::{BTreeMap, BTreeSet, btree_map::Entry},
	tangram_client::prelude::*,
	tangram_server_core::Session,
	tangram_server_process_common::{update_process_error_tokens, update_process_value_tokens},
};

pub(crate) struct Tokens<'a> {
	error: Option<tg::Error>,
	objects: BTreeSet<tg::object::Id>,
	principal: &'a tg::Principal,
	session: &'a Session,
	sync: &'a tg::sync::Id,
	values: BTreeMap<tg::object::Id, tg::authorization::Token>,
}

impl Component {
	pub(crate) async fn add_process_command_sync_tokens(
		session: &Session,
		recipient: &tg::Principal,
		principal: &tg::Principal,
		data: &mut tg::process::Data,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let mut tokens = Tokens::new(session, principal, sync);
		match &mut data.command.node {
			tg::Either::Left(command) => {
				Self::add_tokens_to_process_get_command(session, command, &mut |id, _| {
					tokens.token(id)
				})?;
			},
			tg::Either::Right(id) => {
				tokens.insert(&mut data.command.options.tokens, &id.clone().into());
			},
		}
		tokens.finish(recipient).await
	}

	pub(crate) async fn add_process_outcome_sync_tokens(
		session: &Session,
		principal: &tg::Principal,
		data: &mut tg::process::Data,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let mut tokens = Tokens::new(session, principal, sync);
		let mut insert =
			|target: &mut tg::authorization::Tokens, id: &tg::object::Id| tokens.insert(target, id);
		if let Some(error) = &mut data.error {
			match &mut error.node {
				tg::Either::Left(data) => update_process_error_tokens(data, &mut insert),
				tg::Either::Right(id) => insert(&mut error.options.tokens, &id.clone().into()),
			}
		}
		if let Some(log) = &mut data.log {
			insert(&mut log.options.tokens, &log.node.clone().into());
		}
		if let Some(output) = &mut data.output {
			update_process_value_tokens(&mut output.node, &mut insert);
		}
		tokens.finish(principal).await
	}
}

impl<'a> Tokens<'a> {
	pub(crate) fn new(
		session: &'a Session,
		principal: &'a tg::Principal,
		sync: &'a tg::sync::Id,
	) -> Self {
		Self {
			error: None,
			objects: BTreeSet::new(),
			principal,
			session,
			sync,
			values: BTreeMap::new(),
		}
	}

	pub(crate) fn insert(&mut self, target: &mut tg::authorization::Tokens, id: &tg::object::Id) {
		if self.error.is_some() {
			return;
		}
		match self.token(id) {
			Ok(Some(token)) => {
				target.insert_local_authorization(token);
				target.normalize(Some(&id.clone().into()));
			},
			Ok(None) => {},
			Err(error) => self.error = Some(error),
		}
	}

	fn token(&mut self, id: &tg::object::Id) -> tg::Result<Option<tg::authorization::Token>> {
		self.objects.insert(id.clone());
		let entry = match self.values.entry(id.clone()) {
			Entry::Occupied(entry) => return Ok(Some(entry.get().clone())),
			Entry::Vacant(entry) => entry,
		};
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let token = self
			.session
			.server
			.components
			.authorization
			.create_token_with_subject(
				self.session,
				id.clone().into(),
				vec![subtree],
				self.principal.clone(),
				self.sync.clone(),
			)?;
		if let Some(token) = &token {
			entry.insert(token.clone());
		}
		Ok(token)
	}

	pub(crate) async fn finish(self, recipient: &tg::Principal) -> tg::Result<()> {
		if let Some(error) = self.error {
			return Err(error);
		}
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		for object in self.objects {
			let sync = tangram_server_core::authorization::cache::Sync {
				id: self.sync.clone(),
				root: None,
				subject: self.principal.to_subject(),
			};
			self.session
				.cache_permissions_for(recipient, object.into(), vec![subtree], Some(sync), None)
				.await;
		}
		Ok(())
	}
}
