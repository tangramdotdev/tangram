use {
	crate::{Session, verify},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
};

/// Walk readable paths, optionally restricted to producers on one remote.
pub struct Paths<'a> {
	candidates: tangram_index::ancestors::Paths,
	id: tg::Id,
	remote: Option<Remote<'a>>,
	session: &'a Session,
}

struct Remote<'a> {
	current_sync: Option<tg::sync::Key>,
	name: &'a str,
	principal: tg::Principal,
	remaining: usize,
	skip: Vec<tg::Id>,
}

impl<'a> Paths<'a> {
	pub async fn new(
		session: &'a Session,
		id: &tg::Id,
		after: &[tg::Id],
		until: Option<tg::id::Kind>,
	) -> tg::Result<Self> {
		let max_visits = session
			.server
			.config
			.verification
			.permissions
			.max_ancestor_visits;
		let candidates = tangram_index::ancestors::Paths::new(id, after, until, max_visits)?;
		let paths = Self {
			candidates,
			id: id.clone(),
			remote: None,
			session,
		};

		// Resume only from a path that the caller can read.
		if !after.is_empty()
			&& (!tangram_index::ancestors::contains_path(&session.server.index, id, after).await?
				|| !paths.can_read(after).await?)
		{
			return Err(tg::error!(argument, "invalid ancestor path"));
		}

		Ok(paths)
	}

	pub async fn try_for_remote(
		session: &'a Session,
		id: &tg::object::Id,
		remote: &'a str,
		skip: Vec<tg::Id>,
		current_sync: Option<&tg::sync::Key>,
	) -> tg::Result<Option<Self>> {
		let config = &session.server.config.verification.permissions;
		if config.max_ancestor_retries == 0 || config.max_ancestor_hints == 0 {
			return Ok(None);
		}
		let Some(principal) = session
			.server
			.components
			.remote
			.try_resolve_remote_context_principal(session, &session.context.principal)
			.await?
		else {
			return Ok(None);
		};
		let id = id.clone().into();
		let mut paths = Self::new(session, &id, &[], Some(tg::id::Kind::Process)).await?;
		paths.candidates = paths.candidates.max_depth(config.max_ancestor_hints);
		paths.remote = Some(Remote {
			current_sync: current_sync.cloned(),
			name: remote,
			principal,
			remaining: config.max_ancestor_retries,
			skip,
		});

		Ok(Some(paths))
	}

	pub async fn try_next(&mut self) -> tg::Result<Option<Vec<tg::Id>>> {
		if self
			.remote
			.as_ref()
			.is_some_and(|remote| remote.remaining == 0)
		{
			return Ok(None);
		}
		let server = &self.session.server;
		while let Some(path) = self.candidates.try_next(&server.index).await? {
			// Eliminate ineligible producers before verifying the path.
			if let Some(remote) = &self.remote {
				if path == remote.skip {
					continue;
				}
				let process = tg::process::Id::try_from(path[0].clone())?;
				let Some(record) = server.index.try_get_process(&process).await? else {
					continue;
				};
				let Some(tg::Location::Remote(origin)) = record.location else {
					continue;
				};
				if origin.name != remote.name {
					continue;
				}
			}

			if !self.can_read(&path).await? {
				continue;
			}
			if let Some(remote) = &mut self.remote {
				remote.remaining -= 1;
			}

			return Ok(Some(path));
		}

		Ok(None)
	}

	/// A filtered walk can fill its visit budget before finding a match.
	pub async fn into_cursor(mut self, last: Option<&[tg::Id]>) -> tg::Result<Option<Vec<tg::Id>>> {
		let Some(cursor) = std::mem::take(&mut self.candidates).into_cursor() else {
			return Ok(None);
		};
		if last == Some(&cursor) || self.can_read(&cursor).await? {
			return Ok(Some(cursor));
		}
		let Some(path) = last else {
			return Err(tg::error!(
				"reached the ancestor search limit without a readable cursor"
			));
		};
		Ok(Some(path.to_vec()))
	}

	/// A shared object does not make its other parents visible to the caller.
	async fn can_read(&self, path: &[tg::Id]) -> tg::Result<bool> {
		let session = self.session;

		// A process or sandbox uses its owner's remote.
		let principal = self
			.remote
			.as_ref()
			.map_or(&session.context.principal, |remote| &remote.principal);
		if principal.is_root() {
			return Ok(true);
		}

		// Verify every node and the target in one batch.
		let subject = principal.to_subject();
		let current_sync = self
			.remote
			.as_ref()
			.and_then(|remote| remote.current_sync.as_ref());
		let limit = session
			.server
			.config
			.verification
			.permissions
			.max_ancestor_hints;
		let mut args = Vec::with_capacity(path.len() + 1);
		for (i, node) in path.iter().chain([&self.id]).enumerate() {
			let arg = if node.kind().is_object() {
				verify::Arg::object_read(node.clone())
			} else if node.kind() == tg::id::Kind::Runner {
				return Ok(false);
			} else {
				let permission = tangram_server_grant_common::read_permission_for_resource(node)?;
				verify::Arg::new(node.clone()).required(permission)
			};
			let arg = if i <= limit {
				arg.ancestors(path[..i].to_vec())
			} else {
				arg
			};

			// Do not wait on the sync that needs this path to finish the transfer.
			args.push((subject.clone(), arg.current_sync(current_sync)));
		}
		let results = session
			.server
			.components
			.verify
			.verify_batch(session, args)
			.await?;
		Ok(results
			.iter()
			.all(|result| result.outcome == tangram_index::verify::Outcome::Satisfied))
	}
}
