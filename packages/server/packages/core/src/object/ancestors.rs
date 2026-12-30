use {
	crate::{Session, verify},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
};

/// Process paths eligible to be sent to the remote after an object miss.
pub struct Paths<'a> {
	candidates: tangram_index::ancestors::Paths,
	principal: tg::Principal,
	remaining: usize,
	remote: &'a str,
	session: &'a Session,
	skip: Vec<tg::Id>,
}

impl<'a> Paths<'a> {
	pub async fn try_new(
		session: &'a Session,
		id: &tg::object::Id,
		remote: &'a str,
		skip: Vec<tg::Id>,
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
		let candidates = tangram_index::ancestors::Paths::new(
			&id.clone().into(),
			&[],
			Some(tg::id::Kind::Process),
			config.max_ancestor_visits,
		)?
		.max_depth(config.max_ancestor_hints);
		let paths = Self {
			candidates,
			principal,
			remaining: config.max_ancestor_retries,
			remote,
			session,
			skip,
		};

		Ok(Some(paths))
	}

	pub async fn try_next(&mut self) -> tg::Result<Option<Vec<tg::Id>>> {
		if self.remaining == 0 {
			return Ok(None);
		}
		let server = &self.session.server;
		while let Some(path) = self.candidates.try_next(&server.index).await? {
			if path == self.skip {
				continue;
			}
			let process = tg::process::Id::try_from(path[0].clone())?;
			let Some(record) = server.index.try_get_process(&process).await? else {
				continue;
			};
			let Some(tg::Location::Remote(origin)) = record.location else {
				continue;
			};
			if origin.name != self.remote {
				continue;
			}

			// The same remote name can refer to different servers for different principals.
			if !self.principal.is_root() {
				let permission = tg::authorization::Permission::Process(
					tg::authorization::permission::process::Permission::Node,
				);
				let arg = verify::Arg::new(process).required(permission);
				let proof = server
					.verify(
						self.session.context.origin,
						self.principal.to_subject(),
						arg,
					)
					.await?;
				if !proof.permissions.contains(permission) {
					continue;
				}
			}

			self.remaining -= 1;
			return Ok(Some(path));
		}

		Ok(None)
	}
}
