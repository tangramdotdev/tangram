use {
	futures::{FutureExt as _, future::BoxFuture},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

#[cfg(test)]
mod tests;

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub(crate) async fn authorize_owner(
		session: &Session,
		owner: Option<&tg::Principal>,
	) -> tg::Result<()> {
		let Some(owner) = owner else {
			return Ok(());
		};
		let authorized = match owner.to_id() {
			Some(id) => {
				let permission = tangram_server_grant_common::write_permission_for_resource(&id)?;
				session
					.verify(
						tangram_server_core::verify::Arg::new(tg::Selector::Id(id))
							.required(permission),
					)
					.await?
					.permissions
					.contains(permission)
			},
			None => matches!(session.context.principal, tg::Principal::Root),
		};
		if !authorized {
			return Err(tg::error!(unauthorized, "unauthorized"));
		}
		Ok(())
	}

	pub(crate) fn update_process_child_location(
		child: &mut tg::process::data::Child,
		location: &tg::Location,
	) {
		// Preserve the child's region when translating the parent's location.
		let child_location = match (&child.location, location) {
			(Some(tg::Location::Local(local)), tg::Location::Local(parent)) => {
				tg::Location::Local(tg::location::Local {
					region: local.region.clone().or_else(|| parent.region.clone()),
				})
			},
			(Some(tg::Location::Local(local)), tg::Location::Remote(remote)) => {
				tg::Location::Remote(tg::location::Remote {
					name: remote.name.clone(),
					region: local.region.clone().or_else(|| remote.region.clone()),
				})
			},
			(Some(child_location), _) => child_location.clone(),
			(None, _) => return,
		};

		child.location = Some(child_location);
	}

	pub(crate) async fn create_captures(
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<tg::node::Arg>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures> {
		// Delegate between distinct processes so the index checks the parent's child list in the same transaction.
		if let tg::Principal::Process(source) = &principal
			&& resource.kind() == tg::id::Kind::Process
			&& resource != source.clone().into()
		{
			let roots = roots
				.into_iter()
				.map(|root| {
					let permissions =
						tangram_server_authorization_common::capturable_permissions(&root.node)?
							.empty_like();
					Ok((root, permissions))
				})
				.collect::<tg::Result<Vec<_>>>()?;
			return Self::create_captures_with_permissions(
				session, resource, version, roots, principal, created_at,
			);
		}

		// Check direct permissions and hinted paths as the source principal before scheduling background capture.
		let mut args = Vec::with_capacity(roots.len());
		for root in &roots {
			let requested =
				tangram_server_authorization_common::capturable_permissions(&root.node)?;
			args.push((
				principal.to_subject(),
				tangram_server_core::verify::Arg::new(root.clone())
					.required(requested)
					.search(false)
					.resolve_principals(false)
					.resolve_syncs(false),
			));
		}

		let outputs = session
			.server
			.verify_batch(session.context.origin, args)
			.await?;
		let roots = std::iter::zip(roots, outputs).map(|(root, output)| (root, output.permissions));

		Self::create_captures_with_permissions(
			session, resource, version, roots, principal, created_at,
		)
	}

	pub(crate) fn create_captures_with_permissions(
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: impl IntoIterator<Item = (tg::node::Arg, tg::authorization::permission::Set)>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures> {
		let subject = match resource.kind() {
			tg::id::Kind::Process if version.is_none() => {
				let process = tg::process::Id::try_from(resource.clone())?;
				tg::authorization::Subject::Process(process)
			},
			tg::id::Kind::Tag if version.is_some() => {
				let tag = tg::tag::Id::try_from(resource.clone())?;
				tg::authorization::Subject::Tag(tag)
			},
			_ => return Err(tg::error!("invalid capture resource or version")),
		};
		let mut captures = tangram_index::capture::Captures::default();
		let mut pending = Vec::new();
		for (mut resource, mut proven) in roots {
			let requested =
				tangram_server_authorization_common::capturable_permissions(&resource.node)?;
			let accepted = proven;
			for permission in requested.iter() {
				if accepted.iter().any(|proof| proof.implies(permission)) {
					proven.insert(permission.into());
				}
			}
			if principal.is_root() {
				proven = requested;
			}
			if !proven.is_empty() {
				let arg = tangram_index::permission::put::Arg {
					created_at,
					permissions: proven,
					resource: resource.node.clone(),
					source: tangram_index::permission::Source::Direct { expires_at: None },
					subject: subject.clone(),
					time_to_touch: None,
					version: version.clone(),
				};
				captures.permissions.push(arg);
			}
			if proven.contains(requested) {
				continue;
			}

			// Delegate only roots that still need capture.
			let time_to_live = i64::try_from(
				session
					.server
					.config
					.indexer
					.capture
					.delegation_time_to_live
					.as_secs(),
			)
			.map_err(|error| tg::error!(!error, "failed to convert the delegation ttl"))?;
			let expires_at = created_at
				.checked_add(time_to_live)
				.ok_or_else(|| tg::error!("the delegation expiration overflowed"))?;
			let source = match &principal {
				tg::Principal::Anonymous => tg::authorization::Subject::Public,
				source => source.try_to_subject()?,
			};
			if source != subject {
				let arg = tangram_index::delegation::put::Arg {
					expires_at,
					resource: resource.node.clone(),
					source,
					subject: subject.clone(),
					version: version.clone(),
				};
				captures.delegations.push(arg);
			}
			// Discard paths that verification would ignore before persisting the entry.
			if resource.ancestors.len()
				> session
					.server
					.config
					.verification
					.permissions
					.max_ancestor_hints
			{
				resource.ancestors.clear();
			}
			pending.push(resource);
		}
		if session.server.config.indexer.capture.enabled {
			captures.enqueues = enqueue_capture_args(
				principal,
				resource,
				version,
				pending,
				session.server.config.indexer.capture.enqueue_batch_size,
			)?;
		}

		Ok(captures)
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::authorization::Component for Component {
	fn create_captures<'a>(
		&'a self,
		session: &'a Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<tg::node::Arg>,
		principal: tg::Principal,
		created_at: i64,
	) -> BoxFuture<'a, tg::Result<tangram_index::capture::Captures>> {
		Self::create_captures(session, resource, version, roots, principal, created_at).boxed()
	}

	fn create_captures_with_permissions(
		&self,
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<(tg::node::Arg, tg::authorization::permission::Set)>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures> {
		Self::create_captures_with_permissions(
			session, resource, version, roots, principal, created_at,
		)
	}

	fn authorize_owner<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		owner: Option<&'a tg::Principal>,
	) -> BoxFuture<'a, tg::Result<()>> {
		Self::authorize_owner(session, owner).boxed()
	}

	fn update_process_child_location<'a>(
		&'a self,
		child: &'a mut tg::process::data::Child,
		location: &'a tg::Location,
	) {
		Self::update_process_child_location(child, location);
	}
}

/// Bound each queue value by both root count and serialized size, including ancestor hints.
fn enqueue_capture_args(
	principal: tg::Principal,
	resource: tg::Id,
	version: Option<String>,
	roots: Vec<tg::node::Arg>,
	batch_size: usize,
) -> tg::Result<Vec<tangram_index::capture::enqueue::Arg>> {
	const MAX_BYTES: usize = 100_000;
	let mut batch = tangram_index::capture::enqueue::Arg {
		id: uuid::Uuid::now_v7().as_bytes().to_vec(),
		principal,
		resource,
		version,
		roots: Vec::new(),
	};
	let mut args = Vec::new();
	if roots.is_empty() {
		return Ok(args);
	}

	let mut bytes = tangram_serialize::to_vec(&batch)
		.map_err(|error| tg::error!(!error, "failed to encode a capture entry"))?;
	// Reserve space for the growing length prefix of the roots vector.
	let header = bytes.len() + 10;
	let mut size = header;
	for root in roots {
		bytes.clear();
		tangram_serialize::to_writer(&mut bytes, &root)
			.map_err(|error| tg::error!(!error, "failed to encode a capture root"))?;
		if header + bytes.len() > MAX_BYTES {
			return Err(tg::error!(
				"a capture root exceeds the queue value size limit"
			));
		}
		if batch.roots.len() >= batch_size || size + bytes.len() > MAX_BYTES {
			let roots = std::mem::take(&mut batch.roots);
			args.push(tangram_index::capture::enqueue::Arg {
				roots,
				..batch.clone()
			});
			batch.id = uuid::Uuid::now_v7().as_bytes().to_vec();
			size = header;
		}
		size += bytes.len();
		batch.roots.push(root);
	}
	args.push(batch);
	Ok(args)
}
