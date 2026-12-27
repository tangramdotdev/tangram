use {
	crate::{Server, Session, authorization::Outcome},
	num::ToPrimitive as _,
	std::collections::BTreeSet,
	tangram_cache::permission::{Entry, Key},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tg::process::data::CommandExt as _,
};

pub use tangram_cache::permission::Condition;

/// The number of children or objects to read from the index at once when a finished process's permissions are indexed.
const BATCH_SIZE: usize = 1024;

pub struct Arg<'a> {
	condition: Option<Condition>,
	expires_at: Option<i64>,
	parent: Option<tg::object::Id>,
	permissions: Vec<tg::authorization::Permission>,
	resource: tg::Id,
	verified_conditions: &'a [crate::verify::Condition],
}

impl<'a> Arg<'a> {
	#[must_use]
	pub fn new(
		resource: impl Into<tg::Id>,
		permissions: impl IntoIterator<Item = tg::authorization::Permission>,
	) -> Self {
		Self {
			condition: None,
			expires_at: None,
			parent: None,
			permissions: permissions.into_iter().collect(),
			resource: resource.into(),
			verified_conditions: &[],
		}
	}

	#[must_use]
	pub fn from_verification(
		resource: impl Into<tg::Id>,
		output: &'a crate::verify::Output,
	) -> Self {
		Self {
			expires_at: output.expires_at,
			permissions: output.permissions.iter().collect(),
			..Self::from_conditions(resource, &output.conditions)
		}
	}

	#[must_use]
	pub fn from_conditions(
		resource: impl Into<tg::Id>,
		conditions: &'a [crate::verify::Condition],
	) -> Self {
		Self {
			verified_conditions: conditions,
			..Self::new(resource, [])
		}
	}

	#[must_use]
	pub fn condition(mut self, condition: Condition) -> Self {
		self.condition = Some(condition);
		self
	}

	#[must_use]
	pub fn expires_at(mut self, expires_at: impl Into<Option<i64>>) -> Self {
		self.expires_at = expires_at.into();
		self
	}

	#[must_use]
	pub fn parent(mut self, parent: &tg::object::Id) -> Self {
		self.parent = Some(parent.clone());
		self
	}
}

impl Server {
	#[must_use]
	pub fn permission_expiration(&self, resource: &tg::Id) -> i64 {
		let config = &self.config.verification.permissions.cache;
		let time_to_live = match resource.kind() {
			tg::id::Kind::Group
			| tg::id::Kind::Organization
			| tg::id::Kind::Secret
			| tg::id::Kind::Tag
			| tg::id::Kind::User => config.named_time_to_live,
			_ => config.time_to_live,
		};
		self.clock
			.unix_timestamp()
			.saturating_add_unsigned(time_to_live.as_secs())
	}

	// Checkouts require a local cache, so their dependency permissions can be cached synchronously.
	pub fn cache_dependency_permissions(
		&self,
		principal: &tg::Principal,
		dependencies: &[tg::artifact::Id],
		expires_at: Option<i64>,
	) {
		let config = &self.config.verification.permissions;
		if !config.unnamed || dependencies.is_empty() {
			return;
		}
		let now = self.clock.unix_timestamp();
		let end = now.saturating_add_unsigned(config.cache.time_to_live.as_secs());
		let expires_at = expires_at.map_or(end, |time| time.min(end));
		self.components.verify.cache_dependency_permissions(
			principal,
			dependencies,
			expires_at,
			now,
		);
	}

	pub async fn cache_permissions(&self, principal: &tg::Principal, mut arg: Arg<'_>) {
		// Keep conditions so reads can still wait for storage.
		if arg.condition.is_none() {
			arg.permissions.retain(|permission| {
				self.config
					.verification
					.permissions
					.requires_permission(*permission)
			});
			if arg.permissions.is_empty() && arg.verified_conditions.is_empty() {
				return;
			}
		}
		let key = Key {
			principal: principal.clone(),
			resource: arg.resource,
		};
		let end = self.permission_expiration(&key.resource);
		for condition in arg.verified_conditions {
			let entry = Entry {
				condition: Some(condition.to_cache()),
				expires_at: condition.expires_at.min(end),
				permissions: condition.permissions.iter().collect(),
			};
			self.components
				.verify
				.cache_permissions(
					key.clone(),
					entry,
					arg.parent.clone(),
					self.clock.unix_timestamp(),
				)
				.await;
		}
		if !arg.permissions.is_empty() {
			let entry = Entry {
				condition: arg.condition,
				expires_at: arg.expires_at.map_or(end, |time| time.min(end)),
				permissions: arg.permissions,
			};
			self.components
				.verify
				.cache_permissions(key, entry, arg.parent, self.clock.unix_timestamp())
				.await;
		}
	}
}

impl Session {
	pub async fn cache_permissions(&self, arg: Arg<'_>) {
		self.server
			.cache_permissions(&self.context.principal, arg)
			.await;
	}

	/// Cache an object's conditions for its children, so that the subjects' permissions can prove the children's permissions and the syncs can supply their bytes.
	pub async fn cache_object_child_conditions(
		&self,
		id: &tg::object::Id,
		children: &BTreeSet<tg::object::Id>,
		conditions: &[crate::verify::Condition],
	) {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		for condition in conditions
			.iter()
			.filter(|condition| condition.permissions.contains(subtree))
		{
			let mut entry = condition.to_cache();
			entry.root.get_or_insert_with(|| id.clone());
			for child in children {
				let arg = Arg::new(child.clone(), [subtree])
					.parent(id)
					.condition(entry.clone())
					.expires_at(condition.expires_at);
				self.cache_permissions(arg).await;
			}
		}
	}

	/// Keep the cached permissions available until the index can answer reads of the finished process or destroyed sandbox, including reads by the processes that received objects from the process.
	pub fn schedule_permission_eviction(&self, principal: tg::Principal) {
		let session = self.clone();
		tokio::spawn(async move {
			let updates = [
				tg::index::Update::Permission,
				tg::index::Update::StorageAndMetadata,
			]
			.into();
			if let Err(error) = session.wait_for_index(false, updates).await {
				tracing::warn!(%principal, error = %error.trace(), "failed to await indexing before evicting permissions");
				return;
			}

			// Leave the permissions to expire if the index cannot answer for every object that the process gave to another process.
			if let tg::Principal::Process(process) = &principal {
				match session.index_given_object_permissions(process).await {
					Ok(true) => (),
					Ok(false) => {
						tracing::debug!(%principal, "keeping the permissions of a process that gave an unproven object");
						crate::checkpoint!(session.server, "permission.evict.skipped", process = %process).await;
						return;
					},
					Err(error) => {
						tracing::warn!(%principal, error = %error.trace(), "failed to index the permissions on the given objects");
						return;
					},
				}
			}

			session
				.server
				.components
				.verify
				.evict_permissions(principal.clone())
				.await;
			crate::checkpoint!(session.server, "permission.evict.finished", principal = %principal)
				.await;
		});
	}

	/// Index a finished process's subtree permissions on the objects of its outcome and of its children's commands, and return whether every one was proven.
	async fn index_given_object_permissions(&self, id: &tg::process::Id) -> tg::Result<bool> {
		// Collect the objects of the outcome.
		let Some((_, Some(data))) = self.server.index.try_get_process_with_data(id).await? else {
			return Ok(false);
		};
		if !data.status.is_finished() {
			return Ok(false);
		}
		let mut objects = BTreeSet::new();
		match &data.error {
			Some(tg::Either::Left(error)) => error.children(&mut objects),
			Some(tg::Either::Right(error)) => {
				objects.insert(error.clone().into());
			},
			None => (),
		}
		objects.extend(data.log.clone().map(Into::into));
		if let Some(output) = &data.output {
			output.children(&mut objects);
		}

		// Collect the objects of the children's commands.
		let mut position = 0;
		loop {
			let children = self
				.server
				.index
				.try_get_process_children(
					id,
					std::io::SeekFrom::Start(position),
					BATCH_SIZE.to_u64().unwrap(),
				)
				.await?
				.unwrap_or_default();
			if children.is_empty() {
				break;
			}
			position += children.len().to_u64().unwrap();
			let ids = children
				.into_iter()
				.map(|child| child.process.node)
				.collect::<Vec<_>>();
			let outputs = self.server.index.try_get_processes_with_data(&ids).await?;
			for (_, data) in outputs.into_iter().flatten() {
				objects.extend(data.into_iter().flat_map(|data| data.command.objects()));
			}
		}

		// Skip the objects on which the index already records the permissions.
		let subject = tg::authorization::Subject::Process(id.clone());
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let args = objects
			.iter()
			.map(|object| tangram_index::permission::get::Arg {
				resource: object.clone().into(),
				subject: subject.clone(),
			})
			.collect::<Vec<_>>();
		let mut unindexed = BTreeSet::new();
		let mut objects = objects.into_iter();
		for args in args.chunks(BATCH_SIZE) {
			let outputs = self.server.index.get_permissions(args).await?;
			for (object, output) in std::iter::zip(objects.by_ref().take(args.len()), outputs) {
				if output.expires_at.is_some() || !output.permissions.contains(&subtree) {
					unindexed.insert(object);
				}
			}
		}
		let objects = unindexed;

		// Prove the permissions, leaving the index unchanged unless every one is proven.
		let args = objects
			.iter()
			.map(|object| {
				let arg = crate::verify::Arg::new(object.clone())
					.required(subtree)
					.searches(crate::config::PermissionSearchPhases::subtree());
				(subject.clone(), arg)
			})
			.collect::<Vec<_>>();
		for args in args.chunks(BATCH_SIZE) {
			let outputs = self
				.server
				.verify_batch(self.server.context.origin, args.iter().cloned())
				.await?;
			if outputs
				.iter()
				.any(|output| output.outcome != Outcome::Satisfied)
			{
				return Ok(false);
			}
		}

		// Index the permissions.
		let created_at = self.server.clock.unix_timestamp();
		let args = objects
			.into_iter()
			.map(|object| tangram_index::permission::put::Arg {
				created_at,
				permissions: tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::SUBTREE,
				),
				resource: object.into(),
				source: tangram_index::permission::Source::Direct { expires_at: None },
				subject: subject.clone(),
				time_to_touch: None,
				version: None,
			})
			.collect::<Vec<_>>();
		for args in args.chunks(BATCH_SIZE) {
			self.server.index.put_permissions(args).await?;
		}

		Ok(true)
	}
}
