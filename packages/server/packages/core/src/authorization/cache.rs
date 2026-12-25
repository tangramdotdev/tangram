use {
	crate::{Server, Session},
	std::collections::BTreeSet,
	tangram_cache::permission::{Entry, Key},
	tangram_client::prelude::*,
};

pub use tangram_cache::permission::Sync;

pub struct Arg<'a> {
	expires_at: Option<i64>,
	parent: Option<tg::object::Id>,
	permissions: Vec<tg::authorization::Permission>,
	resource: tg::Id,
	sync: Option<Sync>,
	verified_syncs: &'a [crate::verify::Sync],
}

impl<'a> Arg<'a> {
	#[must_use]
	pub fn new(
		resource: impl Into<tg::Id>,
		permissions: impl IntoIterator<Item = tg::authorization::Permission>,
	) -> Self {
		Self {
			expires_at: None,
			parent: None,
			permissions: permissions.into_iter().collect(),
			resource: resource.into(),
			sync: None,
			verified_syncs: &[],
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
			..Self::from_syncs(resource, &output.syncs)
		}
	}

	#[must_use]
	pub fn from_syncs(resource: impl Into<tg::Id>, syncs: &'a [crate::verify::Sync]) -> Self {
		Self {
			verified_syncs: syncs,
			..Self::new(resource, [])
		}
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

	#[must_use]
	pub fn sync(mut self, sync: Sync) -> Self {
		self.sync = Some(sync);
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
		if !config.objects || dependencies.is_empty() {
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
		// Keep syncs so reads can still wait for storage.
		if arg.sync.is_none() {
			arg.permissions.retain(|permission| {
				self.config
					.verification
					.permissions
					.requires_permission(*permission)
			});
			if arg.permissions.is_empty() && arg.verified_syncs.is_empty() {
				return;
			}
		}
		let key = Key {
			principal: principal.clone(),
			resource: arg.resource,
		};
		let end = self.permission_expiration(&key.resource);
		for sync in arg.verified_syncs {
			let entry = Entry {
				expires_at: sync.expires_at.min(end),
				permissions: sync.permissions.iter().collect(),
				sync: Some(sync.to_cache()),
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
				expires_at: arg.expires_at.map_or(end, |time| time.min(end)),
				permissions: arg.permissions,
				sync: arg.sync,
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

	/// Cache an object's syncs for its children, so that the syncs can prove the children's permissions and supply their bytes.
	pub async fn cache_object_child_syncs(
		&self,
		id: &tg::object::Id,
		children: &BTreeSet<tg::object::Id>,
		syncs: &[crate::verify::Sync],
	) {
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		for sync in syncs
			.iter()
			.filter(|sync| sync.permissions.contains(subtree))
		{
			let mut entry = sync.to_cache();
			entry.root.get_or_insert_with(|| id.clone());
			for child in children {
				let arg = Arg::new(child.clone(), [subtree])
					.parent(id)
					.sync(entry.clone())
					.expires_at(sync.expires_at);
				self.cache_permissions(arg).await;
			}
		}
	}

	/// Keep the cached permissions available until the index can answer reads of the finished process or destroyed sandbox.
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
			session
				.server
				.components
				.verify
				.evict_permissions(principal)
				.await;
		});
	}
}
