use {
	crate::{Server, Session},
	tangram_cache::permission::{Entry, Key},
	tangram_client::prelude::*,
};

pub use tangram_cache::permission::Sync;

impl Server {
	#[must_use]
	pub fn permission_expiration(&self, resource: &tg::Id) -> i64 {
		let config = &self.config.authorization.cache;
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
}

impl Session {
	pub async fn cache_sync_permissions_for(
		&self,
		principal: &tg::Principal,
		resource: tg::Id,
		syncs: &[crate::verify::Sync],
	) {
		for sync in syncs {
			self.cache_permissions_for(
				principal,
				resource.clone(),
				sync.permissions.iter().collect(),
				Some(sync.to_cache()),
				Some(sync.expires_at),
			)
			.await;
		}
	}

	pub async fn cache_permissions(
		&self,
		resource: tg::Id,
		permissions: Vec<tg::authorization::Permission>,
		sync: Option<Sync>,
		expires_at: Option<i64>,
	) {
		self.cache_permissions_for(
			&self.context.principal,
			resource,
			permissions,
			sync,
			expires_at,
		)
		.await;
	}

	pub async fn cache_permissions_for(
		&self,
		principal: &tg::Principal,
		resource: tg::Id,
		permissions: Vec<tg::authorization::Permission>,
		sync: Option<Sync>,
		expires_at: Option<i64>,
	) {
		let key = Key {
			principal: principal.clone(),
			resource,
		};
		let end = self.server.permission_expiration(&key.resource);
		let entry = Entry {
			expires_at: expires_at.map_or(end, |expires_at| end.min(expires_at)),
			permissions,
			sync,
		};
		self.server
			.components
			.verify
			.cache_permissions(key, entry, self.server.clock.unix_timestamp())
			.await;
	}
}
