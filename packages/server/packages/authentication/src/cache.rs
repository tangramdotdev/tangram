use {
	crate::Component,
	futures::StreamExt as _,
	std::{
		collections::BTreeSet,
		sync::atomic::{AtomicBool, Ordering},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_messenger::{Messenger as _, payload::Json},
	tangram_server_core::{
		Server,
		authentication::{
			Entry,
			cache::{Hash, Invalidation},
		},
		config,
	},
};

#[cfg(test)]
mod tests;

pub struct Cache {
	entries: Option<moka::future::Cache<Hash, Entry>>,
	ready: AtomicBool,
}

impl Component {
	pub async fn invalidate_user_authentication(&self, server: &Server, users: &[tg::user::Id]) {
		for user in users {
			self.invalidate_authentication(
				server,
				Invalidation::Principal(tg::Principal::User(user.clone())),
			)
			.await;
		}
	}

	pub async fn invalidate_authentication(&self, server: &Server, invalidation: Invalidation) {
		if let Err(error) = self.cache.invalidate(invalidation.clone()).await {
			tracing::error!(error = %error.trace(), "failed to invalidate the local authentication cache");
			self.cache.set_ready(false);
		}

		// Publish once per region, falling back to the current region if none are configured.
		let regions = server
			.config
			.regions
			.entries
			.as_ref()
			.map_or_default(|regions| {
				regions
					.iter()
					.map(|region| region.name.clone())
					.collect::<BTreeSet<_>>()
			});
		let publish = |region: Option<String>| {
			let messenger = server.messenger.clone();
			let payload = Json(invalidation.clone());
			tokio::spawn(async move {
				let subject = "authentication.invalidate".into();
				let publish = async {
					match &region {
						Some(region) => {
							messenger
								.publish_to_region(Some(region), subject, payload)
								.await
						},
						None => messenger.publish(subject, payload).await,
					}
				};
				match tokio::time::timeout(Duration::from_secs(1), publish).await {
					Ok(Ok(())) => (),
					Ok(Err(error)) => {
						tracing::warn!(?region, %error, "failed to publish an authentication invalidation");
					},
					Err(_) => tracing::warn!(
						?region,
						"timed out publishing an authentication invalidation"
					),
				}
			});
		};
		if regions.is_empty() {
			publish(None);
		}
		for region in regions {
			publish(Some(region));
		}
	}

	pub(crate) async fn authentication_cache_task(
		&self,
		server: &Server,
		mut events: tokio::sync::broadcast::Receiver<()>,
		started: tokio::sync::oneshot::Sender<()>,
	) {
		let mut started = Some(started);
		loop {
			self.cache.set_ready(false);
			if !server.messenger.connected() {
				if let Some(started) = started.take() {
					let _ = started.send(());
				}
				if events.recv().await.is_err_and(|error| {
					matches!(error, tokio::sync::broadcast::error::RecvError::Closed)
				}) {
					return;
				}
				continue;
			}
			while events.try_recv().is_ok() {}
			let result = tokio::time::timeout(
				Duration::from_secs(1),
				server
					.messenger
					.subscribe::<Json<Invalidation>>("authentication.invalidate".into()),
			)
			.await;
			let messages = match result {
				Ok(Ok(messages)) => messages,
				Ok(Err(error)) => {
					let error = tg::error!(
						!error,
						"failed to subscribe to authentication invalidations"
					);
					tracing::error!(error = %error.trace(), "failed to subscribe to authentication invalidations");
					if let Some(started) = started.take() {
						let _ = started.send(());
					}
					server.clock.sleep(Duration::from_secs(1)).await;
					continue;
				},
				Err(_) => {
					if let Some(started) = started.take() {
						let _ = started.send(());
					}
					continue;
				},
			};
			let mut messages = std::pin::pin!(messages);
			// Reestablish the subscription if the connection changed while subscribing.
			if !server.messenger.connected()
				|| !matches!(
					events.try_recv(),
					Err(tokio::sync::broadcast::error::TryRecvError::Empty)
				) {
				continue;
			}
			self.cache.set_ready(true);
			if let Some(started) = started.take() {
				let _ = started.send(());
			}
			tangram_server_core::checkpoint!(server, "authentication.cache.ready").await;
			loop {
				tokio::select! {
					_ = events.recv() => break,
					message = messages.next() => {
						let invalidation = match message {
							Some(Ok(message)) => message.payload.0,
							Some(Err(error)) => {
								tracing::error!(%error, "failed to receive an authentication invalidation");
								break;
							},
							None => break,
						};
						let (kind, id) = match &invalidation {
							Invalidation::Principal(principal) => ("principal", principal.to_string()),
							Invalidation::Token(hash) => ("token", hash.clone()),
						};
						if let Err(error) = self.cache.invalidate(invalidation).await {
							tracing::error!(error = %error.trace(), "failed to invalidate an authentication entry");
							break;
						}
						tangram_server_core::checkpoint!(server, "authentication.cache.invalidated", id = %id, kind = %kind).await;
					},
				}
			}
			self.cache.set_ready(false);
			server.clock.sleep(Duration::from_secs(1)).await;
		}
	}
}

impl Cache {
	#[must_use]
	pub fn new(config: &config::AuthenticationCache) -> Self {
		let entries = (config.capacity != 0).then(|| {
			moka::future::Cache::builder()
				.max_capacity(config.capacity)
				.time_to_live(config.time_to_live)
				.support_invalidation_closures()
				.build()
		});
		Self {
			entries,
			ready: AtomicBool::new(false),
		}
	}

	pub async fn get(&self, hash: &Hash) -> Option<Entry> {
		if !self.ready.load(Ordering::Acquire) {
			return None;
		}
		self.entries.as_ref()?.get(hash).await
	}

	pub async fn insert(&self, hash: Hash, entry: Entry) {
		if !self.ready.load(Ordering::Acquire)
			|| matches!(entry.principal, tg::Principal::User(_))
				&& entry.billing_ready != Some(true)
		{
			return;
		}
		if let Some(entries) = &self.entries {
			entries.insert(hash, entry).await;
		}
	}

	pub async fn invalidate(&self, invalidation: Invalidation) -> tg::Result<()> {
		let Some(entries) = &self.entries else {
			return Ok(());
		};
		match invalidation {
			Invalidation::Principal(principal) => {
				entries
					.invalidate_entries_if(move |_, entry| entry.principal == principal)
					.map_err(|error| {
						tg::error!(
							!error,
							"failed to invalidate the principal's authentication entries"
						)
					})?;
			},
			Invalidation::Token(hash) => entries.invalidate(&hash).await,
		}
		Ok(())
	}

	pub fn set_ready(&self, ready: bool) {
		self.ready.store(false, Ordering::Release);
		if let Some(entries) = &self.entries {
			entries.invalidate_all();
		}
		self.ready.store(ready, Ordering::Release);
	}
}
