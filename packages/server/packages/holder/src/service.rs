use {
	dashmap::DashMap,
	std::{
		collections::HashMap,
		fmt::Display,
		hash::Hash,
		sync::{Arc, Mutex, Weak},
	},
	tangram_client::prelude::*,
	tangram_messenger::{Payload, service::Ignore},
	tangram_server_core::{messenger::Messenger, sandbox::Holder},
	tangram_server_service::{self as service, Options, Reply},
};

/// The holder subscriptions served here. A runner and a scheduler can both
/// subscribe to the same key. Only the one handling the operation accepts it.
pub struct Service<K, Req, Res> {
	client: service::Client<K, Req, Res, Messenger>,
	local: Arc<DashMap<(K, Holder), Weak<Endpoint<Req, Res>>>>,
	messenger: Messenger,
	subject: &'static str,
	options: Options,
}

struct Endpoint<Req, Res> {
	server: service::Server<Req, Res>,
	// Only hold the ability to reply. Delivery owns the response after send.
	pending: Mutex<HashMap<String, Reply<Res>>>,
}

pub struct Registration<K: Eq + Hash, Req: Payload, Res: Payload> {
	key: (K, Holder),
	local: Arc<DashMap<(K, Holder), Weak<Endpoint<Req, Res>>>>,
	endpoint: Arc<Endpoint<Req, Res>>,
}

impl<K: Clone + Display + Eq + Hash, Req: Payload, Res: Payload> Service<K, Req, Res> {
	pub fn new(messenger: &Messenger, subject: &'static str, options: Options) -> tg::Result<Self> {
		let client = service::Client::new(
			messenger.clone(),
			subject,
			options.clone(),
			Arc::new(Ignore),
		)
		.map_err(|source| tg::error!(!source, "failed to create the holder client"))?;
		Ok(Self {
			client,
			local: Arc::new(DashMap::default()),
			messenger: messenger.clone(),
			subject,
			options,
		})
	}

	pub async fn serve(&self, key: &K, holder: Holder) -> tg::Result<Registration<K, Req, Res>> {
		let server = service::Server::start(
			&self.messenger,
			self.subject,
			key,
			self.options.clone(),
			Arc::new(Ignore),
		);
		server
			.ready()
			.await
			.map_err(|source| tg::error!(!source, "failed to subscribe to the holder requests"))?;
		let endpoint = Arc::new(Endpoint {
			server,
			pending: Mutex::default(),
		});
		let key = (key.clone(), holder);
		self.local.insert(key.clone(), Arc::downgrade(&endpoint));
		Ok(Registration {
			key,
			local: self.local.clone(),
			endpoint,
		})
	}

	fn local(&self, key: &K, holder: Holder) -> Option<Arc<Endpoint<Req, Res>>> {
		self.local.get(&(key.clone(), holder))?.upgrade()
	}

	pub async fn request(
		&self,
		key: &K,
		request: Arc<Req>,
		options: Option<service::RequestOptions<'_>>,
	) -> Result<Res, service::Error> {
		let local = self
			.local(key, Holder::Runner)
			.or_else(|| self.local(key, Holder::Scheduler));
		self.client
			.request_shared(
				key,
				local.as_ref().map(|endpoint| &endpoint.server),
				request,
				None,
				options,
			)
			.await
	}

	pub fn acknowledge(&self, key: &K, holder: Holder, id: &str) {
		if let Some(endpoint) = self.local(key, holder)
			&& let Some(reply) = endpoint.pending.lock().unwrap().get(id)
		{
			let _ = reply.acknowledge();
		}
	}

	pub fn take(&self, key: &K, holder: Holder, id: &str) -> Option<Reply<Res>> {
		self.local(key, holder)?.pending.lock().unwrap().remove(id)
	}
}

impl<K: Eq + Hash, Req: Payload, Res: Payload> Registration<K, Req, Res> {
	pub fn take(&self, id: &str) -> Option<Reply<Res>> {
		self.endpoint.pending.lock().unwrap().remove(id)
	}
	pub async fn next(&self) -> Option<(Arc<Req>, Reply<Res>)> {
		loop {
			let cleanup = !self.endpoint.pending.lock().unwrap().is_empty();
			tokio::select! {
				incoming = self.endpoint.server.next() => return incoming,
				() = tokio::time::sleep(std::time::Duration::from_secs(1)), if cleanup => {
					self.endpoint.pending.lock().unwrap().retain(|_, reply| !reply.is_cancelled());
				},
			}
		}
	}

	/// Match the holder's asynchronous response to its caller, even if a
	/// previous caller stopped waiting for this logical operation.
	pub fn insert(&self, id: String, reply: Reply<Res>) -> bool {
		let mut pending = self.endpoint.pending.lock().unwrap();
		if pending.get(&id).is_some_and(|reply| !reply.is_cancelled()) {
			return false;
		}
		pending.insert(id, reply);
		true
	}
}

impl<K: Eq + Hash, Req: Payload, Res: Payload> Drop for Registration<K, Req, Res> {
	fn drop(&mut self) {
		self.local.remove_if(&self.key, |_, entry| {
			entry.as_ptr() == Arc::as_ptr(&self.endpoint)
		});
		let server = self.endpoint.server.clone();
		server.stop();
		if let Ok(handle) = tokio::runtime::Handle::try_current() {
			handle.spawn(async move {
				server.wait().await;
			});
		}
	}
}
