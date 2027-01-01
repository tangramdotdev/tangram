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
	tangram_server_service::{self as service, Options, Responder},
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
	// Only hold the ability to respond. Delivery owns the response after send.
	pending: Mutex<HashMap<String, Responder<Res>>>,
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

	pub fn ack(&self, key: &K, holder: Holder, id: &str) -> bool {
		if let Some(endpoint) = self.local(key, holder)
			&& let Some(responder) = endpoint.pending.lock().unwrap().get(id)
		{
			return responder.ack();
		}
		false
	}

	/// An unmatched write response must remain in the runner's outbox. The
	/// caller may still be registering the same request after a reconnect.
	/// A non-holder has no result and leaves other subscribers free to answer.
	#[must_use]
	pub async fn deliver(
		&self,
		key: &K,
		holder: Holder,
		id: &str,
		response: Option<Res>,
		confirm: bool,
	) -> bool {
		let responder = self
			.local(key, holder)
			.and_then(|endpoint| endpoint.pending.lock().unwrap().remove(id));
		let Some(response) = response else {
			return true;
		};
		let Some(responder) = responder else {
			return false;
		};
		if confirm {
			responder.respond_confirmed(response).await
		} else {
			responder.try_respond(response)
		}
	}
}

impl<K: Eq + Hash, Req: Payload, Res: Payload> Registration<K, Req, Res> {
	pub fn take(&self, id: &str) -> Option<Responder<Res>> {
		self.endpoint.pending.lock().unwrap().remove(id)
	}
	pub async fn next(&self) -> Option<(Arc<Req>, Responder<Res>)> {
		loop {
			let cleanup = !self.endpoint.pending.lock().unwrap().is_empty();
			tokio::select! {
				incoming = self.endpoint.server.next() => return incoming,
				() = tokio::time::sleep(std::time::Duration::from_secs(1)), if cleanup => {
					self.endpoint.pending.lock().unwrap().retain(|_, responder| !responder.is_cancelled());
				},
			}
		}
	}

	/// Match the holder's asynchronous response to its caller, even if a
	/// previous caller stopped waiting for this logical operation.
	pub fn insert(&self, id: String, responder: Responder<Res>) -> bool {
		let mut pending = self.endpoint.pending.lock().unwrap();
		if pending
			.get(&id)
			.is_some_and(|responder| !responder.is_cancelled())
		{
			return false;
		}
		pending.insert(id, responder);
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

#[cfg(test)]
mod tests {
	use {super::*, std::time::Duration};

	#[tokio::test]
	async fn a_replayed_response_waits_for_the_caller_to_register_again() {
		let messenger = Messenger::memory(
			&tangram_messenger_memory::Config {
				subscription_capacity: 16,
			},
			None,
			None,
		);
		let service = Service::<String, (), ()>::new(
			&messenger,
			"test",
			Options {
				attempt_time_to_live: Duration::from_secs(5),
				heartbeat_interval: Duration::from_secs(1),
				idle_timeout: Duration::from_secs(1),
				request_ack_timeout: Duration::from_secs(1),
				retry: tangram_futures::retry::Options::default(),
			},
		)
		.unwrap();
		let key = "sandbox".to_owned();
		let registration = service.serve(&key, Holder::Runner).await.unwrap();
		let replay = || service.deliver(&key, Holder::Runner, "spawn", Some(()), true);
		assert!(!replay().await);
		let request = service.request(&key, Arc::new(()), None);
		let answer = async {
			let (_, responder) = registration.next().await.unwrap();
			assert!(registration.insert("spawn".to_owned(), responder));
			assert!(replay().await);
		};
		let (result, ()) = tokio::join!(request, answer);
		result.unwrap();
	}
}
