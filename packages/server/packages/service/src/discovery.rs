use {
	std::{
		collections::BTreeMap,
		fmt::{Debug, Display},
		sync::{Arc, Mutex, OnceLock, RwLock},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_messenger::{Payload, service::Ignore},
	tangram_server_core::{Server, messenger::Messenger},
};

#[cfg(test)]
mod tests;

/// A kind of server that registers in the index and serves requests on its own subject, such as an indexer or a scheduler.
pub trait Kind: Send + Sync + 'static {
	type Arg: Clone
		+ Debug
		+ tangram_serialize::Serialize
		+ for<'de> tangram_serialize::Deserialize<'de>
		+ Send
		+ Sync
		+ 'static;

	type Id: Clone + Display + Ord + Send + Sync + 'static;

	type Output: Clone
		+ Debug
		+ tangram_serialize::Serialize
		+ for<'de> tangram_serialize::Deserialize<'de>
		+ Send
		+ Sync
		+ 'static;

	/// The name of the kind, such as `indexer`.
	const NAME: &'static str;

	/// Get the IDs of the registered servers of this kind that are available.
	fn available(server: &Server) -> impl Future<Output = tg::Result<Vec<Self::Id>>> + Send;
}

/// Handle the requests that an endpoint receives.
pub trait Handler<K: Kind>: Send {
	type Accepted: Send;

	/// Accept a request, or report that this designated server is unavailable.
	fn accept(&mut self, request: &Request<K::Arg>) -> Option<Self::Accepted>;

	/// Handle an accepted request, which responds through the sender.
	fn handle(
		&mut self,
		request: Request<K::Arg>,
		accepted: Self::Accepted,
		sender: Sender<K>,
	) -> impl Future<Output = tg::Result<()>> + Send;

	/// Stop handling the accepted requests after the endpoint stops receiving them, so that their senders are dropped.
	fn shutdown(&mut self) -> impl Future<Output = ()> + Send {
		async {}
	}
}

type Client<K> = crate::Client<
	<K as Kind>::Id,
	Incoming<<K as Kind>::Arg>,
	Response<<K as Kind>::Output>,
	Messenger,
>;
type Local<K> = crate::Server<Incoming<<K as Kind>::Arg>, Response<<K as Kind>::Output>>;
pub struct Cache<K: Kind>(
	Arc<RwLock<Vec<K::Id>>>,
	Arc<OnceLock<Result<Client<K>, crate::Error>>>,
	Arc<RwLock<Option<(K::Id, Local<K>)>>>,
);
pub struct Endpoint<K: Kind> {
	service: Local<K>,
	sender: Sender<K>,
	receiver: tokio::sync::mpsc::UnboundedReceiver<Response<K::Output>>,
}

pub struct Sender<K: Kind>(tokio::sync::mpsc::UnboundedSender<Response<K::Output>>);
impl<K: Kind> Sender<K> {
	pub fn send_now(&self, response: Response<K::Output>) {
		self.0.send(response).ok();
	}
}
impl<K: Kind> Clone for Sender<K> {
	fn clone(&self) -> Self {
		Self(self.0.clone())
	}
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Request<A> {
	#[tangram_serialize(id = 0)]
	pub arg: A,

	#[tangram_serialize(id = 1)]
	pub id: String,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Response<O> {
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::Either<tg::error::Data, tg::error::Id>>,

	#[tangram_serialize(id = 1)]
	pub id: String,

	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub output: Option<O>,

	#[tangram_serialize(id = 3, default)]
	pub unavailable: bool,
}

/// The operation's application-level result, or the loss of its owner after acceptance.
pub enum Delivery<T> {
	/// The designated server explicitly declined before taking the operation.
	Unavailable,
	Answered(T),
	OwnerLost,
}

/// A request can start at an offset in the available servers or require a specific server.
pub enum Target<I, T> {
	Any(u64),

	/// Return this result on an explicit refusal before acceptance.
	Candidate(I, fn() -> T),

	One(I),
}

impl<T> Delivery<T> {
	/// Map the result of an answered operation.
	pub fn map<U>(self, map: impl FnOnce(T) -> U) -> Delivery<U> {
		match self {
			Self::Answered(output) => Delivery::Answered(map(output)),
			Self::OwnerLost => Delivery::OwnerLost,
			Self::Unavailable => Delivery::Unavailable,
		}
	}
}

impl<K: Kind> Cache<K> {
	pub async fn retry<T, F: Future<Output = tg::Result<Delivery<T>>>>(
		&self,
		server: &Server,
		retries: &mut tangram_futures::retry::Retries,
		target: Target<K::Id, T>,
		send: impl Fn(K::Id, String) -> F,
	) -> tg::Result<(K::Id, T)> {
		retry(
			retries,
			target,
			|refresh| async move {
				if refresh || self.is_empty() {
					self.refresh(server).await?;
				}
				Ok(self.available())
			},
			send,
		)
		.await
	}
}

/// Only an explicit refusal before acceptance permits reselection. Once a
/// server accepts, keep its ID and the operation ID even across restarts.
async fn retry<
	I: Clone + Display,
	T,
	A: Future<Output = tg::Result<Vec<I>>>,
	F: Future<Output = tg::Result<Delivery<T>>>,
>(
	retries: &mut tangram_futures::retry::Retries,
	mut target: Target<I, T>,
	available: impl Fn(bool) -> A,
	send: impl Fn(I, String) -> F,
) -> tg::Result<(I, T)> {
	let mut candidates = Vec::new().into_iter();
	let mut refresh = false;
	let mut request = tangram_server_core::control::id();
	loop {
		let id = match &target {
			Target::Candidate(id, _) | Target::One(id) => id.clone(),
			Target::Any(start) => {
				if candidates.len() == 0 {
					let result = available(refresh).await;
					refresh = true;
					let mut ids = match result {
						Ok(ids) if !ids.is_empty() => ids,
						Ok(_) => {
							retries.wait(tg::error!("no servers are available")).await?;
							continue;
						},
						Err(error) => {
							retries.wait(error).await?;
							continue;
						},
					};
					let offset =
						usize::try_from(start % u64::try_from(ids.len()).unwrap()).unwrap();
					ids.rotate_left(offset);
					candidates = ids.into_iter();
				}
				candidates.next().unwrap()
			},
		};
		match send(id.clone(), request.clone()).await? {
			Delivery::Answered(output) => return Ok((id, output)),
			Delivery::Unavailable => {
				if let Target::Candidate(_, declined) = &target {
					return Ok((id, declined()));
				}
				retries
					.wait(tg::error!(%id, "the selected server is unavailable"))
					.await?;
				if matches!(target, Target::Any(_)) {
					request = tangram_server_core::control::id();
				}
			},
			Delivery::OwnerLost => {
				retries
					.wait(tg::error!(%id, "the accepting server disappeared"))
					.await?;
				target = Target::One(id);
			},
		}
	}
}

/// Get a random starting point for server selection.
#[must_use]
pub fn start() -> u64 {
	rand::random()
}

impl<K: Kind> Cache<K> {
	/// Refresh the cache periodically in multi-server mode, where other servers register and unregister.
	pub async fn task(&self, server: &Server, poll_interval: Duration, stopper: Stopper) {
		if !server.config.multi_server {
			return;
		}
		let mut interval = tokio::time::interval(poll_interval);
		interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		loop {
			tokio::select! {
				() = stopper.wait() => break,
				_ = interval.tick() => {
					if let Err(error) = self.refresh(server).await {
						let name = K::NAME;
						tracing::error!(error = %error.trace(), "failed to refresh the {name} cache");
					}
				},
			}
		}
	}

	pub async fn refresh(&self, server: &Server) -> tg::Result<()> {
		let ids = K::available(server).await?;
		self.replace(ids);

		Ok(())
	}

	/// Select an available server, refreshing the cache first if requested or if it is empty.
	pub async fn select(&self, server: &Server, index: u64, refresh: bool) -> tg::Result<K::Id> {
		let mut ids = self.available();
		if refresh || ids.is_empty() {
			self.refresh(server).await?;
			ids = self.available();
		}
		let len = u64::try_from(ids.len()).unwrap();
		if len == 0 {
			let name = K::NAME;
			return Err(tg::error!("no {name}s are available"));
		}
		let index = usize::try_from(index % len).unwrap();
		let id = ids.swap_remove(index);

		Ok(id)
	}

	#[must_use]
	pub fn available(&self) -> Vec<K::Id> {
		self.0.read().unwrap().clone()
	}

	#[must_use]
	pub fn is_empty(&self) -> bool {
		self.0.read().unwrap().is_empty()
	}

	/// Replace the available servers, sorted so that every server selects the same server for the same index.
	pub fn replace(&self, ids: Vec<K::Id>) {
		let mut ids = ids;
		ids.sort();
		*self.0.write().unwrap() = ids;
	}
}

impl<O> Response<O> {
	#[must_use]
	pub fn new(id: String, result: tg::Result<O>) -> Self {
		match result {
			Ok(output) => Self {
				unavailable: false,
				error: None,
				id,
				output: Some(output),
			},
			Err(error) => Self {
				unavailable: false,
				error: Some(error.to_data_or_id()),
				id,
				output: None,
			},
		}
	}
}

impl<K: Kind> Clone for Cache<K> {
	fn clone(&self) -> Self {
		Self(self.0.clone(), self.1.clone(), self.2.clone())
	}
}

impl<K: Kind> Default for Cache<K> {
	fn default() -> Self {
		Self(Arc::default(), Arc::default(), Arc::default())
	}
}

impl<O> Payload for Response<O>
where
	O: tangram_serialize::Serialize
		+ for<'de> tangram_serialize::Deserialize<'de>
		+ Send
		+ Sync
		+ 'static,
{
	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error> {
		tangram_serialize::from_slice(&bytes).map_err(tangram_messenger::Error::deserialization)
	}

	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		tangram_serialize::to_vec(self)
			.map(Into::into)
			.map_err(tangram_messenger::Error::serialization)
	}
}

impl<A> Payload for Request<A>
where
	A: tangram_serialize::Serialize
		+ for<'de> tangram_serialize::Deserialize<'de>
		+ Send
		+ Sync
		+ 'static,
{
	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error> {
		tangram_serialize::from_slice(&bytes).map_err(tangram_messenger::Error::deserialization)
	}

	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		tangram_serialize::to_vec(self)
			.map(Into::into)
			.map_err(tangram_messenger::Error::serialization)
	}
}

// Take the local request only after winning acceptance. A declined request remains available for delivery over the messenger.
struct Incoming<A>(Mutex<Option<Request<A>>>);
impl<A: Send + 'static> Payload for Incoming<A>
where
	Request<A>: Payload,
{
	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		self.0.lock().unwrap().as_ref().unwrap().serialize()
	}
	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error> {
		Ok(Self(Mutex::new(Some(Request::deserialize(bytes)?))))
	}
}
fn options(
	timeout: Duration,
	ttl: Duration,
	retry: tangram_futures::retry::Options,
) -> crate::Options {
	crate::Options {
		attempt_time_to_live: ttl,
		heartbeat_interval: ttl / 4,
		idle_timeout: ttl,
		request_ack_timeout: timeout,
		retry,
	}
}
impl<K: Kind> Cache<K> {
	pub async fn send(
		&self,
		server: &Server,
		id: &K::Id,
		request_id: &str,
		arg: K::Arg,
		settings: tangram_server_core::control::Options,
		ttl: Duration,
	) -> tg::Result<Delivery<tg::Result<K::Output>>> {
		let client = self
			.1
			.get_or_init(|| {
				crate::Client::new(
					server.messenger.clone(),
					format!("{}s", K::NAME),
					options(settings.timeout, ttl, settings.retry),
					Arc::new(Ignore),
				)
			})
			.as_ref()
			.map_err(|error| {
				let source = error.clone();
				tg::error!(!source, "failed to create service client")
			})?;
		let local = self
			.2
			.read()
			.unwrap()
			.as_ref()
			.filter(|(key, _)| key == id)
			.map(|(_, server)| server.clone());
		let request = Incoming(Mutex::new(Some(Request {
			arg,
			id: request_id.to_owned(),
		})));
		let response = match client.request(id, local.as_ref(), request).await {
			Ok(response) => response,
			Err(crate::Error::OwnerLost) => return Ok(Delivery::OwnerLost),
			Err(source) => return Err(tg::error!(!source, %id, "service request failed")),
		};
		if response.unavailable {
			return Ok(Delivery::Unavailable);
		}
		if let Some(error) = response.error {
			let error = tg::Error::try_from(error).map_err(|source| {
				tg::error!(!source, "failed to deserialize the response error")
			})?;
			return Ok(Delivery::Answered(Err(error)));
		}
		let output = response
			.output
			.ok_or_else(|| tg::error!("missing service output"))?;
		Ok(Delivery::Answered(Ok(output)))
	}
}
impl<K: Kind> Endpoint<K> {
	pub async fn subscribe(
		cache: &Cache<K>,
		server: &Server,
		id: &K::Id,
		timeout: Duration,
		ttl: Duration,
		retry: tangram_futures::retry::Options,
	) -> tg::Result<Self> {
		let service = crate::Server::start(
			&server.messenger,
			&format!("{}s", K::NAME),
			id,
			options(timeout, ttl, retry),
			Arc::new(Ignore),
		);
		service
			.ready()
			.await
			.map_err(|source| tg::error!(!source, "failed to subscribe to service"))?;
		cache
			.2
			.write()
			.unwrap()
			.replace((id.clone(), service.clone()));
		let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
		Ok(Self {
			sender: Sender(sender),
			receiver,
			service,
		})
	}
	#[must_use]
	pub fn sender(&self) -> Sender<K> {
		self.sender.clone()
	}
	pub async fn run<H: Handler<K>>(
		mut self,
		server: &Server,
		mut handler: H,
		concurrency: usize,
		stopper: Stopper,
	) -> tg::Result<()> {
		let mut pending = BTreeMap::<String, crate::Responder<Response<K::Output>>>::new();
		let mut publishing = tokio::task::JoinSet::new();
		let mut cleanup = tokio::time::interval(Duration::from_secs(1));
		cleanup.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		let result = loop {
			tokio::select! {
				() = stopper.wait() => break Ok(()),
				_ = cleanup.tick(), if !pending.is_empty() => pending.retain(|_, responder| !responder.is_cancelled()),
				Some(_) = publishing.join_next(), if !publishing.is_empty() => {},
				Some(response) = self.receiver.recv(), if publishing.len() < concurrency.max(1) => {
					if let Some(responder) = pending.remove(&response.id) {
						let server = server.clone();
						publishing.spawn(async move {
							let checkpoint = format!("{}.response.publish", K::NAME);
							tangram_server_core::checkpoint!(server, &checkpoint).await;
							responder.respond(response);
						});
					}
				},
				incoming = self.service.next() => {
					let Some((incoming, responder)) = incoming else {
						break Err(tg::error!("service stopped"));
					};
					let (request, accepted) = {
						let mut slot = incoming.0.lock().unwrap();
						let request = slot.as_ref().unwrap();
						let Some(accepted) = handler.accept(request) else {
							responder.respond(Response { id: request.id.clone(), unavailable: true, error: None, output: None });
							continue;
						};
						if !responder.ack() {
							continue;
						}
						(slot.take().unwrap(), accepted)
					};
					pending.insert(request.id.clone(), responder);
					if let Err(error) = handler.handle(request, accepted, self.sender()).await {
						break Err(error);
					}
				},
			}
		};
		handler.shutdown().await;
		while let Ok(response) = self.receiver.try_recv() {
			if let Some(responder) = pending.remove(&response.id) {
				responder.respond(response);
			}
		}
		publishing.join_all().await;
		self.service.stop();
		self.service.wait().await;
		result
	}
}
impl<K: Kind> Drop for Endpoint<K> {
	fn drop(&mut self) {
		self.service.stop();
	}
}
