use {
	futures::{FutureExt as _, StreamExt as _, future::BoxFuture},
	std::{
		fmt::Display,
		marker::PhantomData,
		sync::{
			Arc,
			atomic::{AtomicU8, Ordering},
		},
	},
	tangram_client::prelude::*,
	tangram_messenger::{Messenger, Payload, service},
	tokio::sync::{Notify, mpsc, oneshot, watch},
};

pub mod discovery;
#[cfg(test)]
mod tests;

pub use tangram_messenger::service::{Error, Event, Observer, Options, RequestOptions, Status};

/// The attempt that the events of a request to a local server report.
const LOCAL: &str = "local";

/// The client of a service, which asks a server on this server over a local channel and the other servers over the messenger.
pub struct Client<K, Req, Res, M> {
	marker: PhantomData<fn(&K)>,
	timeout: std::time::Duration,
	messenger: service::Client<Req, Res, M>,
	observer: Arc<dyn Observer<Req>>,
	subject: String,
}

/// The server of a service for one key, which answers the requests from this server over a local channel and the requests from other servers over the messenger.
pub struct Server<Req, Res> {
	shared: Arc<Shared<Req, Res>>,
}

/// The handle with which a server answers a request.
pub struct Responder<Res> {
	inner: Inner<Res>,
}

/// Observes a service's events as checkpoints named after the service.
pub struct Checkpoints<Req> {
	name: &'static str,
	params: fn(&Req, &mut tg::checkpoint::Params),
	state: Option<Arc<tangram_server_checkpoint_core::State>>,
}

/// The state that the clones of a server share. Dropping it aborts the start of the server on the messenger.
struct Shared<Req, Res> {
	receiver: tokio::sync::Mutex<mpsc::UnboundedReceiver<Local<Req, Res>>>,
	sender: mpsc::UnboundedSender<Local<Req, Res>>,
	startup: watch::Receiver<Startup<Req, Res>>,
	stopped: watch::Sender<bool>,
	task: tokio::task::AbortHandle,
}

/// The start of a server on the messenger.
enum Startup<Req, Res> {
	/// The server stopped or failed to start before it started on the messenger.
	Closed,

	Pending,

	Started(service::Server<Req, Res>),
}

// Stopping a local server and accepting a request race. Only the winner may
// transfer ownership of the operation.
#[derive(Default)]
struct Acceptance {
	state: AtomicU8,
	changed: Notify,
}
impl Acceptance {
	fn accept(&self) -> bool {
		match self
			.state
			.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
		{
			Ok(_) => {
				self.changed.notify_one();
				true
			},
			Err(state) => state == 1,
		}
	}
	fn decline(&self) -> Result<(), Error> {
		match self
			.state
			.compare_exchange(0, 2, Ordering::AcqRel, Ordering::Acquire)
		{
			Ok(_) => Ok(()),
			Err(_) => Err(Error::OwnerLost),
		}
	}
}
/// A request from this server to a local server.
struct Local<Req, Res> {
	acknowledged: Arc<Acceptance>,
	request: Arc<Req>,
	sender: oneshot::Sender<Res>,
}

enum Inner<Res> {
	Local {
		acknowledged: Arc<Acceptance>,
		sender: oneshot::Sender<Res>,
	},
	Messenger(service::Responder<Res>),
}

impl<K, Req, Res, M> Client<K, Req, Res, M>
where
	K: Display,
	Req: Payload,
	Res: Payload,
	M: Messenger + Clone + Send + Sync + 'static,
{
	/// Create the client of a service whose servers serve subjects under the given subject.
	pub fn new(
		messenger: M,
		subject: impl Into<String>,
		options: Options,
		observer: Arc<dyn Observer<Req>>,
	) -> Result<Self, Error> {
		let timeout = options.request_ack_timeout;
		let subject = subject.into();
		let messenger = service::Client::new(
			messenger,
			format!("{subject}.clients"),
			options,
			observer.clone(),
		)?;
		let client = Self {
			timeout,
			marker: PhantomData,
			messenger,
			observer,
			subject,
		};
		Ok(client)
	}

	/// Send a request to the server of a key and wait for its response. Ask the given local server first, and ask over the messenger if it stops before answering.
	pub async fn request(
		&self,
		key: &K,
		server: Option<&Server<Req, Res>>,
		request: Req,
	) -> Result<Res, Error> {
		self.request_with_ack(key, server, request, None).await
	}

	/// Notify the caller when either the local server or a server over the messenger accepts a request.
	pub async fn request_with_ack(
		&self,
		key: &K,
		server: Option<&Server<Req, Res>>,
		request: Req,
		ack: Option<&Notify>,
	) -> Result<Res, Error> {
		self.request_shared(key, server, Arc::new(request), ack, None)
			.await
	}
	pub async fn request_shared(
		&self,
		key: &K,
		server: Option<&Server<Req, Res>>,
		request: Arc<Req>,
		ack: Option<&Notify>,
		mut options: Option<RequestOptions<'_>>,
	) -> Result<Res, Error> {
		let id = uuid::Uuid::now_v7().simple().to_string();
		// Ask the local server.
		if let Some(server) = server
			&& let Some(response) = self
				.request_local(server, &id, &request, ack, options.as_mut())
				.await?
		{
			return Ok(response);
		}

		// Ask over the messenger.
		let subject = key_subject(&self.subject, key);
		let response = self
			.messenger
			.request_shared(&subject, request, id, ack, options)
			.await?;

		Ok(response)
	}

	/// Stop the client, failing its pending requests over the messenger with `Error::Stopped`.
	pub fn stop(&self) {
		self.messenger.stop();
	}

	/// Ask a local server, falling back if it stops or times out before accepting.
	async fn request_local(
		&self,
		server: &Server<Req, Res>,
		id: &str,
		request: &Arc<Req>,
		ack: Option<&Notify>,
		options: Option<&mut RequestOptions<'_>>,
	) -> Result<Option<Res>, Error> {
		// Send the request.
		if server.is_stopped() {
			return Ok(None);
		}
		let event = Event::RequestSent {
			id,
			request: request.as_ref(),
		};
		self.observer.observe(event).await;
		let acknowledged = Arc::new(Acceptance::default());
		let (sender, mut receiver) = oneshot::channel();
		let local = Local {
			acknowledged: acknowledged.clone(),
			request: request.clone(),
			sender,
		};
		if server.shared.sender.send(local).is_err() {
			return Ok(None);
		}

		// Wait for the response, observing the acknowledgment, until the server stops.
		let mut stopped = server.shared.stopped.subscribe();
		let mut is_acknowledged = false;
		let fallback = async {
			let timeout = options
				.as_ref()
				.map_or(self.timeout, |options| options.timeout);
			let wakeup = async move {
				if let Some(options) = options
					&& options.wakeups.next().await.is_some()
				{
					return;
				}
				std::future::pending::<()>().await;
			};
			tokio::select! {
				() = tokio::time::sleep(timeout) => (),
				() = wakeup => (),
			}
			// If acceptance won the race, keep waiting for the local response.
			if acknowledged.decline().is_err() {
				std::future::pending::<()>().await;
			}
		};
		tokio::pin!(fallback);
		let response = loop {
			tokio::select! {
				biased;
				response = &mut receiver => break response.ok(),
				() = acknowledged.changed.notified(), if !is_acknowledged => {
					is_acknowledged = true;
					if let Some(ack) = ack {
						ack.notify_one();
					}
					let event = Event::RequestAcknowledged {
						attempt: LOCAL,
						id,
						request: request.as_ref(),
					};
					self.observer.observe(event).await;
				},
				() = &mut fallback, if !is_acknowledged => return Ok(None),
				() = async { stopped.wait_for(|stopped| *stopped).await.ok(); } => break None,
			}
		};
		let Some(response) = response else {
			acknowledged.decline()?;
			return Ok(None);
		};
		let event = Event::Responded { attempt: LOCAL, id };
		self.observer.observe(event).await;

		Ok(Some(response))
	}
}

impl<Req, Res> Server<Req, Res>
where
	Req: Payload,
	Res: Payload,
{
	/// Start answering the requests for a key. The server answers the requests from this server immediately, and starts on the messenger in the background.
	pub fn start<K, M>(
		messenger: &M,
		subject: &str,
		key: &K,
		options: Options,
		observer: Arc<dyn Observer<Req>>,
	) -> Self
	where
		K: Display,
		M: Messenger + Clone + Send + Sync + 'static,
	{
		// Start the server on the messenger in the background, unless it stops first.
		let subject = key_subject(subject, key);
		let (stopped, mut stop) = watch::channel(false);
		let (startup_sender, startup) = watch::channel(Startup::Pending);
		let task = tokio::spawn({
			let messenger = messenger.clone();
			async move {
				let start = service::Server::start(&messenger, subject, options, observer);
				let result = tokio::select! {
					result = start => result,
					() = async { stop.wait_for(|stop| *stop).await.ok(); } => {
						startup_sender.send_replace(Startup::Closed);
						return;
					},
				};
				match result {
					Ok(server) => {
						startup_sender.send_replace(Startup::Started(server.clone()));
						if *stop.borrow() {
							server.stop();
						}
					},
					Err(error) => {
						tracing::error!(%error, "failed to start the service on the messenger");
						startup_sender.send_replace(Startup::Closed);
					},
				}
			}
		});

		// Create the server.
		let (sender, receiver) = mpsc::unbounded_channel();
		let shared = Shared {
			receiver: tokio::sync::Mutex::new(receiver),
			sender,
			startup,
			stopped,
			task: task.abort_handle(),
		};
		Self {
			shared: Arc::new(shared),
		}
	}

	pub async fn ready(&self) -> Result<(), Error> {
		let mut startup = self.shared.startup.clone();
		match startup
			.wait_for(|state| !matches!(state, Startup::Pending))
			.await
			.as_deref()
		{
			Ok(Startup::Started(_)) => Ok(()),
			_ => Err(Error::Closed),
		}
	}
	/// Get the next request from this server or the messenger, or `None` once the server stops.
	pub async fn next(&self) -> Option<(Arc<Req>, Responder<Res>)> {
		let mut receiver = self.shared.receiver.lock().await;
		let mut startup = self.shared.startup.clone();
		loop {
			// Return `None` once the server stops.
			if self.is_stopped() {
				return None;
			}

			// Receive the next request from this server, and from the messenger once the server starts on it.
			let server = match &*startup.borrow_and_update() {
				Startup::Closed => return None,
				Startup::Pending => None,
				Startup::Started(server) => Some(server.clone()),
			};
			let Some(server) = server else {
				tokio::select! {
					local = receiver.recv() => return local.map(Self::local),
					result = startup.changed() => {
						if result.is_err() {
							return None;
						}
						continue;
					},
				}
			};
			tokio::select! {
				local = receiver.recv() => return local.map(Self::local),
				incoming = server.next() => {
					let (request, responder) = incoming?;
					let inner = Inner::Messenger(responder);
					return Some((Arc::new(request), Responder { inner }));
				},
			}
		}
	}

	/// Get the server's attempts and responses over the messenger.
	#[must_use]
	pub fn status(&self) -> Status {
		match &*self.shared.startup.borrow() {
			Startup::Closed | Startup::Pending => Status::default(),
			Startup::Started(server) => server.status(),
		}
	}

	/// Check whether the server was stopped or failed to start.
	#[must_use]
	pub fn is_stopped(&self) -> bool {
		*self.shared.stopped.borrow() || matches!(&*self.shared.startup.borrow(), Startup::Closed)
	}

	/// Stop answering new requests, and finish once the responses over the messenger are acknowledged or the attempt ttl elapses.
	pub fn stop(&self) {
		self.shared.stopped.send_replace(true);
		if let Startup::Started(server) = &*self.shared.startup.borrow() {
			server.stop();
		}
	}

	/// Wait for the server to finish.
	pub async fn wait(&self) {
		let mut startup = self.shared.startup.clone();
		let server = match startup
			.wait_for(|startup| !matches!(startup, Startup::Pending))
			.await
			.as_deref()
		{
			Ok(Startup::Started(server)) => server.clone(),
			Ok(Startup::Closed | Startup::Pending) | Err(_) => return,
		};
		server.wait().await;
	}

	fn local(local: Local<Req, Res>) -> (Arc<Req>, Responder<Res>) {
		let Local {
			acknowledged,
			request,
			sender,
		} = local;
		let inner = Inner::Local {
			acknowledged,
			sender,
		};
		(request, Responder { inner })
	}
}

impl<Res> Responder<Res>
where
	Res: Payload,
{
	/// Accept responsibility for answering the request before producing the result.
	#[must_use]
	pub fn ack(&self) -> bool {
		match &self.inner {
			Inner::Local { acknowledged, .. } => acknowledged.accept(),
			Inner::Messenger(responder) => {
				responder.ack();
				!responder.is_cancelled()
			},
		}
	}

	/// Check whether the client has cancelled the request.
	#[must_use]
	pub fn is_cancelled(&self) -> bool {
		match &self.inner {
			Inner::Local { sender, .. } => sender.is_closed(),
			Inner::Messenger(responder) => responder.is_cancelled(),
		}
	}

	/// Send the response, logging a response that cannot be serialized.
	pub fn respond(self, response: Res) {
		self.try_respond(response);
	}

	/// Confirm local delivery or wait for the caller's response acknowledgement.
	pub async fn respond_confirmed(self, response: Res) -> bool {
		match self.inner {
			Inner::Local {
				sender,
				acknowledged,
			} => acknowledged.accept() && sender.send(response).is_ok(),
			Inner::Messenger(responder) => match responder.respond_confirmed(&response).await {
				Ok(delivered) => delivered,
				Err(error) => {
					tracing::error!(%error, "failed to send the service response");
					false
				},
			},
		}
	}

	/// Return whether the local receiver or the reliable delivery task took the response.
	pub fn try_respond(self, response: Res) -> bool {
		match self.inner {
			Inner::Local {
				sender,
				acknowledged,
			} => acknowledged.accept() && sender.send(response).is_ok(),
			Inner::Messenger(responder) => {
				if responder.is_cancelled() {
					return false;
				}
				match responder.respond(&response) {
					Ok(()) => true,
					Err(error) => {
						tracing::error!(%error, "failed to send the service response");
						false
					},
				}
			},
		}
	}
}

impl<Req> Checkpoints<Req> {
	/// Create an observer whose checkpoints are named after the service, such as `{name}.ack`.
	#[must_use]
	pub fn new(
		checkpoints: Option<Arc<tangram_server_checkpoint_core::State>>,
		name: &'static str,
	) -> Self {
		Self::with_params(checkpoints, name, |_, _| ())
	}

	/// Create an observer that also adds the params of a request to the checkpoints of its events.
	#[must_use]
	pub fn with_params(
		checkpoints: Option<Arc<tangram_server_checkpoint_core::State>>,
		name: &'static str,
		params: fn(&Req, &mut tg::checkpoint::Params),
	) -> Self {
		Self {
			name,
			params,
			state: checkpoints,
		}
	}
}

impl<Req, Res> Clone for Server<Req, Res> {
	fn clone(&self) -> Self {
		Self {
			shared: self.shared.clone(),
		}
	}
}

impl<Req, Res> Drop for Shared<Req, Res> {
	fn drop(&mut self) {
		self.task.abort();
	}
}

impl<Req: Send + Sync + 'static> Observer<Req> for Checkpoints<Req> {
	fn observe<'a>(&'a self, event: Event<'a, Req>) -> BoxFuture<'a, ()> {
		async move {
			let Some(state) = &self.state else {
				return;
			};
			let mut params = tg::checkpoint::Params::new();
			let mut insert = |key: &str, value: &str| {
				params.insert(key.to_owned(), value.to_owned().into());
			};
			let (name, request) = match event {
				Event::RequestAcknowledged {
					attempt,
					id,
					request,
				} => {
					insert("attempt", attempt);
					insert("id", id);
					("ack", Some(request))
				},
				Event::Attempt { attempt, client } => {
					insert("attempt", attempt);
					insert("client", client);
					("attempt", None)
				},
				Event::Cancelled { attempt, id } => {
					insert("attempt", attempt);
					insert("id", id);
					("cancel", None)
				},
				Event::HeartbeatAcknowledged {
					attempt,
					client,
					id,
				} => {
					insert("attempt", attempt);
					insert("client", client);
					insert("id", id);
					("heartbeat.response", None)
				},
				Event::HeartbeatSent { client, id } => {
					insert("client", client);
					insert("id", id);
					("heartbeat.request", None)
				},
				Event::RequestSent { id, request } => {
					insert("id", id);
					("request", Some(request))
				},
				Event::Responded { attempt, id } => {
					insert("attempt", attempt);
					insert("id", id);
					("response", None)
				},
				Event::ResponseAcknowledged { attempt, id } => {
					insert("attempt", attempt);
					insert("id", id);
					("response_ack", None)
				},
				Event::Started { client, subject } => {
					insert("client", client);
					insert("subject", subject);
					("heartbeat.start", None)
				},
			};
			if let Some(request) = request {
				(self.params)(request, &mut params);
			}
			let name = format!("{}.{name}", self.name);
			state.hit(&name, params).await;
		}
		.boxed()
	}
}

/// Get the subject of the server of a key.
fn key_subject(subject: &str, key: &impl Display) -> String {
	format!("{subject}.{key}")
}
