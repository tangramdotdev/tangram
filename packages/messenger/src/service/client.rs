use {
	super::{
		Error, Event, Message, Observer, Options, announce_subject, client_subject, id,
		pool_subject, server_subject,
	},
	crate::{Messenger, Payload},
	bytes::Bytes,
	futures::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::BoxStream},
	std::{
		collections::{BTreeMap, BTreeSet},
		marker::PhantomData,
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tokio::{
		sync::{Notify, mpsc, watch},
		time::{Instant, MissedTickBehavior, interval},
	},
};

type Messages = BoxStream<'static, Result<crate::Message<Message>, crate::Error>>;

/// The client of a messenger's services, with one shared connection per subject that stops after it has been idle, and one subscription for the responses to all of them.
pub struct Client<Req, Res, M> {
	marker: PhantomData<fn() -> Res>,
	messenger: M,
	observer: Arc<dyn Observer<Req>>,
	options: Options,
	pool: Arc<Pool>,
	stopped: watch::Sender<bool>,
	subjects: Arc<Mutex<BTreeMap<String, Arc<Connection<Req>>>>>,
}

/// Cancels a request at the server if the request future is dropped or fails before receiving a response.
struct CancelGuard<Req> {
	connection: Option<Arc<Connection<Req>>>,
	id: String,
}

/// The connection for one subject, which a task runs. Its ID is the subject that its responses are published to.
struct Connection<Req> {
	id: String,
	sender: mpsc::UnboundedSender<Command<Req>>,
}

/// The subscription of a pool of clients, which routes each response to its client by the subject that it was published to.
struct Pool {
	id: String,
	routes: Mutex<Routes>,
	subject: String,
	subscribing: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct Routes {
	senders: BTreeMap<String, mpsc::UnboundedSender<Result<Message, Error>>>,
	subscribed: bool,
}

/// A client's route in its pool, which is removed when the client stops.
struct Route {
	client: String,
	pool: Arc<Pool>,
}

#[derive(Clone)]
enum Output {
	Acknowledged,
	Pending,
	Ready(Result<Bytes, Error>),
	Retry,
}

enum Command<Req> {
	Cancel(String),
	Request {
		bytes: Bytes,
		id: String,
		request: Arc<Req>,
		sender: watch::Sender<Output>,
	},
}

struct Task<Req, M> {
	messenger: M,
	observer: Arc<dyn Observer<Req>>,
	options: Options,
	pool: Arc<Pool>,
	state: State<Req>,
	subjects: Arc<Mutex<BTreeMap<String, Arc<Connection<Req>>>>>,
}

struct State<Req> {
	attempt: Option<Attempt>,
	client: String,
	heartbeat_at: Instant,
	heartbeats: BTreeMap<String, Heartbeat>,
	idle_at: Option<Instant>,
	last_heartbeat: Option<Instant>,
	requests: BTreeMap<String, Pending<Req>>,
	subject: String,
}

struct Attempt {
	deadline: Instant,
	id: String,
}

struct Heartbeat {
	sent_at: Instant,
}

struct Pending<Req> {
	acknowledged: bool,
	attempts: BTreeSet<String>,
	bytes: Bytes,
	request: Arc<Req>,
	response: Option<Bytes>,
	sender: Option<watch::Sender<Output>>,

	/// When the request was last sent, from which an attempt that it establishes is timed.
	sent_at: Instant,

	/// Whether the request was sent without an attempt, so that the server holds it under the attempt that it established.
	sent_without_attempt: bool,
}

impl<Req, Res, M> Client<Req, Res, M>
where
	Req: Payload,
	Res: Payload,
	M: Messenger + Clone + Send + Sync + 'static,
{
	/// Create the client of a messenger's services, whose responses are published to subjects under the given subject.
	pub fn new(
		messenger: M,
		subject: impl Into<String>,
		options: Options,
		observer: Arc<dyn Observer<Req>>,
	) -> Result<Self, Error> {
		options.validate()?;
		let (stopped, _) = watch::channel(false);
		let pool = Pool {
			id: id(),
			routes: Mutex::default(),
			subject: subject.into(),
			subscribing: tokio::sync::Mutex::new(()),
		};
		let client = Self {
			marker: PhantomData,
			messenger,
			observer,
			options,
			pool: Arc::new(pool),
			stopped,
			subjects: Arc::new(Mutex::new(BTreeMap::new())),
		};
		Ok(client)
	}

	/// Send a request to the server of a subject and wait for its response. The server may start before or after the request is sent. Dropping the future cancels the request at the server.
	pub async fn request(&self, subject: &str, request: Req) -> Result<Res, Error> {
		self.request_with_ack(subject, request, None).await
	}

	/// Notify the caller whenever a server accepts the request, including after a reconnect.
	pub async fn request_with_ack(
		&self,
		subject: &str,
		request: Req,
		ack: Option<&Notify>,
	) -> Result<Res, Error> {
		let mut stopped = self.stopped.subscribe();
		if *stopped.borrow() {
			return Err(Error::Stopped);
		}
		let bytes = request.serialize().map_err(Error::messenger)?;
		let id = id();
		let request = Arc::new(request);
		let cancel = Mutex::new(CancelGuard {
			connection: None,
			id: id.clone(),
		});
		let future = tangram_futures::retry::retry(&self.options.retry, || {
			let bytes = bytes.clone();
			let id = id.clone();
			let request = request.clone();
			let cancel = &cancel;
			async move {
				let mut receiver = self.send(subject, cancel, id, request, bytes)?;
				let deadline = tokio::time::sleep(self.options.request_ack_timeout);
				tokio::pin!(deadline);
				let mut acknowledged = false;
				loop {
					let output = receiver.borrow_and_update().clone();
					match output {
						Output::Acknowledged => {
							acknowledged = true;
							if let Some(ack) = ack {
								ack.notify_one();
							}
						},
						Output::Pending => {},
						Output::Ready(result) => {
							let response = Res::deserialize(result?).map_err(Error::messenger)?;
							return Ok(ControlFlow::Break(response));
						},
						Output::Retry => {
							return Ok(ControlFlow::Continue(Error::Timeout));
						},
					}
					tokio::select! {
						changed = receiver.changed() => {
							changed.map_err(|_| Error::Closed)?;
						},
						() = &mut deadline, if !acknowledged => {
							return Ok(ControlFlow::Continue(Error::Timeout));
						},
					}
				}
			}
		});
		let response = tokio::select! {
			result = future => result?,
			result = stopped.wait_for(|stopped| *stopped) => {
				return Err(if result.is_ok() {
					Error::Stopped
				} else {
					Error::Closed
				});
			},
		};
		cancel.lock().unwrap().connection = None;

		Ok(response)
	}

	/// Stop every connection, failing their pending requests with `Error::Stopped`.
	pub fn stop(&self) {
		self.stopped.send_replace(true);
	}

	fn send(
		&self,
		subject: &str,
		cancel: &Mutex<CancelGuard<Req>>,
		id: String,
		request: Arc<Req>,
		bytes: Bytes,
	) -> Result<watch::Receiver<Output>, Error> {
		let (sender, receiver) = watch::channel(Output::Pending);
		let command = Command::Request {
			bytes,
			id,
			request,
			sender,
		};
		let existing = cancel.lock().unwrap().connection.clone();
		if let Some(connection) = existing {
			connection.sender.send(command).map_err(|_| Error::Closed)?;
			return Ok(receiver);
		}

		// Send the request while holding the lock, so that an idle connection cannot remove itself between being found and receiving the request.
		let mut subjects = self.subjects.lock().unwrap();
		let connection = if let Some(connection) = subjects
			.get(subject)
			.filter(|connection| !connection.sender.is_closed())
			.cloned()
		{
			connection
		} else {
			let connection = self.spawn(subject);
			subjects.insert(subject.to_owned(), connection.clone());
			connection
		};
		connection.sender.send(command).map_err(|_| Error::Closed)?;
		drop(subjects);
		cancel.lock().unwrap().connection = Some(connection);

		Ok(receiver)
	}

	fn spawn(&self, subject: &str) -> Arc<Connection<Req>> {
		let (sender, commands) = mpsc::unbounded_channel();
		let connection = Arc::new(Connection {
			id: client_subject(&self.pool.subject, &self.pool.id, &id()),
			sender,
		});
		let state = State {
			attempt: None,
			client: connection.id.clone(),
			heartbeat_at: Instant::now(),
			heartbeats: BTreeMap::new(),
			idle_at: None,
			last_heartbeat: None,
			requests: BTreeMap::new(),
			subject: subject.to_owned(),
		};
		let task = Task {
			messenger: self.messenger.clone(),
			observer: self.observer.clone(),
			options: self.options.clone(),
			pool: self.pool.clone(),
			state,
			subjects: self.subjects.clone(),
		};
		let stopped = self.stopped.subscribe();
		tokio::spawn(async move {
			task.run(commands, stopped).await;
		});
		connection
	}
}

impl Pool {
	async fn register<M>(
		self: &Arc<Self>,
		messenger: &M,
		client: &str,
		stopped: watch::Receiver<bool>,
	) -> Result<(Route, mpsc::UnboundedReceiver<Result<Message, Error>>), Error>
	where
		M: Messenger + Clone + Send + Sync + 'static,
	{
		// Subscribe once for the responses to every client of the pool.
		let _subscribing = self.subscribing.lock().await;
		if !self.routes.lock().unwrap().subscribed {
			let messages = messenger
				.subscribe::<Message>(pool_subject(&self.subject, &self.id))
				.await
				.map_err(Error::messenger)?
				.boxed();
			self.routes.lock().unwrap().subscribed = true;
			let pool = self.clone();
			tokio::spawn(async move {
				pool.dispatch(messages, stopped).await;
			});
		}

		// Add the client's route.
		let (sender, receiver) = mpsc::unbounded_channel();
		self.routes
			.lock()
			.unwrap()
			.senders
			.insert(client.to_owned(), sender);
		let route = Route {
			client: client.to_owned(),
			pool: self.clone(),
		};

		Ok((route, receiver))
	}

	async fn dispatch(&self, mut messages: Messages, mut stopped: watch::Receiver<bool>) {
		// Route each response to its client until the subscription ends or the clients stop.
		let error = loop {
			tokio::select! {
				message = messages.next() => {
					match message {
						Some(Ok(message)) => {
							let routes = self.routes.lock().unwrap();
							if let Some(sender) = routes.senders.get(&message.subject) {
								sender.send(Ok(message.payload)).ok();
							}
						},
						Some(Err(crate::Error::Deserialization(_))) => (),
						Some(Err(error)) => break Error::messenger(error),
						None => break Error::Closed,
					}
				},
				_ = stopped.wait_for(|stopped| *stopped) => {
					break Error::Stopped;
				},
			}
		};

		// Fail every client, so that the next client subscribes again.
		let mut routes = self.routes.lock().unwrap();
		routes.subscribed = false;
		for sender in std::mem::take(&mut routes.senders).into_values() {
			sender.send(Err(error.clone())).ok();
		}
	}
}

impl<Req, M> Task<Req, M>
where
	Req: Payload,
	M: Messenger + Clone + Send + Sync + 'static,
{
	async fn run(
		mut self,
		mut commands: mpsc::UnboundedReceiver<Command<Req>>,
		mut stopped: watch::Receiver<bool>,
	) {
		// Register with the pool before sending anything, so that every response to this client is routed to it.
		let registered = self
			.pool
			.register(&self.messenger, &self.state.client, stopped.clone())
			.await;
		let (_route, mut messages) = match registered {
			Ok(registered) => registered,
			Err(error) => {
				self.fail(&error);
				commands.close();
				while let Some(command) = commands.recv().await {
					if let Command::Request { sender, .. } = command {
						sender.send_replace(Output::Ready(Err(error.clone())));
					}
				}
				return;
			},
		};

		// Subscribe to the announcements without delaying the first request.
		let mut subscribing: Option<BoxFuture<'static, Result<Messages, crate::Error>>> = {
			let messenger = self.messenger.clone();
			let subject = announce_subject(&self.state.subject);
			let future = async move {
				let announcements = messenger.subscribe::<Message>(subject).await?;
				Ok(announcements.boxed())
			};
			Some(future.boxed())
		};
		let mut announcements = None::<Messages>;

		let event = Event::Started {
			client: &self.state.client,
			subject: &self.state.subject,
		};
		self.observer.observe(event).await;

		let mut tick = interval(self.options.heartbeat_interval);
		tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
		let mut closed_at = None;
		let mut stopping = false;
		loop {
			tokio::select! {
				stopped = async { stopped.wait_for(|stopped| *stopped).await.is_ok() }, if !stopping => {
					stopping = true;
					if stopped {
						closed_at = Some(Instant::now());
						self.fail(&Error::Stopped);
					}
				},
				command = commands.recv(), if closed_at.is_none() => {
					match command {
						Some(Command::Cancel(id)) => {
							if let Some(request) = self.state.requests.remove(&id) {
								self.cancel(&id, request.attempts, request.sent_without_attempt).await;
							}
						},
						Some(Command::Request { bytes, id, request, sender }) => {
							self.state.idle_at = None;
							if let Some(existing) = self.state.requests.get_mut(&id) {
								if let Some(response) = existing.response.take() {
									let existing = self.state.requests.remove(&id).unwrap();
									sender.send_replace(Output::Ready(Ok(response)));
									self.cancel(&id, existing.attempts, false).await;
									continue;
								}
								if existing.acknowledged {
									existing.sender = Some(sender.clone());
									sender.send_replace(Output::Acknowledged);
									continue;
								}
								existing.sender = Some(sender);
								self.send_request(&id).await;
								continue;
							}

							// Start the heartbeats one interval after a request arrives at a client without pending requests, because the request establishes the attempt itself.
							if self.state.requests.is_empty() {
								self.state.heartbeat_at = Instant::now() + self.options.heartbeat_interval;
							}
							let pending = Pending {
								acknowledged: false,
								attempts: BTreeSet::new(),
								bytes,
								request,
								response: None,
								sender: Some(sender),
								sent_at: Instant::now(),
								sent_without_attempt: false,
							};
							self.state.requests.insert(id.clone(), pending);
							self.send_request(&id).await;
						},
						None => {
							closed_at = Some(Instant::now());
						},
					}
				},
				message = messages.recv() => {
					// Fail the pending requests with the pool subscription's error, so that they report its cause.
					let error = match message {
						Some(Ok(message)) => {
							self.message(message).await;
							continue;
						},
						Some(Err(error)) => error,
						None => Error::Closed,
					};
					self.fail(&error);
					return;
				},
				result = async { subscribing.as_mut().unwrap().await }, if subscribing.is_some() => {
					subscribing = None;
					match result {
						Ok(stream) => {
							announcements = Some(stream);
						},
						Err(error) => {
							self.fail(&Error::messenger(error));
							return;
						},
					}
				},
				message = async { announcements.as_mut().unwrap().next().await }, if announcements.is_some() => {
					if message.is_none() {
						self.fail(&Error::Closed);
						return;
					}

					// Retry acknowledged requests and resend unacknowledged requests without an attempt to a server that has just started, so that they establish a new one.
					if closed_at.is_none() && !self.state.requests.is_empty() {
						self.state.attempt = None;
						self.retry_acknowledged();
						self.resend_unacknowledged().await;
					}
				},
				_ = tick.tick() => {
					if self.tick(closed_at.is_none(), &commands).await {
						break;
					}
				},
			}
			if closed_at
				.is_some_and(|time| Instant::now() >= time + self.options.attempt_time_to_live)
			{
				break;
			}
		}
	}

	/// Run the periodic work, and return whether the client stopped after being idle.
	async fn tick(&mut self, open: bool, commands: &mpsc::UnboundedReceiver<Command<Req>>) -> bool {
		let now = Instant::now();
		let options = self.options.clone();
		self.state
			.heartbeats
			.retain(|_, heartbeat| now < heartbeat.sent_at + options.attempt_time_to_live);
		if !open {
			return false;
		}

		// Every request to the subject shares this client, so stop it only after it has been idle for a while.
		if self.state.requests.is_empty() {
			let idle_at = *self.state.idle_at.get_or_insert(now);
			return now >= idle_at + options.idle_timeout && self.remove_idle(commands);
		}

		// Retry acknowledged requests if the attempt expired.
		if self
			.state
			.attempt
			.as_ref()
			.is_some_and(|attempt| now >= attempt.deadline)
		{
			self.state.attempt = None;
			self.retry_acknowledged();
		}

		// Send a heartbeat if one is due.
		if now >= self.state.heartbeat_at {
			let id = id();
			let heartbeat = Heartbeat { sent_at: now };
			self.state.heartbeats.insert(id.clone(), heartbeat);
			self.state.heartbeat_at = now + options.heartbeat_interval;
			let message = Message::Heartbeat {
				client: self.state.client.clone(),
				id: id.clone(),
			};
			self.publish(server_subject(&self.state.subject), message)
				.await;
			let event = Event::HeartbeatSent {
				client: &self.state.client,
				id: &id,
			};
			self.observer.observe(event).await;
		}

		false
	}

	async fn message(&mut self, message: Message) {
		match message {
			Message::HeartbeatResponse {
				attempt,
				id,
				time_to_live,
			} => {
				if let Some(heartbeat) = self.state.heartbeats.remove(&id) {
					let now = Instant::now();
					if self
						.state
						.last_heartbeat
						.is_none_or(|time| heartbeat.sent_at >= time)
						&& let Some(deadline) = heartbeat.sent_at.checked_add(time_to_live)
						&& now < deadline
						&& now < heartbeat.sent_at + self.options.attempt_time_to_live
					{
						let changed = self
							.state
							.attempt
							.as_ref()
							.is_none_or(|current| current.id != attempt);
						self.state.last_heartbeat = Some(heartbeat.sent_at);
						self.state.attempt = Some(Attempt {
							deadline,
							id: attempt.clone(),
						});
						if changed {
							self.retry_acknowledged();
							let event = Event::Attempt {
								attempt: &attempt,
								client: &self.state.client,
							};
							self.observer.observe(event).await;
							self.resend_unacknowledged().await;
						}
					}
				}

				// Acknowledge the response so that the server stops resending it.
				let message = Message::Ack { attempt, id };
				self.publish(server_subject(&self.state.subject), message)
					.await;
			},
			Message::RequestAck {
				attempt,
				id,
				time_to_live,
			} => {
				let Some(request) = self.state.requests.get(&id) else {
					return;
				};
				if request.acknowledged {
					return;
				}
				let (sent_at, sent_without_attempt) =
					(request.sent_at, request.sent_without_attempt);

				// Accept an acknowledgment under the current attempt, or adopt the attempt that a request sent without one established.
				match self.state.attempt.as_ref() {
					Some(current) if current.id == attempt => (),
					None if sent_without_attempt => {
						let now = Instant::now();
						let Some(deadline) = sent_at
							.checked_add(time_to_live)
							.filter(|deadline| now < *deadline)
						else {
							return;
						};
						self.state.attempt = Some(Attempt {
							deadline,
							id: attempt.clone(),
						});
						let event = Event::Attempt {
							attempt: &attempt,
							client: &self.state.client,
						};
						self.observer.observe(event).await;
					},
					_ => {
						return;
					},
				}

				// Mark the request acknowledged, so that the client stops retrying it and waits for the response.
				if let Some(request) = self.state.requests.get_mut(&id) {
					request.attempts.insert(attempt.clone());
					request.acknowledged = true;
					if let Some(sender) = &request.sender {
						sender.send_replace(Output::Acknowledged);
					}
					let event = Event::Acknowledged {
						attempt: &attempt,
						id: &id,
						request: request.request.as_ref(),
					};
					self.observer.observe(event).await;
				}
			},
			Message::Response {
				attempt,
				id,
				response,
			} => {
				// A response from any attempt satisfies the request.
				if let Some(request) = self.state.requests.get_mut(&id) {
					let sender = request.sender.take().filter(|sender| !sender.is_closed());
					if let Some(sender) = sender {
						let mut request = self.state.requests.remove(&id).unwrap();
						request.attempts.remove(&attempt);
						sender.send_replace(Output::Ready(Ok(response)));
						self.cancel(&id, request.attempts, false).await;
					} else {
						request.attempts.remove(&attempt);
						request.response = Some(response);
					}
				}
				let event = Event::Responded {
					attempt: &attempt,
					id: &id,
				};
				self.observer.observe(event).await;

				// Acknowledge duplicates and cancelled requests even after their local state is gone.
				let message = Message::Ack { attempt, id };
				self.publish(server_subject(&self.state.subject), message)
					.await;
			},
			Message::Ack { .. }
			| Message::Announce
			| Message::Cancel { .. }
			| Message::Heartbeat { .. }
			| Message::Request { .. } => (),
		}
	}

	/// Signal acknowledged requests to retry through their retry loops when the current attempt is lost or replaced.
	fn retry_acknowledged(&mut self) {
		for request in self.state.requests.values_mut() {
			if !request.acknowledged {
				continue;
			}
			request.acknowledged = false;
			if let Some(sender) = request.sender.take() {
				sender.send_replace(Output::Retry);
			}
		}
	}

	/// Resend active unacknowledged requests immediately after a server starts or a new attempt is established.
	async fn resend_unacknowledged(&mut self) {
		let ids = self
			.state
			.requests
			.iter()
			.filter(|(_, request)| {
				!request.acknowledged
					&& request
						.sender
						.as_ref()
						.is_some_and(|sender| !sender.is_closed())
			})
			.map(|(id, _)| id.clone())
			.collect::<Vec<_>>();
		let timeout = self.options.publish_timeout();
		let future = async {
			for id in ids {
				self.send_request(&id).await;
			}
		};
		tokio::time::timeout(timeout, future).await.ok();
	}

	/// Send a request under the current attempt, or without one, so that the server establishes the attempt.
	async fn send_request(&mut self, id: &str) {
		let attempt = self
			.state
			.attempt
			.as_ref()
			.map(|attempt| attempt.id.clone());
		let now = Instant::now();
		let request = self.state.requests.get_mut(id).unwrap();
		match &attempt {
			Some(attempt) => {
				request.attempts.insert(attempt.clone());
			},
			None => {
				request.sent_without_attempt = true;
			},
		}
		request.sent_at = now;
		let message = Message::Request {
			attempt: attempt.clone(),
			client: self.state.client.clone(),
			id: id.to_owned(),
			request: request.bytes.clone(),
		};
		self.publish(server_subject(&self.state.subject), message)
			.await;
		let request = &self.state.requests[id];
		let event = Event::RequestSent {
			attempt: attempt.as_deref(),
			id,
			request: request.request.as_ref(),
		};
		self.observer.observe(event).await;
	}

	/// Cancel a request under each attempt it was sent under, and under the client's attempt at the server if it was sent without one.
	async fn cancel(&self, id: &str, attempts: BTreeSet<String>, sent_without_attempt: bool) {
		let attempts = attempts
			.into_iter()
			.map(Some)
			.chain(sent_without_attempt.then_some(None));
		for attempt in attempts {
			let message = Message::Cancel {
				attempt,
				client: self.state.client.clone(),
				id: id.to_owned(),
			};
			self.publish(server_subject(&self.state.subject), message)
				.await;
		}
	}

	fn fail(&mut self, error: &Error) {
		for (_, request) in std::mem::take(&mut self.state.requests) {
			if let Some(sender) = request.sender {
				sender.send_replace(Output::Ready(Err(error.clone())));
			}
		}
	}

	/// Remove this client if it is idle, unless a command arrived for it.
	fn remove_idle(&self, commands: &mpsc::UnboundedReceiver<Command<Req>>) -> bool {
		let mut subjects = self.subjects.lock().unwrap();
		if !commands.is_empty() {
			return false;
		}
		if subjects
			.get(&self.state.subject)
			.is_some_and(|connection| connection.id == self.state.client)
		{
			subjects.remove(&self.state.subject);
		}
		true
	}

	async fn publish(&self, subject: String, message: Message) {
		tokio::time::timeout(
			self.options.publish_timeout(),
			self.messenger.publish(subject, message),
		)
		.await
		.ok();
	}
}

impl Drop for Route {
	fn drop(&mut self) {
		self.pool
			.routes
			.lock()
			.unwrap()
			.senders
			.remove(&self.client);
	}
}

impl<Req> Drop for CancelGuard<Req> {
	fn drop(&mut self) {
		if let Some(connection) = self.connection.take() {
			connection
				.sender
				.send(Command::Cancel(self.id.clone()))
				.ok();
		}
	}
}
