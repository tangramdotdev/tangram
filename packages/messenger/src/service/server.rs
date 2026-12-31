use {
	super::{Error, Event, Message, Observer, Options, announce_subject, server_subject},
	crate::{Messenger, Payload},
	bytes::Bytes,
	futures::{StreamExt as _, stream::BoxStream},
	std::{
		collections::{BTreeMap, BTreeSet},
		marker::PhantomData,
		sync::Arc,
	},
	tokio::{
		sync::{mpsc, watch},
		time::{Instant, MissedTickBehavior, interval},
	},
};

/// The server end of a service, which yields the incoming requests. Stopping it stops answering new requests and drains the responses, and clients retry their requests with the next server that starts on the same subject.
pub struct Server<Req, Res> {
	shared: Arc<Shared<Req, Res>>,
}

/// The handle with which the server answers a request.
pub struct Reply<Res> {
	attempt: String,
	cancelled: watch::Receiver<bool>,
	commands: mpsc::UnboundedSender<Command>,
	id: String,
	marker: PhantomData<fn(Res)>,
}

/// The server's attempts and responses, which a server that is stopping waits on.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Status {
	/// The number of live attempts.
	pub attempts: usize,

	/// The number of responses that have not been acknowledged.
	pub unacknowledged: usize,
}

/// The state that the clones of a server share. Dropping it aborts the server's task.
struct Shared<Req, Res> {
	finished: watch::Receiver<bool>,
	incoming: tokio::sync::Mutex<mpsc::UnboundedReceiver<(Req, Reply<Res>)>>,
	status: watch::Receiver<Status>,
	stop: watch::Sender<bool>,
	task: tokio::task::AbortHandle,
}

enum Command {
	Decline {
		attempt: String,
		id: String,
	},
	Acknowledge {
		attempt: String,
		id: String,
	},
	Respond {
		attempt: String,
		id: String,
		response: Bytes,
	},
}

struct Task<Req, Res, M> {
	publications: tokio::task::JoinSet<()>,
	commands: mpsc::UnboundedSender<Command>,
	incoming: Option<mpsc::UnboundedSender<(Req, Reply<Res>)>>,
	messenger: M,
	observer: Arc<dyn Observer<Req>>,
	options: Options,
	state: State,
	status: watch::Sender<Status>,
}

#[derive(Default)]
struct State {
	attempts: BTreeMap<String, Attempt>,
	clients: BTreeMap<String, String>,
	retries: BTreeSet<(Instant, String, String)>,
}

struct Attempt {
	cancelled: BTreeMap<String, Instant>,
	client: String,
	entries: BTreeMap<String, Entry>,
	expires_at: Instant,
}

struct Entry {
	/// When the client acknowledged the response.
	acknowledged_at: Option<Instant>,

	cancelled: Option<watch::Sender<bool>>,

	/// Whether the server acknowledged the request.
	received: bool,

	response: Option<Message>,

	/// The number of times the response has been resent.
	retry_attempt: u64,

	/// When to resend an unacknowledged response.
	retry_at: Option<Instant>,
}

impl<Req, Res> Server<Req, Res>
where
	Req: Payload,
	Res: Payload,
{
	/// Start answering requests on a subject. The server announces itself, so that clients that arrived before it resend their requests immediately.
	pub async fn start<M>(
		messenger: &M,
		subject: impl Into<String>,
		options: Options,
		observer: Arc<dyn Observer<Req>>,
	) -> Result<Self, Error>
	where
		M: Messenger + Clone + Send + Sync + 'static,
	{
		// Validate the options.
		options.validate()?;

		// Subscribe to the clients before announcing, so that no request resent in response to the announcement is missed.
		let subject = subject.into();
		let messages = messenger
			.subscribe::<Message>(server_subject(&subject))
			.await
			.map_err(Error::messenger)?
			.boxed();
		messenger
			.publish(announce_subject(&subject), Message::Announce)
			.await
			.map_err(Error::messenger)?;

		// Spawn the task that answers heartbeats, deduplicates requests, resends responses, and expires attempts.
		let (incoming_sender, incoming) = mpsc::unbounded_channel();
		let (command_sender, commands) = mpsc::unbounded_channel();
		let (status_sender, status) = watch::channel(Status::default());
		let (stop, stopped) = watch::channel(false);
		let (finished_sender, finished) = watch::channel(false);
		let task = Task {
			publications: tokio::task::JoinSet::new(),
			commands: command_sender,
			incoming: Some(incoming_sender),
			messenger: messenger.clone(),
			observer,
			options,
			state: State::default(),
			status: status_sender,
		};
		let task = tokio::spawn(async move {
			task.run(messages, commands, stopped).await;
			finished_sender.send_replace(true);
		});
		let shared = Shared {
			finished,
			incoming: tokio::sync::Mutex::new(incoming),
			status,
			stop,
			task: task.abort_handle(),
		};
		let server = Self {
			shared: Arc::new(shared),
		};

		Ok(server)
	}

	/// Get the next request, or `None` once the server stops.
	pub async fn next(&self) -> Option<(Req, Reply<Res>)> {
		self.shared.incoming.lock().await.recv().await
	}

	/// Get the server's attempts and responses.
	#[must_use]
	pub fn status(&self) -> Status {
		*self.shared.status.borrow()
	}

	/// Stop answering new requests, and finish once the responses are acknowledged or the attempt ttl elapses.
	pub fn stop(&self) {
		self.shared.stop.send_replace(true);
	}

	/// Wait for the server to finish.
	pub async fn wait(&self) {
		let mut finished = self.shared.finished.clone();
		finished.wait_for(|finished| *finished).await.ok();
	}
}

impl<Res: Payload> Reply<Res> {
	/// Acknowledge the request without responding, so that the client stops resending it and waits for the response.
	pub fn acknowledge(&self) {
		let command = Command::Acknowledge {
			attempt: self.attempt.clone(),
			id: self.id.clone(),
		};
		self.commands.send(command).ok();
	}

	/// Check whether the client has cancelled the request or its attempt has expired.
	#[must_use]
	pub fn is_cancelled(&self) -> bool {
		*self.cancelled.borrow() || self.cancelled.has_changed().is_err()
	}

	/// Send the response. The server resends it until the client acknowledges it. Fail if the response cannot be serialized.
	pub fn send(self, response: &Res) -> Result<(), Error> {
		let response = response.serialize().map_err(Error::messenger)?;
		let command = Command::Respond {
			attempt: self.attempt.clone(),
			id: self.id.clone(),
			response,
		};
		self.commands.send(command).ok();
		Ok(())
	}
}

impl<Res> Drop for Reply<Res> {
	fn drop(&mut self) {
		self.commands
			.send(Command::Decline {
				attempt: self.attempt.clone(),
				id: self.id.clone(),
			})
			.ok();
	}
}
impl<Req, Res, M> Task<Req, Res, M>
where
	Req: Payload,
	Res: Payload,
	M: Messenger + Clone + Send + Sync + 'static,
{
	async fn run(
		mut self,
		mut messages: BoxStream<'static, Result<crate::Message<Message>, crate::Error>>,
		mut commands: mpsc::UnboundedReceiver<Command>,
		mut stop: watch::Receiver<bool>,
	) {
		let mut expire = interval(self.options.heartbeat_interval);
		expire.set_missed_tick_behavior(MissedTickBehavior::Skip);
		let mut stopping_at = None;
		loop {
			let next_retry = self.next_retry_at();
			tokio::select! {
				() = async { stop.wait_for(|stop| *stop).await.ok(); }, if stopping_at.is_none() => {
					// Stop delivering new requests, and drain the responses for at most the attempt ttl.
					stopping_at = Some(Instant::now() + self.options.attempt_time_to_live);
					self.incoming = None;
				},
				Some(_) = self.publications.join_next(), if !self.publications.is_empty() => {},
				message = messages.next() => {
					let Some(Ok(message)) = message else {
						break;
					};
					self.message(message.payload).await;
				},
				Some(command) = commands.recv() => {
					match command {
						Command::Decline { attempt, id } => {
							if let Some(owner) = self.state.attempts.get_mut(&attempt)
								&& owner.entries.get(&id).is_some_and(|entry| !entry.received && entry.response.is_none() && entry.acknowledged_at.is_none())
							{
								owner.entries.remove(&id);
							}
						},
						Command::Acknowledge { attempt, id } => self.acknowledge(attempt, id).await,
						Command::Respond { attempt, id, response } => self.respond(attempt, id, response).await,
					}
				},
				() = async { tokio::time::sleep_until(next_retry.unwrap()).await }, if next_retry.is_some() => {
					self.send_responses().await;
				},
				_ = expire.tick() => {
					self.expire();
				},
			}
			self.update_status();

			// Finish a stopping server once it has handled its pending responses and they are acknowledged, or once its deadline passes.
			if stopping_at.is_some_and(|deadline| {
				(commands.is_empty() && self.status.borrow().unacknowledged == 0)
					|| Instant::now() >= deadline
			}) {
				break;
			}
		}

		// Cancel the pending requests when the server stops.
		for attempt in std::mem::take(&mut self.state.attempts).into_values() {
			for entry in attempt.entries.into_values() {
				if let Some(cancelled) = entry.cancelled {
					cancelled.send_replace(true);
				}
			}
		}
	}

	async fn message(&mut self, message: Message) {
		match message {
			Message::Ack { attempt, id } => {
				if let Some(entry) = self
					.state
					.attempts
					.get_mut(&attempt)
					.and_then(|attempt| attempt.entries.get_mut(&id))
					&& entry.response.is_some()
				{
					entry.acknowledged_at = Some(Instant::now());
					entry.response = None;
					if let Some(time) = entry.retry_at {
						self.state
							.retries
							.remove(&(time, attempt.clone(), id.clone()));
					}
					entry.retry_at = None;
					let event = Event::ResponseAcknowledged {
						attempt: &attempt,
						id: &id,
					};
					self.observer.observe(event).await;
				}
			},
			Message::Cancel {
				attempt,
				client,
				id,
			} => {
				// Cancel a request that was sent without an attempt under the client's current attempt.
				let Some(attempt) = attempt.or_else(|| self.state.clients.get(&client).cloned())
				else {
					return;
				};
				let Some(entry) = self.state.attempts.get_mut(&attempt) else {
					return;
				};
				entry.cancelled.insert(id.clone(), Instant::now());
				if let Some(entry) = entry.entries.remove(&id) {
					if let Some(time) = entry.retry_at {
						self.state
							.retries
							.remove(&(time, attempt.clone(), id.clone()));
					}
					if let Some(cancelled) = entry.cancelled {
						cancelled.send_replace(true);
					}
				}
				let event = Event::Cancelled {
					attempt: &attempt,
					id: &id,
				};
				self.observer.observe(event).await;
			},
			Message::Heartbeat { client, id } => {
				self.heartbeat(client, id).await;
			},
			Message::Request {
				attempt,
				client,
				id,
				request,
			} => {
				self.request(attempt, client, id, request).await;
			},
			Message::Announce
			| Message::HeartbeatResponse { .. }
			| Message::RequestAck { .. }
			| Message::Response { .. } => (),
		}
	}

	async fn heartbeat(&mut self, client: String, id: String) {
		let time_to_live = self.options.attempt_time_to_live;
		let attempt = self.attempt(&client);

		// Answer a retransmitted heartbeat with its response, without extending the attempt again.
		let entry = self.state.attempts.get_mut(&attempt).unwrap();
		if let Some(previous) = entry.entries.get(&id) {
			if let Some(response) = previous.response.clone() {
				self.publish(&client, response).await;
			}
			return;
		}

		// Extend the attempt and respond.
		let now = Instant::now();
		entry.expires_at = now + time_to_live;
		let response = Message::HeartbeatResponse {
			attempt: attempt.clone(),
			id: id.clone(),
			time_to_live,
		};
		let delay = tangram_futures::retry::delay_for_attempt(1, &self.options.retry);
		let heartbeat = Entry {
			acknowledged_at: None,
			cancelled: None,
			received: true,
			response: Some(response.clone()),
			retry_attempt: 0,
			retry_at: Some(now + delay),
		};
		self.state
			.retries
			.insert((now + delay, attempt.clone(), id.clone()));
		entry.entries.insert(id.clone(), heartbeat);
		let event = Event::HeartbeatResponded {
			attempt: &attempt,
			client: &client,
			id: &id,
		};
		self.observer.observe(event).await;
		self.publish(&client, response).await;
	}

	async fn request(
		&mut self,
		attempt: Option<String>,
		client: String,
		id: String,
		request: Bytes,
	) {
		// Establish the client's attempt with a request sent without one, extending it because the request shows that the client is alive.
		let attempt = attempt.unwrap_or_else(|| {
			let attempt = self.attempt(&client);
			let entry = self.state.attempts.get_mut(&attempt).unwrap();
			entry.expires_at = Instant::now() + self.options.attempt_time_to_live;
			attempt
		});

		// Accept requests only under a live attempt of the client. A request under an unknown or expired attempt is retried when the client resends it under a new one.
		let Some(entry) = self.state.attempts.get(&attempt) else {
			return;
		};
		if entry.client != client || Instant::now() >= entry.expires_at {
			return;
		}
		if entry.cancelled.contains_key(&id) {
			return;
		}

		// Answer a retransmitted request with its response, or acknowledge it again if the server acknowledged it. A request that the server has not acknowledged yet is still being handled.
		if let Some(previous) = entry.entries.get(&id) {
			let message = match &previous.response {
				Some(response) => Some(response.clone()),
				None if previous.received => Some(Message::RequestAck {
					attempt: attempt.clone(),
					id: id.clone(),
					time_to_live: self.options.attempt_time_to_live,
				}),
				None => None,
			};
			if let Some(message) = message {
				self.publish(&client, message).await;
			}
			return;
		}

		// Deliver a new request to the server, which acknowledges it or responds, unless the server is stopping.
		let Some(incoming) = self.incoming.clone() else {
			return;
		};
		let Ok(request) = Req::deserialize(request) else {
			return;
		};
		let (cancelled_sender, cancelled) = watch::channel(false);
		let entry = Entry {
			acknowledged_at: None,
			cancelled: Some(cancelled_sender),
			received: false,
			response: None,
			retry_attempt: 0,
			retry_at: None,
		};
		self.state
			.attempts
			.get_mut(&attempt)
			.unwrap()
			.entries
			.insert(id.clone(), entry);
		let reply = Reply {
			attempt: attempt.clone(),
			cancelled,
			commands: self.commands.clone(),
			id: id.clone(),
			marker: PhantomData,
		};
		incoming.send((request, reply)).ok();
	}

	async fn acknowledge(&mut self, attempt: String, id: String) {
		let Some(entry) = self.state.attempts.get_mut(&attempt) else {
			return;
		};
		let client = entry.client.clone();
		let Some(entry) = entry.entries.get_mut(&id) else {
			return;
		};
		if entry.received || entry.response.is_some() {
			return;
		}
		entry.received = true;
		let message = Message::RequestAck {
			attempt,
			id,
			time_to_live: self.options.attempt_time_to_live,
		};
		self.publish(&client, message).await;
	}

	async fn respond(&mut self, attempt: String, id: String, response: Bytes) {
		let Some(entry) = self.state.attempts.get_mut(&attempt) else {
			return;
		};
		let client = entry.client.clone();
		let Some(entry) = entry.entries.get_mut(&id) else {
			return;
		};
		if entry.response.is_some() {
			return;
		}
		let message = Message::Response {
			attempt: attempt.clone(),
			id: id.clone(),
			response,
		};
		let delay = tangram_futures::retry::delay_for_attempt(1, &self.options.retry);
		entry.response = Some(message.clone());
		entry.retry_attempt = 0;
		let at = Instant::now() + delay;
		entry.retry_at = Some(at);
		self.state.retries.insert((at, attempt, id));
		self.publish(&client, message).await;
	}

	/// Find the client's attempt, replacing it if it expired, or create one.
	fn attempt(&mut self, client: &str) -> String {
		// Replace the client's attempt if it expired.
		if self
			.state
			.clients
			.get(client)
			.is_some_and(|attempt| Instant::now() >= self.state.attempts[attempt].expires_at)
		{
			self.expire();
		}

		// Find or create the client's attempt.
		if let Some(attempt) = self.state.clients.get(client) {
			return attempt.clone();
		}
		let attempt = super::id();
		let entry = Attempt {
			cancelled: BTreeMap::new(),
			client: client.to_owned(),
			entries: BTreeMap::new(),
			expires_at: Instant::now() + self.options.attempt_time_to_live,
		};
		self.state.attempts.insert(attempt.clone(), entry);
		self.state
			.clients
			.insert(client.to_owned(), attempt.clone());

		attempt
	}

	/// Expire the attempts whose clients stopped sending heartbeats, and the acknowledged responses.
	fn expire(&mut self) {
		let now = Instant::now();
		let time_to_live = self.options.attempt_time_to_live;
		self.state.attempts.retain(|owner, attempt| {
			attempt.cancelled.retain(|_, at| now < *at + time_to_live);
			attempt.entries.retain(|_, entry| {
				entry
					.acknowledged_at
					.is_none_or(|time| now < time + time_to_live)
			});
			let alive = now < attempt.expires_at;
			if !alive {
				for (id, entry) in &attempt.entries {
					if let Some(at) = entry.retry_at {
						self.state.retries.remove(&(at, owner.clone(), id.clone()));
					}
					if let Some(cancelled) = &entry.cancelled {
						cancelled.send_replace(true);
					}
				}
			}
			alive
		});
		let attempts = &self.state.attempts;
		self.state
			.clients
			.retain(|_, attempt| attempts.contains_key(attempt));
	}

	fn next_retry_at(&self) -> Option<Instant> {
		self.state.retries.first().map(|key| key.0)
	}
	async fn send_responses(&mut self) {
		let now = Instant::now();
		for _ in 0..64 {
			if self.next_retry_at().is_none_or(|at| at > now) {
				break;
			}
			let (_, owner, id) = self.state.retries.pop_first().unwrap();
			let attempt = self.state.attempts.get_mut(&owner).unwrap();
			let client = attempt.client.clone();
			let entry = attempt.entries.get_mut(&id).unwrap();
			entry.retry_attempt = entry.retry_attempt.saturating_add(1);
			let at = Instant::now()
				+ tangram_futures::retry::delay_for_attempt(
					entry.retry_attempt,
					&self.options.retry,
				);
			entry.retry_at = Some(at);
			self.state.retries.insert((at, owner, id));
			let message = entry.response.clone().unwrap();
			self.publish(&client, message).await;
		}
	}
	fn update_status(&self) {
		let unacknowledged = self.state.retries.len();
		let status = Status {
			attempts: self.state.attempts.len(),
			unacknowledged,
		};
		self.status.send_if_modified(|current| {
			let modified = *current != status;
			*current = status;
			modified
		});
	}

	/// Publish a message to a client, whose identity is the subject that its responses are published to.
	async fn publish(&mut self, client: &str, message: Message) {
		if self.publications.len() >= 64 {
			self.publications.join_next().await;
		}
		let timeout = self.options.publish_timeout();
		let client = client.to_owned();
		let messenger = self.messenger.clone();
		self.publications.spawn(async move {
			tokio::time::timeout(timeout, messenger.publish(client, message))
				.await
				.ok();
		});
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
