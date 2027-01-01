use {
	dashmap::DashMap,
	futures::{StreamExt as _, TryFutureExt as _, TryStreamExt as _, stream::BoxStream},
	std::{
		marker::PhantomData,
		pin::Pin,
		sync::{
			Arc,
			atomic::{AtomicU64, Ordering},
		},
		task::{Context, Poll},
		time::Duration,
	},
	tangram_client::prelude::*,
};

pub mod runner;
mod sandbox;
#[cfg(test)]
mod tests;

pub mod accept;
pub mod requests;

// Acknowledgements confirm receipt only. Requests remain pending until a response; reconnects replay them with the same IDs. Responses retry until acknowledged.
pub trait Input<O> {
	fn kind(&self) -> InputKind<'_>;

	fn create_ack_message(id: String) -> O;

	fn priority(&self) -> Priority {
		Priority::High
	}
}

pub enum InputKind<'a> {
	Ack { id: &'a str },
	Message { id: Option<&'a str> },
	Response { id: &'a str },
}

pub trait Output {
	fn id(&self) -> Option<&str>;

	fn is_request(&self) -> bool {
		false
	}
}

pub struct Stream<I, O> {
	inbox: Arc<DashMap<String, ()>>,
	inbox_time_to_live: Duration,
	inner: BoxStream<'static, tg::Result<tg::control::Event<I>>>,
	send_tasks: [tokio::task::JoinHandle<()>; 2],
	sender: Sender<I, O>,
}

pub struct Sender<I, O> {
	inbox: Arc<DashMap<String, ()>>,
	inner_high: tokio::sync::mpsc::Sender<Box<O>>,
	inner_low: tokio::sync::mpsc::Sender<Box<O>>,
	notify: Arc<tokio::sync::Notify>,
	outbox: Arc<DashMap<String, OutboxEntry<O>>>,
	outbox_time_to_live: Option<Duration>,
	responses: Arc<DashMap<String, tokio::sync::oneshot::Sender<I>>>,
	sequence: Arc<AtomicU64>,
}

pub struct Response<I, O> {
	id: String,
	receiver: tokio::sync::oneshot::Receiver<I>,
	sender: Sender<I, O>,
}

#[derive(Clone)]
struct OutboxEntry<O> {
	acknowledged: bool,
	message: O,
	priority: Priority,
	sequence: u64,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Priority {
	High,
	Low,
}

pub struct Options {
	pub retry: tangram_futures::retry::Options,
	pub timeout: Duration,
}

pub struct StreamOptions {
	pub inbox_time_to_live: Duration,
	pub outbox_time_to_live: Option<Duration>,
	pub retry: tangram_futures::retry::Options,
}

pub struct SendControlRequestArg<I, O, Response, AckFn, IsAckFn, ResponseFn> {
	pub ack: AckFn,

	pub client_subject: String,

	/// Each item of this stream sends the request again if no holder has acknowledged it, because the item may have a new holder. While the stream is present, the retries are not spent, because the caller decides when to stop waiting for a holder.
	pub resend: Option<futures::stream::BoxStream<'static, ()>>,

	pub is_ack: IsAckFn,

	pub marker: PhantomData<fn() -> (I, Response)>,
	pub options: Options,

	pub request: O,

	/// Get the ID of a response and either the response or the reason to send the request again, such as from a server that does not hold the request's item or that holds it but cannot act on the request until the item starts. The request is sent again after a retry unless a holder answers first.
	pub response: ResponseFn,

	pub server_subject: String,
}

pub enum ReceiveControlRequestOutput<Response> {
	Ack,
	Response {
		id: String,
		response: Response,
	},
	Retry {
		id: String,
		retry: tg::control::Retry,
	},
}

#[must_use]
pub fn id() -> String {
	tg::id::ENCODING.encode(uuid::Uuid::now_v7().as_bytes())
}

pub fn priority_stream<T>(
	receiver_high: tokio::sync::mpsc::Receiver<T>,
	receiver_low: tokio::sync::mpsc::Receiver<T>,
) -> BoxStream<'static, T>
where
	T: Send + 'static,
{
	let stream_high = tokio_stream::wrappers::ReceiverStream::new(receiver_high);
	let stream_low = tokio_stream::wrappers::ReceiverStream::new(receiver_low);
	let stream = futures::stream::select_with_strategy(stream_high, stream_low, |(): &mut ()| {
		futures::stream::PollNext::Left
	});

	stream.boxed()
}

#[must_use]
pub fn stream_options(config: &tangram_server_config::Control) -> StreamOptions {
	StreamOptions {
		inbox_time_to_live: config.stream_inbox_time_to_live,
		outbox_time_to_live: None,
		retry: config.stream_retry.clone().into(),
	}
}

impl<I, O> Stream<I, O>
where
	I: Input<O> + Send + 'static,
	O: Output + Clone + Send + Sync + 'static,
{
	#[must_use]
	pub fn new(
		stream: BoxStream<'static, tg::Result<I>>,
		sender: tokio::sync::mpsc::Sender<Box<O>>,
		options: StreamOptions,
	) -> Self {
		Self::new_with_priorities(stream, sender.clone(), sender, options)
	}

	pub(crate) fn new_with_priorities(
		stream: BoxStream<'static, tg::Result<I>>,
		sender_high: tokio::sync::mpsc::Sender<Box<O>>,
		sender_low: tokio::sync::mpsc::Sender<Box<O>>,
		options: StreamOptions,
	) -> Self {
		let stream = stream.map_ok(tg::control::Event::Message).boxed();
		Self::new_reconnecting_with_priorities(stream, sender_high, sender_low, options)
	}

	#[must_use]
	pub fn new_reconnecting(
		stream: BoxStream<'static, tg::Result<tg::control::Event<I>>>,
		sender: tokio::sync::mpsc::Sender<Box<O>>,
		options: StreamOptions,
	) -> Self {
		Self::new_reconnecting_with_priorities(stream, sender.clone(), sender, options)
	}

	pub(crate) fn new_reconnecting_with_priorities(
		stream: BoxStream<'static, tg::Result<tg::control::Event<I>>>,
		sender_high: tokio::sync::mpsc::Sender<Box<O>>,
		sender_low: tokio::sync::mpsc::Sender<Box<O>>,
		options: StreamOptions,
	) -> Self {
		let StreamOptions {
			inbox_time_to_live,
			outbox_time_to_live,
			retry,
		} = options;
		let inbox = Arc::new(DashMap::new());
		let sender = Sender {
			inbox: inbox.clone(),
			inner_high: sender_high,
			inner_low: sender_low,
			notify: Arc::new(tokio::sync::Notify::new()),
			outbox: Arc::new(DashMap::new()),
			outbox_time_to_live,
			responses: Arc::new(DashMap::new()),
			sequence: Arc::new(AtomicU64::new(0)),
		};
		let send_tasks = [Priority::High, Priority::Low].map(|priority| {
			let retry = retry.clone();
			let sender = sender.clone();
			tokio::spawn(async move {
				let mut retries = std::pin::pin!(tangram_futures::retry::stream(retry));
				while retries.next().await.is_some() {
					for message in sender.messages(priority) {
						if sender.send_inner(message, priority).await.is_err() {
							return;
						}
					}
				}
			})
		});
		Self {
			inbox,
			inbox_time_to_live,
			inner: stream,
			send_tasks,
			sender,
		}
	}

	pub async fn recv_with_ack(&mut self) -> tg::Result<Option<I>> {
		loop {
			match self.recv_event_with_ack().await? {
				Some(tg::control::Event::Message(message)) => return Ok(Some(message)),
				Some(tg::control::Event::Reconnect) => {},
				None => return Ok(None),
			}
		}
	}

	pub(crate) async fn recv_event_with_ack(
		&mut self,
	) -> tg::Result<Option<tg::control::Event<I>>> {
		loop {
			let Some(event) = self.recv_event_without_ack().await? else {
				return Ok(None);
			};
			let message = match event {
				tg::control::Event::Message(message) => message,
				tg::control::Event::Reconnect => return Ok(Some(event)),
			};
			match message.kind() {
				InputKind::Ack { .. } => {},
				InputKind::Message { id } => {
					if let Some(id) = id {
						let priority = self.input_priority(&message);
						self.acknowledge_with_priority(id.to_owned(), priority)
							.await?;
					}
					return Ok(Some(tg::control::Event::Message(message)));
				},
				InputKind::Response { id } => {
					let id = id.to_owned();
					let priority = self.input_priority(&message);
					self.sender
						.send_with_priority(I::create_ack_message(id.clone()), priority)
						.await?;
					self.sender.remove(&id);
					if let Some((_, sender)) = self.sender.responses.remove(&id) {
						sender.send(message).ok();
					} else {
						return Ok(Some(tg::control::Event::Message(message)));
					}
				},
			}
		}
	}

	pub async fn recv_without_ack(&mut self) -> tg::Result<Option<I>> {
		loop {
			match self.recv_event_without_ack().await? {
				Some(tg::control::Event::Message(message)) => return Ok(Some(message)),
				Some(tg::control::Event::Reconnect) => {},
				None => return Ok(None),
			}
		}
	}

	async fn recv_event_without_ack(&mut self) -> tg::Result<Option<tg::control::Event<I>>> {
		loop {
			let Some(event) = self.inner.try_next().await? else {
				return Ok(None);
			};
			let message = match event {
				tg::control::Event::Message(message) => message,
				tg::control::Event::Reconnect => {
					// Receipt acknowledgements apply only to the previous connection.
					for mut entry in self.sender.outbox.iter_mut() {
						entry.acknowledged = false;
					}
					return Ok(Some(tg::control::Event::Reconnect));
				},
			};
			match message.kind() {
				InputKind::Ack { id } => {
					if self.sender.acknowledge(id) && self.inbox.contains_key(id) {
						let id = id.to_owned();
						let inbox = self.inbox.clone();
						let time_to_live = self.inbox_time_to_live;
						tokio::spawn(async move {
							tokio::time::sleep(time_to_live).await;
							inbox.remove(&id);
						});
					}
					return Ok(Some(tg::control::Event::Message(message)));
				},
				InputKind::Message { id } => {
					let Some(id) = id else {
						return Ok(Some(tg::control::Event::Message(message)));
					};
					if !self.inbox.contains_key(id) {
						return Ok(Some(tg::control::Event::Message(message)));
					}
					let priority = self.input_priority(&message);
					self.sender.try_send_untracked_with_priority(
						I::create_ack_message(id.to_owned()),
						priority,
					);
				},
				InputKind::Response { id } => {
					if !self.sender.responses.contains_key(id) {
						self.sender.remove(id);
					}
					return Ok(Some(tg::control::Event::Message(message)));
				},
			}
		}
	}

	pub fn acknowledge_now(&mut self, id: String) {
		self.sender
			.try_send_untracked(I::create_ack_message(id.clone()));
		self.inbox.insert(id, ());
	}

	pub async fn acknowledge(&mut self, id: String) -> tg::Result<()> {
		self.acknowledge_with_priority(id, Priority::High).await
	}

	pub(crate) async fn acknowledge_with_priority(
		&mut self,
		id: String,
		priority: Priority,
	) -> tg::Result<()> {
		self.sender
			.send_with_priority(I::create_ack_message(id.clone()), priority)
			.await?;
		self.inbox.insert(id, ());

		Ok(())
	}

	fn input_priority(&self, message: &I) -> Priority {
		match message.kind() {
			InputKind::Ack { .. } | InputKind::Message { id: None } => message.priority(),
			InputKind::Message { id: Some(id) } | InputKind::Response { id } => self
				.sender
				.priority(id)
				.unwrap_or_else(|| message.priority()),
		}
	}

	#[must_use]
	pub fn sender(&self) -> Sender<I, O> {
		self.sender.clone()
	}
}

impl<I, O> Sender<I, O>
where
	I: Send + 'static,
	O: Output + Clone + Send + Sync + 'static,
{
	/// Get whether two senders send on the same stream.
	#[must_use]
	pub fn same(&self, other: &Self) -> bool {
		Arc::ptr_eq(&self.outbox, &other.outbox)
	}

	pub fn try_send_untracked(&self, message: O) {
		self.try_send_untracked_with_priority(message, Priority::High);
	}

	fn try_send_untracked_with_priority(&self, message: O, priority: Priority) {
		let sender = match priority {
			Priority::High => &self.inner_high,
			Priority::Low => &self.inner_low,
		};
		sender.try_send(Box::new(message)).ok();
	}

	pub fn send_now(&self, message: O) {
		self.insert(&message, Priority::High);
		self.try_send_untracked(message);
	}

	pub async fn send(&self, message: O) -> tg::Result<()> {
		self.send_with_priority(message, Priority::High).await
	}

	async fn send_with_priority(&self, message: O, priority: Priority) -> tg::Result<()> {
		self.insert(&message, priority);
		self.send_inner(message, priority).await?;
		Ok(())
	}

	fn insert(&self, message: &O, priority: Priority) {
		let id = message.id().map(str::to_owned);
		if let Some(id) = &id {
			let entry = OutboxEntry {
				acknowledged: false,
				message: message.clone(),
				priority,
				sequence: self.sequence.fetch_add(1, Ordering::Relaxed),
			};
			let previous = self.outbox.insert(id.clone(), entry);
			if previous.is_none()
				&& let Some(time_to_live) = self.outbox_time_to_live
			{
				let id = id.clone();
				let inbox = self.inbox.clone();
				let notify = self.notify.clone();
				let outbox = self.outbox.clone();
				tokio::spawn(async move {
					tokio::time::sleep(time_to_live).await;
					if outbox.remove(&id).is_some() {
						inbox.remove(&id);
						if outbox.is_empty() {
							notify.notify_waiters();
						}
					}
				});
			}
		}
	}

	fn send_inner(
		&self,
		message: O,
		priority: Priority,
	) -> impl Future<Output = tg::Result<()>> + Send {
		let id = message.id().map(str::to_owned);
		let sender = match priority {
			Priority::High => &self.inner_high,
			Priority::Low => &self.inner_low,
		};
		sender.send(Box::new(message)).map_err(move |_| {
			if let Some(id) = id {
				self.remove(&id);
			}
			tg::error!("failed to send the control message")
		})
	}

	pub async fn request(&self, message: O, priority: Priority) -> tg::Result<Response<I, O>> {
		let id = message
			.id()
			.filter(|_| message.is_request())
			.ok_or_else(|| tg::error!("expected a control request"))?
			.to_owned();
		let (sender, receiver) = tokio::sync::oneshot::channel();
		self.responses.insert(id.clone(), sender);
		let response = Response {
			id,
			receiver,
			sender: self.clone(),
		};
		self.send_with_priority(message, priority).await?;
		Ok(response)
	}

	fn acknowledge(&self, id: &str) -> bool {
		if let Some(mut entry) = self.outbox.get_mut(id)
			&& entry.message.is_request()
		{
			entry.acknowledged = true;
			return false;
		}
		self.remove(id)
	}

	pub(crate) fn remove(&self, id: &str) -> bool {
		let removed = self.outbox.remove(id).is_some();
		if removed && self.outbox.is_empty() {
			self.notify.notify_waiters();
		}
		removed
	}

	#[cfg(test)]
	pub(crate) async fn wait_for_empty(&self) {
		loop {
			let notified = self.notify.notified();
			if self.outbox.is_empty() {
				return;
			}
			notified.await;
		}
	}

	fn priority(&self, id: &str) -> Option<Priority> {
		self.outbox.get(id).map(|entry| entry.priority)
	}

	fn messages(&self, priority: Priority) -> Vec<O> {
		let mut messages = self
			.outbox
			.iter()
			.filter(|entry| !entry.value().acknowledged && entry.value().priority == priority)
			.map(|entry| (entry.value().sequence, entry.value().message.clone()))
			.collect::<Vec<_>>();
		messages.sort_unstable_by_key(|(sequence, _)| *sequence);
		messages.into_iter().map(|(_, message)| message).collect()
	}
}

impl<I, O> Drop for Stream<I, O> {
	fn drop(&mut self) {
		self.sender.responses.clear();
		for task in &self.send_tasks {
			task.abort();
		}
	}
}

impl<I, O> Clone for Sender<I, O> {
	fn clone(&self) -> Self {
		Self {
			inbox: self.inbox.clone(),
			inner_high: self.inner_high.clone(),
			inner_low: self.inner_low.clone(),
			notify: self.notify.clone(),
			outbox: self.outbox.clone(),
			outbox_time_to_live: self.outbox_time_to_live,
			responses: self.responses.clone(),
			sequence: self.sequence.clone(),
		}
	}
}

impl<I, O> Future for Response<I, O> {
	type Output = Result<I, tokio::sync::oneshot::error::RecvError>;

	fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		Pin::new(&mut self.receiver).poll(cx)
	}
}

impl<I, O> Drop for Response<I, O> {
	fn drop(&mut self) {
		self.sender.responses.remove(&self.id);
		if self.sender.outbox.remove(&self.id).is_some() && self.sender.outbox.is_empty() {
			self.sender.notify.notify_waiters();
		}
	}
}
