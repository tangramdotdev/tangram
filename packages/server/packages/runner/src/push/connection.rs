use {
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream::FuturesUnordered},
	std::{
		cmp::{Ordering, Reverse},
		collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque},
		ops::ControlFlow,
		sync::{
			Arc, Mutex,
			atomic::{AtomicBool, Ordering as AtomicOrdering},
		},
	},
	tangram_client::prelude::*,
	tangram_index::runner::push::Priority,
	tangram_server_core::{Server, Session},
	tokio::sync::{Notify, mpsc, oneshot},
	tokio_stream::wrappers::ReceiverStream,
};

const HIGH_PRIORITY_LIMIT: usize = 4_096;
const SCOPE_PRUNE_THRESHOLD: usize = 65_536;

pub(super) struct Connection {
	location: tg::Location,
	notify: Notify,
	pending: Mutex<BinaryHeap<Reverse<Entry>>>,
	promoted: Mutex<VecDeque<Entry>>,
	runner: tg::runner::Id,
	server: Server,
	stopped: AtomicBool,
}

pub(super) struct Entry {
	pub(super) done: Option<oneshot::Sender<tg::Result<()>>>,
	pub(super) priority: Priority,
	pub(super) push: tangram_index::runner::push::Push,
	pub(super) sequence: u64,
	pub(super) session: Option<Session>,
	pub(super) started: bool,
}

#[derive(Default)]
struct SessionState {
	high_priority_objects: Mutex<HashSet<(tg::object::Id, Option<tg::Principal>)>>,
	in_flight_entries: Mutex<HashMap<u64, InFlightEntry>>,
	in_flight_roots: Mutex<HashMap<u64, u64>>,
	scope: Mutex<HashMap<tg::object::Id, Vec<ObjectScope>, tg::id::BuildHasher>>,
	transfer_closed: AtomicBool,
	transfer_notify: Notify,
	transfer_queue: Mutex<TransferQueue>,
}

struct InFlightEntry {
	entry: Entry,
	error: Option<tg::Error>,
	local_session: Session,
	remaining_roots: usize,
	root_local_tokens: tg::authorization::tokens::Entry,
}

#[derive(Clone)]
struct ObjectScope {
	all_tokens: tg::authorization::Tokens,
	entry_sequence: u64,
	local_tokens: tg::authorization::tokens::Entry,
	session: Session,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct TransferKey {
	id: tg::object::Id,
	principal: Option<tg::Principal>,
}

struct TransferItem {
	id: tg::object::Id,
	principal: Option<tg::Principal>,
	stored: bool,
}

#[derive(Default)]
struct TransferQueue {
	high: VecDeque<TransferKey>,
	high_map: HashMap<TransferKey, bool>,
	normal: VecDeque<TransferKey>,
	normal_map: HashMap<TransferKey, bool>,
}

impl Connection {
	#[must_use]
	pub(super) fn new(server: Server, runner: tg::runner::Id, location: tg::Location) -> Arc<Self> {
		Arc::new(Self {
			location,
			notify: Notify::new(),
			pending: Mutex::new(BinaryHeap::new()),
			promoted: Mutex::new(VecDeque::new()),
			runner,
			server,
			stopped: AtomicBool::new(false),
		})
	}

	pub(super) fn enqueue(&self, entry: Entry) {
		{
			let mut pending = self.pending.lock().unwrap();
			if self.is_stopped() {
				return;
			}
			pending.push(Reverse(entry));
		}
		self.notify.notify_one();
	}

	pub(super) fn stop(&self) {
		self.stopped.store(true, AtomicOrdering::Relaxed);
		self.promoted.lock().unwrap().clear();
		self.pending.lock().unwrap().clear();
		self.notify.notify_waiters();
	}

	pub(super) async fn run(self: Arc<Self>) {
		let retry = &self.server.config.process.push_retry;
		let mut delay = retry.backoff;
		while !self.is_stopped() {
			// Wait until at least one push entry is pending before opening a connection.
			if !self.wait_for_pending().await {
				break;
			}

			match self.run_session().await {
				Ok(()) => {
					delay = retry.backoff;
				},
				Err(error) => {
					if self.is_stopped() {
						break;
					}
					tracing::warn!(
						error = %error.trace(),
						location = %self.location,
						runner = %self.runner,
						"the runner push sync disconnected; reconnecting"
					);
					tangram_server_core::checkpoint!(self.server, "push.attempt.failed").await;
					tokio::time::sleep(delay).await;
					delay = delay.saturating_mul(2).min(retry.max_delay);
				},
			}
		}
	}

	fn is_stopped(&self) -> bool {
		self.stopped.load(AtomicOrdering::Relaxed) || self.server.shutdown.borrow().is_some()
	}

	fn has_pending(&self) -> bool {
		!self.promoted.lock().unwrap().is_empty() || !self.pending.lock().unwrap().is_empty()
	}

	async fn wait_for_pending(&self) -> bool {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if self.is_stopped() {
				return false;
			}
			if self.has_pending() {
				return true;
			}
			notified.await;
		}
	}

	fn pop_pending(&self) -> Option<Entry> {
		if let Some(entry) = self.promoted.lock().unwrap().pop_front() {
			return Some(entry);
		}
		self.pending
			.lock()
			.unwrap()
			.pop()
			.map(|Reverse(entry)| entry)
	}

	fn promote_pending(
		&self,
		id: &tg::object::Id,
		principal: Option<&tg::Principal>,
		state: &SessionState,
	) {
		state.mark_high_priority(id.clone(), principal.cloned());
		let mut matched = Vec::new();
		{
			let mut pending = self.pending.lock().unwrap();
			if pending.is_empty() {
				return;
			}
			let mut remaining = BinaryHeap::with_capacity(pending.len());
			while let Some(Reverse(entry)) = pending.pop() {
				let principal_matches = principal
					.is_none_or(|expected| entry.push.principal.as_ref() == Some(expected));
				let object_matches = entry.push.objects.iter().any(|object| &object.node == id);
				if principal_matches && object_matches {
					matched.push(entry);
				} else {
					remaining.push(Reverse(entry));
				}
			}
			*pending = remaining;
		}
		if !matched.is_empty() {
			let mut promoted = self.promoted.lock().unwrap();
			promoted.extend(matched);
			drop(promoted);
			self.notify.notify_one();
		}
	}

	async fn run_session(self: &Arc<Self>) -> tg::Result<()> {
		tangram_server_core::checkpoint!(self.server, "runner.push.connect").await;

		// Open the long-lived runner push sync before announcing any root so the remote's sync service is already subscribed.
		let runner_session = super::Queue::resumed_session(&self.server, &self.runner);
		let capacity = self.server.config.sync.push_channel_capacity;
		let (outgoing_sender, outgoing_receiver) =
			mpsc::channel::<tg::Result<tg::sync::Message>>(capacity);
		let arg = tg::sync::Arg {
			eager: false,
			location: Some(self.location.clone().into()),
			peer: Some(tg::Location::Local(tg::location::Local::default())),
			sync: Some(tg::sync::Join::Runner(self.runner.clone())),
			..Default::default()
		};
		let inner_arg = tangram_server_core::sync::InnerArg {
			arg,
			process: true,
			trust: false,
		};
		let input_stream = ReceiverStream::new(outgoing_receiver).boxed();
		let output = self
			.server
			.components
			.sync
			.sync_inner(&runner_session, inner_arg, input_stream)
			.await
			.map_err(|error| tg::error!(!error, "failed to open the runner sync"))?;
		let (_header, incoming_stream) = match output {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Err(error),
		};

		let state = Arc::new(SessionState::default());

		// Run entry finalization outside `tokio::select!` so disconnect cannot drop a completed entry's cleanup or `done` notification.
		let (finish_sender, mut finish_receiver) =
			mpsc::unbounded_channel::<(Entry, tg::Result<()>)>();
		let finish_task = tokio::spawn({
			let connection = self.clone();
			let runner_session = runner_session.clone();
			async move {
				while let Some((entry, result)) = finish_receiver.recv().await {
					connection
						.finish_entry(&runner_session, entry, result)
						.await;
				}
			}
		});

		// Requeue any unacknowledged entries back onto the connection if this stream drops before they commit.
		let _requeue_guard = std::mem::DropGuard::new(state.clone(), |state| {
			state.close_transfers();
			if self.is_stopped() {
				return;
			}
			let remaining = std::mem::take(&mut *state.in_flight_entries.lock().unwrap());
			if remaining.is_empty() {
				return;
			}
			{
				let mut pending = self.pending.lock().unwrap();
				for (_, in_flight) in remaining {
					pending.push(Reverse(in_flight.entry));
				}
			}
			self.notify.notify_one();
		});

		let announce_future = self.announce_loop(&state, &outgoing_sender, &finish_sender);
		let receive_future = self.receive_loop(&state, incoming_stream, &finish_sender);
		let transfer_future = self.transfer_pool(&state, &outgoing_sender);

		let result = tokio::select! {
			result = announce_future => result,
			result = receive_future => result,
			result = transfer_future => result,
		};

		drop(finish_sender);
		finish_task.await.ok();

		result
	}

	async fn announce_loop(
		&self,
		state: &Arc<SessionState>,
		outgoing_sender: &mpsc::Sender<tg::Result<tg::sync::Message>>,
		finish_sender: &mpsc::UnboundedSender<(Entry, tg::Result<()>)>,
	) -> tg::Result<()> {
		let runner_sync = tg::sync::Id::with_runner(&self.runner);
		let local = tg::Location::Local(tg::location::Local::default());
		let mut next_root_sequence = 0u64;
		let mut starting = FuturesUnordered::new();
		loop {
			// Pop the highest-priority entry. Poll its start checkpoint once so unblocked entries announce in strict priority order, moving only checkpoint-blocked entries into `starting`.
			let mut entry = if let Some(entry) = self.pop_pending() {
				let mut entry = std::mem::DropGuard::new(Some(entry), |mut entry| {
					if let Some(entry) = entry.take()
						&& !self.is_stopped()
					{
						self.pending.lock().unwrap().push(Reverse(entry));
						self.notify.notify_one();
					}
				});
				if entry.as_ref().unwrap().started {
					entry
				} else {
					let runner_sync = runner_sync.clone();
					let mut future = async move {
						self.checkpoint_started(entry.as_ref().unwrap(), &runner_sync)
							.await;
						entry.as_mut().unwrap().started = true;
						entry
					}
					.boxed();
					if let Some(ready) = future.as_mut().now_or_never() {
						ready
					} else {
						starting.push(future);
						continue;
					}
				}
			} else {
				tokio::select! {
					ready = self.wait_for_pending() => {
						if !ready {
							return Ok(());
						}
						continue;
					},
					Some(entry) = starting.next(), if !starting.is_empty() => {
						entry
					},
				}
			};

			// Merge duplicate root object IDs within a single entry while keeping their combined tokens (including child sync tokens).
			let mut merged = BTreeMap::<tg::object::Id, tg::authorization::Tokens>::new();
			for object in &entry.as_ref().unwrap().push.objects {
				merged
					.entry(object.node.clone())
					.or_default()
					.inherit(&object.options.tokens);
			}
			if merged.is_empty() {
				let entry = entry.take().unwrap();
				finish_sender.send((entry, Ok(()))).ok();
				continue;
			}

			let local_session = entry
				.as_ref()
				.unwrap()
				.session
				.clone()
				.unwrap_or_else(|| self.entry_local_session(&entry.as_ref().unwrap().push));
			let principal = entry
				.as_ref()
				.unwrap()
				.push
				.principal
				.clone()
				.unwrap_or_else(|| tg::Principal::Runner(self.runner.clone()));
			let entry_sequence = entry.as_ref().unwrap().sequence;

			let mut root_local_tokens = tg::authorization::tokens::Entry::default();
			let mut messages = Vec::with_capacity(merged.len());
			let mut root_sequences = Vec::with_capacity(merged.len());
			let mut scopes = Vec::with_capacity(merged.len());
			for (id, tokens) in merged {
				let root_sequence = next_root_sequence;
				next_root_sequence = next_root_sequence.saturating_add(1);
				let local_tokens = tokens.for_location(&local).local_entry();
				root_local_tokens.inherit(&local_tokens);
				let destination_tokens = tokens.for_location(&self.location);
				let priority = if state.take_high_priority(&id, &principal) {
					tg::sync::Priority::High
				} else {
					tg::sync::Priority::Normal
				};
				let scope = ObjectScope {
					all_tokens: tokens,
					entry_sequence,
					local_tokens,
					session: local_session.clone(),
				};
				scopes.push((id.clone(), scope));
				root_sequences.push(root_sequence);
				let message =
					tg::sync::Message::Put(tg::sync::PutMessage::Root(tg::sync::PutRootMessage {
						availability: tg::Availability::Object(tg::object::Availability {
							subtree: true,
						}),
						id: id.into(),
						principal: Some(principal.clone()),
						priority,
						public: false,
						sequence: root_sequence,
						tokens: destination_tokens,
					}));
				messages.push(message);
			}

			// Register the entry, roots, and scopes before sending so incoming GetNodeMessage requests find them immediately.
			let entry = entry.take().unwrap();
			{
				let mut entries = state.in_flight_entries.lock().unwrap();
				let in_flight = InFlightEntry {
					entry,
					error: None,
					local_session,
					remaining_roots: root_sequences.len(),
					root_local_tokens,
				};
				entries.insert(entry_sequence, in_flight);
			}
			{
				let mut roots = state.in_flight_roots.lock().unwrap();
				for root_sequence in root_sequences {
					roots.insert(root_sequence, entry_sequence);
				}
			}
			{
				let mut scope_map = state.scope.lock().unwrap();
				for (id, scope) in scopes {
					Self::insert_scope(&mut scope_map, id, scope);
				}
			}

			for message in messages {
				outgoing_sender
					.send(Ok(message))
					.await
					.map_err(|_| tg::error!("the runner sync outgoing channel closed"))?;
			}
		}
	}

	async fn receive_loop(
		&self,
		state: &Arc<SessionState>,
		mut incoming_stream: futures::stream::BoxStream<'static, tg::Result<tg::sync::Message>>,
		finish_sender: &mpsc::UnboundedSender<(Entry, tg::Result<()>)>,
	) -> tg::Result<()> {
		while let Some(message) = incoming_stream.try_next().await? {
			match message {
				tg::sync::Message::Get(tg::sync::GetMessage::Node(message)) => {
					let tg::Selector::Id(id) = message.selector else {
						continue;
					};
					let Ok(id) = tg::object::Id::try_from(id) else {
						continue;
					};
					if message.principal.is_none() {
						continue;
					}
					if message.priority.is_high() {
						self.promote_pending(&id, message.principal.as_ref(), state);
					}
					let has_scope =
						Self::has_matching_scope(state, &id, message.principal.as_ref());
					if has_scope || !message.priority.is_high() {
						state.enqueue_transfer(
							id,
							message.principal,
							message.priority,
							message.stored,
						);
					}
				},
				tg::sync::Message::Get(tg::sync::GetMessage::Root(message)) => {
					self.handle_root(state, message, finish_sender)?;
				},
				tg::sync::Message::Get(
					tg::sync::GetMessage::Available(_)
					| tg::sync::GetMessage::Output(_)
					| tg::sync::GetMessage::Progress(_),
				)
				| tg::sync::Message::Put(_) => {},
				tg::sync::Message::Get(tg::sync::GetMessage::End) | tg::sync::Message::End => {
					return Err(tg::error!("the runner sync ended"));
				},
			}
		}
		Err(tg::error!("the runner sync stream closed"))
	}

	fn handle_root(
		&self,
		state: &Arc<SessionState>,
		message: tg::sync::GetRootMessage,
		finish_sender: &mpsc::UnboundedSender<(Entry, tg::Result<()>)>,
	) -> tg::Result<()> {
		if let Some(error) = &message.error
			&& !Self::is_permanent_root_error(error)
		{
			let error = tg::error::Object::try_from_data(error.clone())
				.map_or_else(|error| error, tg::Error::with_object);
			return Err(error);
		}
		let Some(entry_sequence) = state
			.in_flight_roots
			.lock()
			.unwrap()
			.remove(&message.sequence)
		else {
			return Ok(());
		};
		let completed = {
			let mut entries = state.in_flight_entries.lock().unwrap();
			let Some(in_flight) = entries.get_mut(&entry_sequence) else {
				return Ok(());
			};
			if let Some(error) = message.error
				&& in_flight.error.is_none()
			{
				let error = tg::error::Object::try_from_data(error)
					.map_or_else(|error| error, tg::Error::with_object);
				in_flight.error = Some(error);
			}
			in_flight.remaining_roots = in_flight.remaining_roots.saturating_sub(1);
			if in_flight.remaining_roots == 0 {
				let in_flight = entries.remove(&entry_sequence).unwrap();
				let idle = entries.is_empty();
				Some((in_flight, idle))
			} else {
				None
			}
		};
		let Some((in_flight, idle)) = completed else {
			return Ok(());
		};
		if idle {
			state.scope.lock().unwrap().clear();
		} else {
			let scope_len = state.scope.lock().unwrap().len();
			if scope_len > SCOPE_PRUNE_THRESHOLD {
				let active = state
					.in_flight_entries
					.lock()
					.unwrap()
					.keys()
					.copied()
					.collect::<HashSet<_>>();
				let mut scope = state.scope.lock().unwrap();
				scope.retain(|_, list| {
					list.retain(|item| active.contains(&item.entry_sequence));
					!list.is_empty()
				});
			}
		}
		let result = match in_flight.error {
			Some(error) => Err(error),
			None => Ok(()),
		};
		finish_sender.send((in_flight.entry, result)).ok();
		self.notify.notify_one();

		Ok(())
	}

	fn is_permanent_root_error(error: &tg::error::Data) -> bool {
		matches!(
			error.kind,
			Some(
				tg::error::Kind::Argument
					| tg::error::Kind::Missing
					| tg::error::Kind::Unauthenticated
					| tg::error::Kind::Unauthorized
			)
		)
	}

	async fn transfer_pool(
		&self,
		state: &Arc<SessionState>,
		outgoing_sender: &mpsc::Sender<tg::Result<tg::sync::Message>>,
	) -> tg::Result<()> {
		let concurrency = self.server.config.sync.put.store.object_concurrency.max(1);
		let mut workers = FuturesUnordered::new();
		for _ in 0..concurrency {
			workers.push(self.transfer_worker(state.clone(), outgoing_sender.clone()));
		}
		while let Some(result) = workers.next().await {
			result?;
		}
		Ok(())
	}

	async fn transfer_worker(
		&self,
		state: Arc<SessionState>,
		outgoing_sender: mpsc::Sender<tg::Result<tg::sync::Message>>,
	) -> tg::Result<()> {
		while let Some(item) = state.pop_transfer().await {
			let id = item.id;
			let scopes = Self::scopes_for_object(&state, &id, item.principal.as_ref());
			let message = if item.stored {
				let mut authorized = None::<(tg::object::Availability, ObjectScope)>;
				for scope in scopes {
					match self.try_authorize_object_for_scope(&scope, &id).await {
						Ok(Some(availability)) => {
							let subtree = availability.subtree;
							authorized = Some((availability, scope));
							if subtree {
								break;
							}
						},
						Ok(None) => {},
						Err(error) => {
							tracing::warn!(
								error = %error.trace(),
								%id,
								"failed to authorize object for runner push scope"
							);
						},
					}
				}
				if let Some((availability, winning_scope)) = authorized {
					tg::sync::Message::Put(tg::sync::PutMessage::Available(
						tg::sync::PutAvailableMessage {
							availability: tg::Availability::Object(availability),
							id: id.into(),
							principal: Some(winning_scope.session.context.principal),
						},
					))
				} else {
					tg::sync::Message::Put(tg::sync::PutMessage::Missing(
						tg::sync::PutMissingMessage {
							principal: item.principal,
							selector: tg::Selector::Id(id.into()),
							tokens: Vec::new(),
						},
					))
				}
			} else {
				let mut found = None;
				for scope in scopes {
					match self.try_get_object_for_scope(&scope, &id).await {
						Ok(Some(output)) => {
							found = Some((output, scope));
							break;
						},
						Ok(None) => {},
						Err(error) => {
							tracing::warn!(
								error = %error.trace(),
								%id,
								"failed to read object for runner push scope"
							);
						},
					}
				}
				if let Some((output, winning_scope)) = found {
					match tg::object::Data::deserialize(id.kind(), output.bytes.clone()) {
						Ok(data) => {
							let mut children = BTreeSet::new();
							data.children(&mut children);
							if !children.is_empty() {
								let mut scope_map = state.scope.lock().unwrap();
								for child in children {
									Self::insert_scope(
										&mut scope_map,
										child,
										winning_scope.clone(),
									);
								}
							}
							tg::sync::Message::Put(tg::sync::PutMessage::Node(
								tg::sync::PutNodeMessage::Object(tg::sync::PutNodeObjectMessage {
									bytes: output.bytes,
									id,
									metadata: None,
									principal: Some(winning_scope.session.context.principal),
								}),
							))
						},
						Err(error) => {
							tracing::warn!(
								error = %error.trace(),
								%id,
								"failed to deserialize object for runner push"
							);
							tg::sync::Message::Put(tg::sync::PutMessage::Missing(
								tg::sync::PutMissingMessage {
									principal: item.principal,
									selector: tg::Selector::Id(id.into()),
									tokens: Vec::new(),
								},
							))
						},
					}
				} else {
					tg::sync::Message::Put(tg::sync::PutMessage::Missing(
						tg::sync::PutMissingMessage {
							principal: item.principal,
							selector: tg::Selector::Id(id.into()),
							tokens: Vec::new(),
						},
					))
				}
			};
			outgoing_sender
				.send(Ok(message))
				.await
				.map_err(|_| tg::error!("the runner sync outgoing channel closed"))?;
		}
		Ok(())
	}

	fn has_matching_scope(
		state: &SessionState,
		id: &tg::object::Id,
		principal: Option<&tg::Principal>,
	) -> bool {
		let Some(principal) = principal else {
			return false;
		};
		if let Some(scopes) = state.scope.lock().unwrap().get(id)
			&& scopes
				.iter()
				.any(|scope| &scope.session.context.principal == principal)
		{
			return true;
		}
		state
			.in_flight_entries
			.lock()
			.unwrap()
			.values()
			.any(|in_flight| &in_flight.local_session.context.principal == principal)
	}

	fn scopes_for_object(
		state: &SessionState,
		id: &tg::object::Id,
		principal: Option<&tg::Principal>,
	) -> Vec<ObjectScope> {
		let Some(principal) = principal else {
			return Vec::new();
		};
		if let Some(scopes) = state.scope.lock().unwrap().get(id) {
			let matching = scopes
				.iter()
				.filter(|scope| &scope.session.context.principal == principal)
				.cloned()
				.collect::<Vec<_>>();
			if !matching.is_empty() {
				return matching;
			}
		}

		// Fall back only to active entries belonging to the same principal when the remote already had an ancestor node without its subtree and directly requested a descendant.
		state
			.in_flight_entries
			.lock()
			.unwrap()
			.iter()
			.filter(|(_, in_flight)| &in_flight.local_session.context.principal == principal)
			.map(|(&entry_sequence, in_flight)| ObjectScope {
				all_tokens: tg::authorization::Tokens::with_local_entry(
					in_flight.root_local_tokens.clone(),
				),
				entry_sequence,
				local_tokens: in_flight.root_local_tokens.clone(),
				session: in_flight.local_session.clone(),
			})
			.collect()
	}

	async fn try_authorize_object_for_scope(
		&self,
		scope: &ObjectScope,
		id: &tg::object::Id,
	) -> tg::Result<Option<tg::object::Availability>> {
		let tokens = tg::authorization::Tokens::with_local_entry(scope.local_tokens.clone());
		let resource = tg::Referent::with_node_and_tokens(tg::Id::from(id.clone()), tokens);
		let output = scope
			.session
			.verify_object_read_with_exhaustive(resource, true)
			.await?;
		if output.outcome == tangram_server_core::authorization::Outcome::Satisfied {
			let subtree = output
				.permissions
				.contains(tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::SUBTREE,
				));
			return Ok(Some(tg::object::Availability { subtree }));
		}
		if self
			.try_get_object_other_remotes(scope, id)
			.await?
			.is_some()
		{
			return Ok(Some(tg::object::Availability { subtree: false }));
		}
		Ok(None)
	}

	async fn try_get_object_for_scope(
		&self,
		scope: &ObjectScope,
		id: &tg::object::Id,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let output = self
			.server
			.components
			.object
			.try_get_object_local(
				&scope.session,
				id,
				false,
				false,
				&scope.local_tokens.authorization,
			)
			.await?;
		if output.is_some() {
			return Ok(output);
		}
		self.try_get_object_other_remotes(scope, id).await
	}

	async fn try_get_object_other_remotes(
		&self,
		scope: &ObjectScope,
		id: &tg::object::Id,
	) -> tg::Result<Option<tg::object::get::Output>> {
		// Check any other configured remote excluding the sync destination.
		let remotes = self
			.server
			.components
			.remote
			.list_remotes(&scope.session, tg::remote::list::Arg::default())
			.await
			.map_or_default(|output| {
				output
					.data
					.into_iter()
					.filter_map(|remote| {
						let tg::Either::Left(remote) = remote else {
							return None;
						};
						if matches!(
							&self.location,
							tg::Location::Remote(destination) if destination.name == remote.data.name
						) {
							return None;
						}
						Some(tangram_server_core::location::Remote {
							name: remote.data.name,
							regions: None,
						})
					})
					.collect::<Vec<_>>()
			});
		if remotes.is_empty() {
			return Ok(None);
		}
		self.server
			.components
			.object
			.try_get_object_remotes(
				&scope.session,
				id,
				&remotes,
				false,
				false,
				&scope.all_tokens,
			)
			.await
	}

	async fn finish_entry(&self, runner_session: &Session, entry: Entry, result: tg::Result<()>) {
		let Entry {
			done,
			priority,
			push,
			sequence,
			session,
			..
		} = entry;
		if let Err(error) = &result {
			tracing::error!(
				error = %error.trace(),
				?priority,
				sequence,
				"failed to push runner objects"
			);
		}
		self.checkpoint_finished(priority, &push).await;
		if result.is_ok()
			&& let tg::Location::Remote(remote) = &self.location
		{
			let session = session.as_ref().unwrap_or(runner_session);
			self.server
				.components
				.remote
				.invalidate_remote_cache(session, &remote.name)
				.await;
		}
		let delete_arg = tangram_index::runner::push::delete::Arg {
			priority,
			runner: self.runner.clone(),
			sequence,
		};
		if let Err(error) = self.server.index.delete_runner_push(delete_arg).await {
			tracing::error!(
				error = %error.trace(),
				?priority,
				sequence,
				"failed to delete the runner push"
			);
		}
		if let Some(done) = done {
			done.send(result).ok();
		}
	}

	async fn checkpoint_started(&self, entry: &Entry, sync: &tg::sync::Id) {
		match entry.priority {
			Priority::ShortcutCommand => {
				tangram_server_core::checkpoint!(
					self.server,
					"runner.process.command.sync.started",
					sync = %sync
				)
				.await;
			},
			Priority::ScheduledOutcome | Priority::ShortcutOutcome => {
				if let Some(process) = &entry.push.process {
					tangram_server_core::checkpoint!(
						self.server,
						"runner.process.outcome.sync.started",
						process = %process,
						sync = %sync
					)
					.await;
				}
			},
			Priority::ScheduledCommand => {},
		}
	}

	async fn checkpoint_finished(
		&self,
		priority: Priority,
		push: &tangram_index::runner::push::Push,
	) {
		match priority {
			Priority::ScheduledCommand => {
				tangram_server_core::checkpoint!(
					self.server,
					"process.spawn.command.push.finished"
				)
				.await;
			},
			Priority::ShortcutCommand => {
				tangram_server_core::checkpoint!(
					self.server,
					"runner.process.command.sync.finished"
				)
				.await;
			},
			Priority::ScheduledOutcome | Priority::ShortcutOutcome => {
				if let Some(process) = &push.process {
					tangram_server_core::checkpoint!(
						self.server,
						"runner.process.outcome.sync.finished",
						process = %process
					)
					.await;
				}
			},
		}
	}

	fn entry_local_session(&self, push: &tangram_index::runner::push::Push) -> Session {
		let principal = push.principal.clone().unwrap_or(tg::Principal::Root);
		let context = tangram_server_core::context::Context {
			principal,
			..tangram_server_core::context::Context::root()
		};
		self.server.session(&context)
	}

	fn insert_scope(
		scope_map: &mut HashMap<tg::object::Id, Vec<ObjectScope>, tg::id::BuildHasher>,
		id: tg::object::Id,
		scope: ObjectScope,
	) {
		let list = scope_map.entry(id).or_default();
		if let Some(existing) = list
			.iter_mut()
			.find(|existing| existing.session.context.principal == scope.session.context.principal)
		{
			existing.local_tokens.inherit(&scope.local_tokens);
			existing.all_tokens.inherit(&scope.all_tokens);
			existing.entry_sequence = scope.entry_sequence;
		} else {
			list.push(scope);
		}
	}
}

impl SessionState {
	fn mark_high_priority(&self, id: tg::object::Id, principal: Option<tg::Principal>) {
		let mut set = self.high_priority_objects.lock().unwrap();
		if set.len() >= HIGH_PRIORITY_LIMIT {
			set.clear();
		}
		set.insert((id, principal));
	}

	fn take_high_priority(&self, id: &tg::object::Id, principal: &tg::Principal) -> bool {
		let mut set = self.high_priority_objects.lock().unwrap();
		set.remove(&(id.clone(), Some(principal.clone()))) || set.remove(&(id.clone(), None))
	}

	fn enqueue_transfer(
		&self,
		id: tg::object::Id,
		principal: Option<tg::Principal>,
		priority: tg::sync::Priority,
		stored: bool,
	) {
		let key = TransferKey { id, principal };
		{
			let mut queue = self.transfer_queue.lock().unwrap();
			queue.push(key, priority, stored);
		}
		self.transfer_notify.notify_one();
	}

	fn close_transfers(&self) {
		self.transfer_closed.store(true, AtomicOrdering::Relaxed);
		self.transfer_notify.notify_waiters();
	}

	async fn pop_transfer(&self) -> Option<TransferItem> {
		loop {
			let notified = self.transfer_notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if let Some(item) = self.transfer_queue.lock().unwrap().pop() {
				return Some(item);
			}
			if self.transfer_closed.load(AtomicOrdering::Relaxed) {
				return None;
			}
			notified.await;
		}
	}
}

impl TransferQueue {
	fn push(&mut self, key: TransferKey, priority: tg::sync::Priority, mut stored: bool) {
		if priority.is_high() {
			if let Some(previous) = self.normal_map.remove(&key) {
				stored &= previous;
			}
			if let Some(existing) = self.high_map.get_mut(&key) {
				*existing &= stored;
			} else {
				self.high_map.insert(key.clone(), stored);
				self.high.push_back(key);
			}
		} else if let Some(existing) = self.high_map.get_mut(&key) {
			*existing &= stored;
		} else if let Some(existing) = self.normal_map.get_mut(&key) {
			*existing &= stored;
		} else {
			self.normal_map.insert(key.clone(), stored);
			self.normal.push_back(key);
		}
	}

	fn pop(&mut self) -> Option<TransferItem> {
		while let Some(key) = self.high.pop_front() {
			if let Some(stored) = self.high_map.remove(&key) {
				return Some(TransferItem {
					id: key.id,
					principal: key.principal,
					stored,
				});
			}
		}
		while let Some(key) = self.normal.pop_front() {
			if let Some(stored) = self.normal_map.remove(&key) {
				return Some(TransferItem {
					id: key.id,
					principal: key.principal,
					stored,
				});
			}
		}
		None
	}
}

impl Eq for Entry {}

impl Ord for Entry {
	fn cmp(&self, other: &Self) -> Ordering {
		self.priority
			.cmp(&other.priority)
			.then_with(|| self.sequence.cmp(&other.sequence))
	}
}

impl PartialEq for Entry {
	fn eq(&self, other: &Self) -> bool {
		self.priority == other.priority && self.sequence == other.sequence
	}
}

impl PartialOrd for Entry {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}
