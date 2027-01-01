use {
	crate::{Component, Key, Order, graph::Graph, service::Response},
	futures::{FutureExt as _, StreamExt as _, future::Abortable, stream::FuturesUnordered},
	std::{
		collections::{BTreeMap, BTreeSet, VecDeque},
		sync::{Arc, Mutex},
		time::Duration,
	},
	tangram_client::{
		authorization::{Subject, permission::object::Set},
		object::Id,
		prelude::*,
		sync::{GetMessage, PutRootMessage},
	},
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		sync::{
			Submission,
			service::{ObjectOutput, Output, VerifyArg},
		},
	},
	tangram_server_service::Responder,
	tokio::sync::{mpsc, oneshot},
};

type Completion = oneshot::Sender<tg::Result<()>>;

type Permissions = Vec<tangram_cache::permission::Entry>;
pub(crate) type Sender = mpsc::UnboundedSender<Event>;
pub(super) struct Handle {
	pub events: Sender,
	expected: Mutex<BTreeMap<(Id, Option<Subject>), Vec<Subject>>>,
	pub individual: bool,
	queue: Arc<crate::queue::ObjectQueue>,
}

impl Handle {
	pub fn new(events: Sender, individual: bool, queue: Arc<crate::queue::ObjectQueue>) -> Self {
		Self {
			events,
			expected: Mutex::default(),
			individual,
			queue,
		}
	}

	pub fn stored(&self, key: Key, permissions: Set) {
		self.queue.forget(&(key.0.clone(), Some(key.1.clone())));
		self.events.send(Event::Stored(key, permissions)).ok();
	}

	pub fn available(&self, key: Key, subtree: bool) {
		self.queue.forget(&(key.0.clone(), Some(key.1.clone())));
		self.events.send(Event::Available(key, subtree)).ok();
	}

	pub fn try_send(&self, key: Key, subject: Option<Subject>) -> Option<Order> {
		let order = self
			.queue
			.forget(&(key.0.clone(), Some(key.1.clone())))
			.unwrap_or((tg::sync::Priority::Normal, None));

		// Only the first subject sends the request. A runner names the subject on the wire.
		let mut expected = self.expected.lock().unwrap();
		let subjects = expected.entry((key.0, subject)).or_default();
		subjects.push(key.1);

		(subjects.len() == 1).then_some(order)
	}

	pub fn try_receive(&self, id: &Id, subject: Option<Subject>) -> Option<Vec<Subject>> {
		self.expected.lock().unwrap().remove(&(id.clone(), subject))
	}

	pub fn receive(&self, id: &Id, subject: Option<Subject>) -> tg::Result<Vec<Subject>> {
		self.try_receive(id, subject)
			.ok_or_else(|| tg::error!("unsolicited object"))
	}
}

pub(crate) enum Event {
	Add(PutRootMessage),
	Available(Key, bool),
	Clean,
	Delegation(Key, Permissions, Phase),
	End,
	Enqueued(tg::Result<Vec<PutRootMessage>>),
	Indexed(tg::Result<Vec<Id>>),
	Missing(Key, bool, bool),
	MissingObject(Key, Vec<tg::Id>),
	Root(PutRootMessage, tg::Result<Permissions>),
	Stored(Key, Set),
	Submission(Option<Submission>),
	Tick,
	Verify(VerifyArg, Responder<Response>),
}

pub(crate) enum Phase {
	BeforeVerification,
	AfterVerification,
}

#[derive(Default)]
struct Roots {
	changed: BTreeSet<Id>,
	delegations: BTreeMap<Key, Vec<tangram_cache::permission::Entry>>,
	dependents: BTreeMap<Id, BTreeSet<Key>>,
	graph: Arc<Mutex<Graph>>,
	lifetime: i64,
	local: BTreeMap<u64, Completion>,
	next_request: u64,
	next_waiter: u64,
	nodes: Vec<Key>,
	queue: Arc<crate::queue::ObjectQueue>,
	outgoing: VecDeque<GetMessage>,
	ready: Vec<PutRootMessage>,
	requests: BTreeMap<Key, RequestState>,
	runner: bool,
	source: Option<tg::Location>,
	transfers: BTreeMap<Id, Transfer>,
	verify: BTreeSet<Key>,
	waiters: BTreeMap<u64, (VerifyArg, Responder<Response>)>,
	watching: BTreeMap<Id, BTreeSet<u64>>,
}

struct RequestState {
	ancestors: Vec<tg::Id>,
	attested: bool,
	blocked: bool,
	child: bool,
	node_roots: Vec<PutRootMessage>,
	order: Order,
	requested: bool,
	roots: Vec<PutRootMessage>,
	verification: Option<futures::future::AbortHandle>,
	waiting: Option<u64>,
}

struct Transfer {
	active: Subject,
	waiting: BTreeMap<(Order, u64), Subject>,
}

impl RequestState {
	fn replace_verification<F: Future<Output = Event>>(&mut self, check: F) -> Abortable<F> {
		let (check, handle) = futures::future::abortable(check);
		if let Some(old) = self.verification.replace(handle) {
			old.abort();
		}
		check
	}

	fn subtree(&self) -> bool {
		self.child || !self.roots.is_empty()
	}
}

impl Component {
	pub(super) async fn sync_get_nodes(
		&self,
		session: &Session,
		get: &super::State,
		runner: Option<tg::runner::Id>,
		submissions: Option<crate::Submissions>,
		mut events: mpsc::UnboundedReceiver<Event>,
	) -> tg::Result<()> {
		let server = &session.server;
		let sync = get.id.clone();
		let (source, mut submissions) = submissions.unzip();
		let sender = &get.sender;
		let (available_sender, mut available) = mpsc::unbounded_channel();
		if !get.roots.individual {
			get.graph.lock().unwrap().set_available(available_sender);
		}
		let mut state = Roots {
			graph: get.graph.clone(),
			lifetime: i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap(),
			queue: get.queue.object.clone(),
			runner: runner.is_some(),
			source,
			..Default::default()
		};

		// Register the initial roots before polling the input.
		let mut checks = FuturesUnordered::new();
		let mut sequence = 0;
		for initial in &get.arg.get {
			let node = &initial.node;
			if let tg::Selector::Id(id) = &node.node
				&& id.kind().is_object()
			{
				let root = crate::root::initial(
					&get.arg,
					initial,
					id.clone().try_into()?,
					&session.context.principal,
					sequence,
				);
				sequence += 1;

				checks.push(check(session, &sync, runner.as_ref(), root));
			} else {
				Self::sync_get_node(get, initial).await?;
			}
		}
		let mut closed = false;

		// Keep polling all index reads together. A pending check can hold the next slot in
		// the LMDB read channel, so awaiting a separate lookup here can deadlock the sync.
		let mut missing = FuturesUnordered::new();
		let mut enqueue = FuturesUnordered::new();
		let mut indexing = FuturesUnordered::new();
		let mut pending_index = Vec::new();
		let mut tick = server.clock.interval(Duration::from_secs(1));
		let mut cleaning = false;
		let linger = server.config.sync.get.root_linger;

		loop {
			let now = server.clock.unix_timestamp();

			// Replace stale checks before polling any result for the same request.
			while let Some(key) = state.verify.pop_first() {
				state.remove_delegation(&key);
				let Some(request) = state.requests.get_mut(&key) else {
					continue;
				};
				let check = delegation(session, &sync, key, Phase::BeforeVerification);
				missing.push(request.replace_verification(check.left_future()));
			}
			state.notify(session, now);
			for key in state.nodes.drain(..) {
				let request = &state.requests[&key];
				let subject = Some(key.1.clone());
				if !get.roots.individual
					&& key.1 == session.context.principal.to_subject()
					&& get
						.graph
						.lock()
						.unwrap()
						.get_object_local_availability(&key.0)
						.subtree
				{
					get.roots.available(key, true);
					continue;
				}
				state
					.queue
					.promote(&(key.0.clone(), subject.clone()), request.order);

				let node = crate::queue::ObjectNode {
					descendants: request.subtree(),
					eager: get.arg.eager,
					id: key.0,
					kind: None,
					parent: None,
					subject,
				};
				get.queue.enqueue_object(node);
			}

			// Enqueue completed roots in batches and retain them until indexing catches up.
			if !state.ready.is_empty() && enqueue.is_empty() {
				let batch = std::mem::take(&mut state.ready);
				let graph = state.graph.clone();
				let sync = sync.clone();
				enqueue.push(async move {
					Self::sync_get_index_roots(session, &graph, &sync, &batch).await?;
					Ok(batch)
				});
			}
			if indexing.is_empty() && !pending_index.is_empty() {
				let ids = std::mem::take(&mut pending_index);
				indexing.push(async move {
					Self::sync_service_await_indexing(session)
						.await
						.map(|()| ids)
				});
			}
			if closed
				&& submissions.is_none()
				&& state.requests.is_empty()
				&& state.outgoing.is_empty()
				&& state.ready.is_empty()
				&& checks.is_empty()
				&& enqueue.is_empty()
				&& indexing.is_empty()
				&& pending_index.is_empty()
			{
				break;
			}

			// Process a root, a verification request, or a completion from the queue or store.
			let event = tokio::select! {
				permit = sender.reserve(), if !state.outgoing.is_empty() => {
					permit.map_err(|_| tg::error!("the sync closed"))?.send(Ok(state.outgoing.pop_front().unwrap()));
					continue;
				},
				Some(event) = events.recv() => event,
				Some(id) = available.recv() => Event::Available((id, session.context.principal.to_subject()), true),
				submission = async { submissions.as_mut().unwrap().recv().await }, if submissions.is_some() => Event::Submission(submission),
				Some((root, result)) = checks.next() => Event::Root(root, result),
				Some(result) = indexing.next() => Event::Indexed(result),
				_ = tick.tick() => Event::Tick,
				() = tokio::task::yield_now(), if cleaning => Event::Clean,
				Some(result) = missing.next() => {
					let Ok(event) = result else { continue; };
					event
				},
				Some(result) = enqueue.next() => Event::Enqueued(result),
			};
			let now = server.clock.unix_timestamp();
			match event {
				Event::Add(root) => {
					if submissions.is_some() || closed || root.sequence != sequence {
						return Err(tg::error!("unexpected sync root"));
					}
					sequence += 1;
					checks.push(check(session, &sync, runner.as_ref(), root));
				},
				Event::End => {
					closed = true;
				},
				Event::MissingObject(key, ancestors) => {
					let Some(request) = state.requests.get_mut(&key) else {
						continue;
					};
					request.ancestors = ancestors;

					// The missing object's verification can depend on a different subject's push.
					state.block(&key);

					state.verify.insert(key);
				},
				Event::Available(key, subtree) => {
					state.cached(key, subtree, now);
				},
				Event::Stored(key, permissions) => state.receive(key, permissions, now),
				Event::Submission(submission) => {
					if let Some(Submission { completion, root }) = submission {
						state.local.insert(sequence, completion);
						let message = crate::root::submitted(root, sequence);
						sequence += 1;
						checks.push(check(session, &sync, None, message));
					} else {
						submissions = None;
					}
				},
				Event::Delegation(key, permissions, phase) => {
					state.delegate(&key, permissions, now);
					let Some(request) = state.requests.get_mut(&key) else {
						continue;
					};
					if matches!(phase, Phase::AfterVerification) {
						request.verification = None;
						if !state.delegations.contains_key(&key) {
							state.finish(key, false, now);
						}
						continue;
					}
					let check = verify_missing(
						session,
						&sync,
						key,
						request.ancestors.clone(),
						request.node_roots.is_empty(),
					);
					missing.push(request.replace_verification(check.right_future()));
				},
				Event::Missing(key, subtree, ok) => {
					let Some(request) = state.requests.get_mut(&key) else {
						continue;
					};
					request.verification = None;
					if !ok {
						// Recheck permissions loaded into the shared cache during verification.
						if !state.delegations.contains_key(&key) {
							let check = delegation(session, &sync, key, Phase::AfterVerification);
							missing.push(request.replace_verification(check.left_future()));
						}
						continue;
					}
					if !subtree {
						state.graph.lock().unwrap().store_node(&key.0);
					}
					if !subtree && request.subtree() {
						state.node_ready(&key, now);
						state.verify.insert(key);
					} else {
						state.finish(key, true, now);
					}
				},
				Event::Root(root, result) => match result {
					Ok(entries) => state.register(root, &entries, now),
					Err(error) if get.roots.individual => state.complete(root.sequence, Err(error)),
					Err(error) => return Err(error),
				},
				Event::Indexed(result) => {
					let until = now.saturating_add(
						i64::try_from(linger.duration.as_secs()).unwrap_or(i64::MAX),
					);
					let mut graph = state.graph.lock().unwrap();
					for id in result? {
						if linger.capacity == 0 || linger.duration.is_zero() {
							graph.release(&id);
						} else {
							graph.linger(id, until);
						}
					}
					cleaning = true;
				},
				Event::Verify(arg, responder) => state.watch(session, arg, responder).await,
				Event::Tick => {
					state.prune();
					for key in state.delegations.keys().cloned().collect::<Vec<_>>() {
						state.update_delegation(&key, now);
					}
					cleaning = get.roots.individual;
				},
				Event::Clean => {
					cleaning = state.graph.lock().unwrap().clean(now, linger.capacity, 512);
				},
				Event::Enqueued(result) => {
					for root in result? {
						state
							.graph
							.lock()
							.unwrap()
							.remove_local_root(&root.id.clone().into());
						if get.roots.individual {
							pending_index.push(root.id.clone());
						} else {
							// Keep the graph available for checkout, the output and process permissions.
							let permissions = tg::authorization::permission::Set::Object(
								Graph::object_permissions(root.availability.subtree),
							);
							let mut graph = state.graph.lock().unwrap();
							if root.principal == session.context.principal {
								graph.update_object_local_permissions(&root.id, permissions);
								if root.availability.subtree {
									graph.set_subtree_enqueued(&root.id);
								}
							}
							graph.release(&root.id);
						}
						state.complete(root.sequence, Ok(()));
					}
				},
			}
		}

		// Close the queue after the final root completes.
		let mut graph = get.graph.lock().unwrap();
		graph.set_get_open(false);
		if graph.end_local() {
			get.queue.close();
		}

		Ok(())
	}
}

impl Roots {
	fn register(
		&mut self,
		root: PutRootMessage,
		entries: &[tangram_cache::permission::Entry],
		now: i64,
	) {
		let reuse = !entries.is_empty() && {
			let graph = self.graph.lock().unwrap();
			entries
				.iter()
				.any(|entry| graph.delegated(&root.id, entry, now).contains(Set::SUBTREE))
		};
		self.add(root, reuse, now);
	}

	fn available(&self, id: &Id, subject: &Subject, now: i64, subtree: bool) -> bool {
		let graph = self.graph.lock().unwrap();
		let permissions = if subtree { Set::SUBTREE } else { Set::NODE };
		let storage = if subtree {
			tg::object::storage::Set::SUBTREE
		} else {
			tg::object::storage::Set::NODE
		};
		graph.permissions(id, subject, now).contains(permissions)
			&& graph.stored(id).contains(storage)
	}

	fn add(&mut self, root: PutRootMessage, reuse: bool, now: i64) {
		let key = (root.id.clone(), root.principal.to_subject());
		{
			let mut graph = self.graph.lock().unwrap();
			graph.insert_local_root(key.0.clone().into());
			graph.retain(&key.0);
		}
		if self.available(&key.0, &key.1, now, root.availability.subtree) {
			self.ready.push(root);
			return;
		}
		if reuse {
			self.graph.lock().unwrap().store_subtree(&key.0);
			self.graph
				.lock()
				.unwrap()
				.record(&key.0, key.1.clone(), full(), now + self.lifetime);
			self.changed.insert(key.0);
			self.ready.push(root);
			return;
		}
		let mut order = (root.priority, root.kind);
		if self.watching.contains_key(&key.0) {
			order.0 = tg::sync::Priority::High;
		}
		self.request(&key, order, false, false);
		let request = self.requests.get_mut(&key).unwrap();
		if !root.availability.subtree
			&& request.subtree()
			&& request.verification.is_some()
			&& request.node_roots.is_empty()
		{
			self.verify.insert(key.clone());
		}
		if root.availability.subtree {
			request.roots.push(root);
			return;
		}
		request.node_roots.push(root);

		// Send the node without waiting for another subject's subtree.
		if request.waiting.is_some() {
			self.start(key);
		}
	}

	fn request(&mut self, key: &Key, order: Order, child: bool, attested: bool) {
		if let Some(request) = self.requests.get_mut(key) {
			request.attested |= attested;
			request.child |= child;
			if order < request.order {
				self.promote(key, order);
			}
			return;
		}
		let proven = {
			let mut graph = self.graph.lock().unwrap();
			graph.retain(&key.0);
			graph.proven(&key.0)
		};

		// Wait for the active transfer of a runner push, unless its subtree has already arrived.
		let mut active = None;
		let mut waiting = None;
		if let Some(transfer) = self.transfers.get_mut(&key.0) {
			if self.runner && !proven {
				let sequence = self.next_request;
				self.next_request += 1;
				transfer.waiting.insert((order, sequence), key.1.clone());
				active = Some((key.0.clone(), transfer.active.clone()));
				waiting = Some(sequence);
			}
		} else {
			let transfer = Transfer {
				active: key.1.clone(),
				waiting: BTreeMap::new(),
			};
			self.transfers.insert(key.0.clone(), transfer);
		}

		let requested = waiting.is_none();
		if requested {
			self.nodes.push(key.clone());
		}
		let request = RequestState {
			ancestors: Vec::new(),
			attested,
			blocked: false,
			child,
			node_roots: Vec::new(),
			order,
			requested,
			roots: Vec::new(),
			verification: None,
			waiting,
		};
		self.requests.insert(key.clone(), request);
		if let Some(active) = active {
			self.promote(&active, order);
		}
	}

	fn active(&self, id: &Id) -> Option<&Subject> {
		Some(&self.transfers.get(id)?.active)
	}

	// Release the transfers of a request that may depend on another subject, and of the requests that wait for it.
	fn block(&mut self, key: &Key) {
		if !self.runner {
			return;
		}
		let mut stack = vec![key.clone()];
		while let Some(key) = stack.pop() {
			let Some(request) = self.requests.get_mut(&key) else {
				continue;
			};
			if std::mem::replace(&mut request.blocked, true) {
				continue;
			}
			self.release_transfer(&key);
			let parents = self.graph.lock().unwrap().waiting_parents(&key.0, &key.1);
			stack.extend(parents.into_iter().map(|parent| (parent, key.1.clone())));
		}
	}

	// Let the most urgent waiting subject use its own scope and verification.
	fn release_transfer(&mut self, key: &Key) {
		if self.active(&key.0) != Some(&key.1) {
			return;
		}
		let transfer = self.transfers.get_mut(&key.0).unwrap();
		let Some(subject) = transfer.waiting.values().next().cloned() else {
			self.transfers.remove(&key.0);
			return;
		};
		transfer.active = subject.clone();
		self.start((key.0.clone(), subject));
	}

	// Send a waiting request.
	fn start(&mut self, key: Key) {
		let request = self.requests.get_mut(&key).unwrap();
		request.requested = true;
		if let Some(sequence) = request.waiting.take()
			&& let Some(transfer) = self.transfers.get_mut(&key.0)
		{
			transfer.waiting.remove(&(request.order, sequence));
		}
		self.nodes.push(key);
	}

	fn promote(&mut self, key: &Key, order: Order) {
		let mut stack = vec![key.clone()];
		while let Some(key) = stack.pop() {
			let Some(request) = self.requests.get_mut(&key) else {
				continue;
			};
			if request.order <= order {
				continue;
			}
			let previous = std::mem::replace(&mut request.order, order);
			if let Some(sequence) = request.waiting {
				let transfer = self.transfers.get_mut(&key.0).unwrap();
				transfer.waiting.remove(&(previous, sequence));
				transfer.waiting.insert((order, sequence), key.1);
				stack.push((key.0, transfer.active.clone()));
			} else if request.requested {
				if self
					.queue
					.promote_pending(&(key.0.clone(), Some(key.1.clone())), order)
				{
					continue;
				}
				if self.source.is_none() {
					// A promotion must never start a second transfer if the response is already on the wire.
					let message = tg::sync::GetPrioritizeMessage {
						id: key.0.into(),
						kind: order.1,
						priority: order.0,
						subject: key.1,
					};
					self.outgoing.push_back(GetMessage::Prioritize(message));
				}
			} else {
				stack.extend(
					self.graph
						.lock()
						.unwrap()
						.pending_children(&key.0, &key.1)
						.iter()
						.map(|id| (id.clone(), key.1.clone())),
				);
			}
		}
	}

	fn cached(&mut self, key: Key, subtree: bool, now: i64) {
		// A subtree request can join a node lookup before its result arrives.
		if !subtree && self.requests.get(&key).is_some_and(RequestState::subtree) {
			self.node_ready(&key, now);
			self.nodes.push(key);
		} else {
			self.finish(key, true, now);
		}
	}

	fn receive(&mut self, key: Key, permissions: Set, now: i64) {
		let Some(request) = self.requests.get_mut(&key) else {
			return;
		};
		request.attested |= permissions.contains(Set::SUBTREE);
		request.requested = false;
		if !request.subtree() || (request.attested && self.graph.lock().unwrap().proven(&key.0)) {
			self.finish(key, true, now);
			return;
		}
		self.node_ready(&key, now);
		self.expand(key, now);
	}

	fn node_ready(&mut self, key: &Key, now: i64) {
		// Record the node proof without weakening an existing subtree proof.
		let mut graph = self.graph.lock().unwrap();
		if !graph
			.permissions(&key.0, &key.1, now)
			.contains(Set::SUBTREE)
		{
			graph.record(&key.0, key.1.clone(), Set::NODE, now + self.lifetime);
		}
		self.changed.insert(key.0.clone());

		// Keep the request and its parent edges alive until the subtree finishes.
		let request = self.requests.get_mut(key).unwrap();
		self.ready.append(&mut request.node_roots);
	}

	fn expand(&mut self, key: Key, now: i64) {
		let RequestState {
			attested, order, ..
		} = self.requests[&key];
		let children = self
			.graph
			.lock()
			.unwrap()
			.request_children(&key.0, &key.1, now, attested);

		if children.is_empty() {
			self.finish(key, true, now);
			return;
		}
		let mut blocked = false;
		for child in children {
			let child = (child, key.1.clone());
			self.request(&child, order, true, attested);
			blocked |= self.requests[&child].blocked;
		}
		if blocked {
			self.block(&key);
		}
	}

	fn finish(&mut self, key: Key, success: bool, now: i64) {
		let mut done = vec![(key, success)];
		while let Some((key, success)) = done.pop() {
			let Some(request) = self.requests.remove(&key) else {
				continue;
			};
			if let Some(handle) = &request.verification {
				handle.abort();
			}
			self.verify.remove(&key);
			self.remove_delegation(&key);
			let parents = {
				let mut graph = self.graph.lock().unwrap();
				if success {
					let permissions = if request.subtree() {
						graph.store_subtree(&key.0);
						full()
					} else {
						Set::NODE
					};
					graph.record(&key.0, key.1.clone(), permissions, now + self.lifetime);
				}
				graph.finish_request(&key.0, &key.1, success)
			};
			self.changed.insert(key.0.clone());
			if self.active(&key.0) == Some(&key.1) {
				if success && self.graph.lock().unwrap().proven(&key.0) {
					// Complete the attested subjects, and let the others send the node to establish their permission.
					let transfer = self.transfers.remove(&key.0).unwrap();
					for subject in transfer.waiting.into_values() {
						let other = (key.0.clone(), subject);
						if self.requests[&other].attested {
							done.push((other, true));
						} else {
							self.start(other);
						}
					}
				} else {
					self.release_transfer(&key);
				}
			}
			for parent in parents {
				done.push(((parent, key.1.clone()), success));
			}
			for root in request.node_roots.into_iter().chain(request.roots) {
				if success {
					self.ready.push(root);
				} else {
					self.graph
						.lock()
						.unwrap()
						.remove_local_root(&root.id.clone().into());
					self.graph.lock().unwrap().release(&root.id);
					self.complete(
						root.sequence,
						Err(tg::error!(id=%root.id,"failed to transfer the object")),
					);
				}
			}
		}
	}

	fn complete(&mut self, sequence: u64, result: tg::Result<()>) {
		if let Some(completion) = self.local.remove(&sequence) {
			completion.send(result).ok();
			return;
		}
		let error = result.err().map(|error| {
			let tg::Either::Left(data) = error.to_data_or_id() else {
				unreachable!()
			};
			data
		});
		self.outgoing
			.push_back(GetMessage::Root(tg::sync::GetRootMessage {
				error,
				sequence,
			}));
	}

	fn answer(&self, arg: &VerifyArg, now: i64) -> Option<Output> {
		let id = Id::try_from(arg.node.clone()).ok()?;
		let subject = arg.principal.as_ref()?.to_subject();
		let mut permissions = self.graph.lock().unwrap().permissions(&id, &subject, now);
		if let Some(root) = &arg.root {
			let root = Id::try_from(root.clone()).ok()?;
			if let Some(scope) = arg.root_permissions
				&& (!scope.contains(tg::authorization::permission::Set::Object(Set::SUBTREE))
					|| !self.graph.lock().unwrap().is_descendant(
						&root.clone().into(),
						&id.clone().into(),
						arg.root_permissions,
					)) {
				return None;
			}
			if self
				.graph
				.lock()
				.unwrap()
				.permissions(&root, &subject, now)
				.contains(Set::SUBTREE)
			{
				permissions = full();
			}
		}
		let storage = self.graph.lock().unwrap().stored(&id);
		let output = Output::Object(ObjectOutput {
			entries: Vec::new(),
			permissions,
			storage,
		});
		output.satisfies(arg).then_some(output)
	}

	async fn watch(&mut self, session: &Session, arg: VerifyArg, responder: Responder<Response>) {
		let now = session.server.clock.unix_timestamp();
		let Some(principal) = arg.principal.as_ref() else {
			responder.respond(Response(Component::sync_service_response(
				&session.server,
				&arg,
				Ok(None),
			)));
			return;
		};
		if let Some(output) = self.answer(&arg, now) {
			responder.respond(Response(Component::sync_service_response(
				&session.server,
				&arg,
				Ok(Some(output)),
			)));
			return;
		}
		tangram_server_core::checkpoint!(session.server,"sync.service.request.retain",node=%arg.node).await;
		let subject = principal.to_subject();
		if !responder.ack() {
			return;
		}
		let waiter = self.next_waiter;
		self.next_waiter += 1;

		for id in std::iter::once(&arg.node).chain(&arg.root) {
			let Ok(object) = Id::try_from(id.clone()) else {
				continue;
			};
			self.watching
				.entry(object.clone())
				.or_default()
				.insert(waiter);
			self.graph.lock().unwrap().retain(&object);
			let key = (object.clone(), subject.clone());
			let transfer = self
				.active(&object)
				.cloned()
				.map(|subject| (object, subject));
			let key = if self.requests.contains_key(&key) {
				key
			} else {
				transfer.unwrap_or(key)
			};
			if let Some(request) = self.requests.get(&key) {
				self.promote(&key, (tg::sync::Priority::High, request.order.1));
			} else if self.source.is_none() {
				let hint = tg::sync::GetPrioritizeMessage {
					id: id.clone(),
					kind: None,
					priority: tg::sync::Priority::High,
					subject: subject.clone(),
				};
				self.outgoing.push_back(GetMessage::Prioritize(hint));
			}
		}
		self.waiters.insert(waiter, (arg, responder));
	}

	// Retain only verified delegations that may still be satisfied by this sync.
	fn delegate(&mut self, key: &Key, permissions: Permissions, now: i64) {
		let mut entries = Vec::new();
		for entry in permissions {
			let Some(condition) = &entry.condition else {
				continue;
			};
			if !entry.authorizes(tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)) {
				continue;
			}
			if self
				.graph
				.lock()
				.unwrap()
				.delegated(&key.0, &entry, now)
				.contains(Set::SUBTREE)
			{
				self.finish(key.clone(), true, now);
				return;
			}
			if condition.subject != key.1 || condition.root.is_some() {
				entries.push(entry);
			}
		}
		if entries.is_empty() {
			return;
		}
		for id in std::iter::once(&key.0).chain(
			entries
				.iter()
				.filter_map(|entry| entry.condition.as_ref()?.root.as_ref()),
		) {
			self.dependents
				.entry(id.clone())
				.or_default()
				.insert(key.clone());
		}
		self.delegations.insert(key.clone(), entries);
	}

	fn update_delegation(&mut self, key: &Key, now: i64) {
		let Some(entries) = self.delegations.get(key) else {
			return;
		};
		let proven = entries.iter().any(|entry| {
			self.graph
				.lock()
				.unwrap()
				.delegated(&key.0, entry, now)
				.contains(Set::SUBTREE)
		});
		if !proven && entries.iter().any(|entry| now < entry.expires_at) {
			return;
		}
		self.remove_delegation(key);
		if proven || self.requests[key].verification.is_none() {
			self.finish(key.clone(), proven, now);
		}
	}

	fn remove_delegation(&mut self, key: &Key) {
		let Some(entries) = self.delegations.remove(key) else {
			return;
		};
		for id in std::iter::once(&key.0).chain(
			entries
				.iter()
				.filter_map(|entry| entry.condition.as_ref()?.root.as_ref()),
		) {
			if let Some(keys) = self.dependents.get_mut(id) {
				keys.remove(key);
				if keys.is_empty() {
					self.dependents.remove(id);
				}
			}
		}
	}

	fn notify(&mut self, session: &Session, now: i64) {
		while let Some(id) = self.changed.pop_first() {
			if let Some(keys) = self.dependents.get(&id).cloned() {
				for key in keys {
					self.update_delegation(&key, now);
				}
			}
			if let Some(waiters) = self.watching.get(&id).cloned() {
				for waiter in waiters {
					let (arg, _) = &self.waiters[&waiter];
					if let Some(output) = self.answer(arg, now) {
						self.respond(session, waiter, Some(output));
					}
				}
			}
		}
	}

	fn respond(&mut self, session: &Session, waiter: u64, output: Option<Output>) {
		let (arg, responder) = self.remove(waiter);
		responder.respond(Response(Component::sync_service_response(
			&session.server,
			&arg,
			Ok(output),
		)));
	}

	fn remove(&mut self, waiter: u64) -> (VerifyArg, Responder<Response>) {
		let (arg, responder) = self.waiters.remove(&waiter).unwrap();
		for id in std::iter::once(&arg.node).chain(&arg.root) {
			if let Ok(id) = Id::try_from(id.clone())
				&& let Some(set) = self.watching.get_mut(&id)
			{
				if set.remove(&waiter) {
					self.graph.lock().unwrap().release(&id);
				}
				if set.is_empty() {
					self.watching.remove(&id);
				}
			}
		}
		(arg, responder)
	}

	fn prune(&mut self) {
		let cancelled = self
			.waiters
			.iter()
			.filter_map(|(id, (_, responder))| responder.is_cancelled().then_some(*id))
			.collect::<Vec<_>>();
		for id in cancelled {
			self.remove(id);
		}
	}
}

fn full() -> Set {
	let mut set = Set::NODE;
	set.insert(Set::SUBTREE);
	set
}

async fn check(
	session: &Session,
	sync: &tg::sync::Key,
	runner: Option<&tg::runner::Id>,
	root: PutRootMessage,
) -> (PutRootMessage, tg::Result<Permissions>) {
	let result = async {
		let server = &session.server;
		if root.public && runner.is_some() {
			return Err(tg::error!(unauthorized, "unexpected public root"));
		}
		if let Some(runner) = runner {
			let principal = tg::Principal::Runner(runner.clone());
			match &root.principal {
				tg::Principal::Process(id) => {
					let mut matched = false;
					if let Some(entry) = server.index.try_get_process(id).await?
						&& let Some(sandbox) = entry.sandbox
						&& let Some(sandbox) = server.index.try_get_sandbox(&sandbox).await?
						&& let Some(holder) = sandbox.runner
					{
						if &holder != runner {
							return Err(tg::error!(unauthorized, "invalid process runner"));
						}
						matched = true;
					}
					if !matched {
						server
							.components
							.process
							.authorize_with_process_control_service(session, id, &principal)
							.await?;
					}
				},
				tg::Principal::Sandbox(id) => {
					server
						.components
						.sandbox
						.authorize_with_sandbox_control_service(session, id, &principal)
						.await?;
				},
				_ => return Err(tg::error!(unauthorized, "unexpected root principal")),
			}
		} else if !session.context.principal.is_root()
			&& root.principal != session.context.principal
		{
			return Err(tg::error!(unauthorized, "invalid pull principal"));
		}
		if session.context.principal == root.principal {
			return Ok(Vec::new());
		}
		Ok(sync_permissions(session, sync, &root.principal, &root.id).await)
	}
	.await;
	(root, result)
}

async fn delegation(session: &Session, sync: &tg::sync::Key, key: Key, phase: Phase) -> Event {
	let permissions = if let Ok(principal) = key.1.try_to_principal() {
		sync_permissions(session, sync, &principal, &key.0).await
	} else {
		Vec::new()
	};
	Event::Delegation(key, permissions, phase)
}

async fn sync_permissions(
	session: &Session,
	sync: &tg::sync::Key,
	principal: &tg::Principal,
	id: &Id,
) -> Permissions {
	let arg = tangram_server_core::verify::Arg::new(id.clone())
		.optional(tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		))
		.search(false)
		.resolve_syncs(false);
	let output = match session
		.server
		.verify(session.context.origin, principal.to_subject(), arg)
		.await
	{
		Ok(output) => output,
		Err(error) => {
			tracing::warn!(error=%error.trace(),"failed to verify the sync permissions");
			return Vec::new();
		},
	};
	let now = session.server.clock.unix_timestamp();
	output
		.conditions
		.into_iter()
		.filter(|entry| entry.sync.as_ref() == Some(sync) && entry.expires_at > now)
		.map(|entry| tangram_cache::permission::Entry {
			condition: Some(entry.to_cache()),
			expires_at: entry.expires_at,
			permissions: entry.permissions.iter().collect(),
		})
		.collect()
}

async fn verify_missing(
	session: &Session,
	sync: &tg::sync::Key,
	key: Key,
	ancestors: Vec<tg::Id>,
	subtree: bool,
) -> Event {
	let result: tg::Result<bool> = async {
		let context = tangram_server_core::context::Context {
			principal: key.1.try_to_principal()?,
			..tangram_server_core::context::Context::root()
		};
		let local = session.server.session(&context);
		let resource = key.0.clone();
		let permissions = tg::authorization::permission::Set::Object(if subtree {
			Set::SUBTREE
		} else {
			Set::NODE
		});
		let storage = tg::storage::Set::Object(if subtree {
			tg::object::storage::Set::SUBTREE
		} else {
			tg::object::storage::Set::NODE
		});
		let output = local
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permissions)
					.storage(storage)
					.ancestors(ancestors)
					.current_sync(Some(sync)),
			)
			.await?;
		Ok(output.permissions.contains(permissions) && output.storage.contains(storage))
	}
	.await;
	Event::Missing(key, subtree, result.unwrap_or(false))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn id() -> Id {
		tg::Id::new_uuidv7(tg::id::Kind::Directory)
			.try_into()
			.unwrap()
	}

	fn subject() -> Subject {
		Subject::Process(tg::process::Id::new())
	}

	fn root(key: &Key, sequence: u64) -> PutRootMessage {
		PutRootMessage {
			availability: tg::object::Availability { subtree: true },
			id: key.0.clone(),
			kind: Some(tg::sync::PushKind::ScheduledOutcome),
			principal: key.1.try_to_principal().unwrap(),
			priority: tg::sync::Priority::Normal,
			public: false,
			sequence,
		}
	}

	fn roots() -> Roots {
		Roots {
			lifetime: 1,
			runner: true,
			..Default::default()
		}
	}

	fn directory(children: &[Id]) -> tg::object::Data {
		let entries = children
			.iter()
			.enumerate()
			.map(|(i, id)| {
				(
					i.to_string(),
					tg::graph::data::Edge::Object(id.clone().try_into().unwrap()),
				)
			})
			.collect();
		let leaf = tg::graph::data::DirectoryLeaf { entries };
		tg::object::Data::Directory(tg::directory::Data::Node(tg::graph::data::Directory::Leaf(
			leaf,
		)))
	}

	fn receive(state: &mut Roots, key: &Key, children: &[Id]) {
		receive_with_permissions(state, key, children, Set::SUBTREE);
	}

	fn receive_with_permissions(state: &mut Roots, key: &Key, children: &[Id], permissions: Set) {
		let index = state.nodes.iter().position(|node| node == key).unwrap();
		state.nodes.remove(index);
		let data = directory(children);
		let update = crate::graph::UpdateObjectLocalArg {
			data: Some(&data),
			id: &key.0,
			marked: Some(true),
			metadata: Some(tg::object::Metadata::default()),
			permissions: None,
			put: Some([1; 16]),
			requested: None,
			storage: Some(tg::object::storage::Set::NODE),
		};
		state.graph.lock().unwrap().update_object_local(update);
		state.receive(key.clone(), permissions, 0);
	}

	#[test]
	fn reuse_a_proven_subtree_at_any_depth_on_the_same_runner() {
		for width in [16, 128] {
			let mut state = roots();
			let first = (id(), subject());
			let children = (0..width).map(|_| id()).collect::<Vec<_>>();
			state.add(root(&first, 0), false, 0);
			receive(&mut state, &first, &children);
			for child in &children {
				receive(&mut state, &(child.clone(), first.1.clone()), &[]);
			}
			for i in 1..=width {
				let parent = (id(), subject());
				let sibling = id();
				state.add(root(&parent, i), false, 0);
				receive(&mut state, &parent, &[first.0.clone(), sibling.clone()]);
				let key = (sibling, parent.1.clone());
				assert_eq!(state.nodes, std::slice::from_ref(&key));
				receive(&mut state, &key, &[]);

				// Submitting the directory itself requires the new subject to send only the directory.
				let key = (first.0.clone(), parent.1.clone());
				state.add(root(&key, width + i), false, 0);
				assert_eq!(state.nodes, std::slice::from_ref(&key));
				receive(&mut state, &key, &children);
				assert_eq!(state.nodes, Vec::<Key>::new());
				let graph = state.graph.lock().unwrap();
				assert!(
					graph
						.permissions(&first.0, &parent.1, 0)
						.contains(Set::SUBTREE)
				);
				assert!(graph.permissions(&parent.0, &first.1, 0).is_empty());
			}
			assert_eq!(state.ready.len() as u64, 2 * width + 1);
		}
	}

	#[test]
	fn simultaneous_parents_request_the_shared_node_once() {
		for width in [16, 128] {
			let mut state = roots();
			let child = id();
			for i in 0..width {
				let parent = (id(), subject());
				state.add(root(&parent, i), false, 0);
				receive(&mut state, &parent, std::slice::from_ref(&child));
			}
			assert_eq!(state.nodes.len(), 1);
			let key = state.nodes[0].clone();
			receive(&mut state, &key, &[]);
			assert_eq!(state.ready.len() as u64, width);
			assert!(state.requests.is_empty());
		}
	}

	#[test]
	fn shared_file_uses_one_blob_transfer_in_either_order() {
		for early in [true, false] {
			let mut state = roots();
			let child = (id(), subject());
			let blob = (id(), child.1.clone());
			let parent = (id(), subject());
			let file = (child.0.clone(), parent.1.clone());
			state.add(root(&child, 0), false, 0);
			receive(&mut state, &child, std::slice::from_ref(&blob.0));
			if early {
				receive(&mut state, &blob, &[]);
			}
			state.add(root(&parent, 1), false, 0);
			receive(&mut state, &parent, std::slice::from_ref(&child.0));
			if !early {
				assert_eq!(state.nodes, std::slice::from_ref(&blob));
				assert!(state.ready.is_empty());
				assert_eq!(
					state.graph.lock().unwrap().permissions(&file.0, &file.1, 0),
					Set::empty()
				);
				let order = (
					tg::sync::Priority::High,
					Some(tg::sync::PushKind::ScheduledCommand),
				);
				state.promote(&parent, order);
				assert_eq!(state.requests[&blob].order, order);
				receive(&mut state, &blob, &[]);
			}
			assert_eq!(state.ready.len(), 2);
			assert_eq!(state.nodes, Vec::<Key>::new());
			let mut writes = state
				.graph
				.lock()
				.unwrap()
				.take_writes(&child.0, true, 0, Duration::ZERO)
				.unwrap();
			writes.extend(
				state
					.graph
					.lock()
					.unwrap()
					.take_writes(&parent.0, true, 0, Duration::ZERO)
					.unwrap(),
			);
			assert_eq!(writes.len(), 3);
			assert!(state.requests.is_empty());
		}
	}

	#[test]
	fn failed_blob_transfer_resumes_traversal_for_the_other_subject() {
		let mut state = roots();
		let child = (id(), subject());
		let blob = (id(), child.1.clone());
		let parent = (child.0.clone(), subject());
		for (sequence, key) in [(0, &child), (1, &parent)] {
			state.add(root(key, sequence), false, 0);
			if sequence == 0 {
				receive(&mut state, key, std::slice::from_ref(&blob.0));
			}
		}
		state.nodes.retain(|key| key != &blob);
		state.finish(blob.clone(), false, 0);
		assert!(state.ready.is_empty());
		receive(&mut state, &parent, std::slice::from_ref(&blob.0));
		receive(&mut state, &(blob.0, parent.1), &[]);
		assert_eq!(state.ready.len(), 1);
		assert_eq!(state.ready[0].sequence, 1);
	}

	#[test]
	fn a_delegation_can_unblock_a_second_subject_during_a_transfer() {
		let mut state = roots();
		let a = (id(), subject());
		let b = (a.0.clone(), subject());
		let child = (id(), a.1.clone());
		state.add(root(&a, 0), false, 0);
		receive(&mut state, &a, std::slice::from_ref(&child.0));
		state.add(root(&b, 1), false, 0);
		assert_eq!(state.nodes, std::slice::from_ref(&child));
		// The first subject cannot send the child. Its permission depends on
		// the second subject completing the same root.
		assert_eq!(state.nodes.pop(), Some(child.clone()));
		state.block(&child);
		let entry = tangram_cache::permission::Entry {
			condition: Some(tangram_cache::permission::Condition {
				root: Some(b.0.clone()),
				subject: b.1.clone(),
				sync: None,
			}),
			expires_at: 10,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
		};
		state.delegate(&child, vec![entry], 0);
		receive(&mut state, &b, std::slice::from_ref(&child.0));
		receive(&mut state, &(child.0.clone(), b.1), &[]);
		state.update_delegation(&child, 0);
		assert_eq!(state.ready.len(), 2);
		assert!(state.requests.is_empty());
	}

	#[test]
	fn a_proof_does_not_give_another_subject_permission() {
		let subtree = |state: &Roots, key: &Key| {
			let graph = state.graph.lock().unwrap();
			graph.permissions(&key.0, &key.1, 0).contains(Set::SUBTREE)
		};
		let secret = (id(), subject());

		// A subject that reads only the node of a parent must establish its permission on the child.
		let mut state = roots();
		state.add(root(&secret, 0), false, 0);
		receive(&mut state, &secret, &[]);
		let parent = (id(), subject());
		state.add(root(&parent, 1), false, 0);
		let children = std::slice::from_ref(&secret.0);
		receive_with_permissions(&mut state, &parent, children, Set::NODE);
		let child = (secret.0.clone(), parent.1.clone());
		assert_eq!(state.nodes, std::slice::from_ref(&child));
		assert!(!subtree(&state, &parent));
		state.nodes.clear();
		state.finish(child, false, 0);
		assert!(!subtree(&state, &parent));
		assert_eq!(state.ready.len(), 1);

		// The same applies to a subject that submits the object after or during its transfer.
		for during in [false, true] {
			let mut state = roots();
			let other = (secret.0.clone(), subject());
			state.add(root(&secret, 0), false, 0);
			if during {
				state.add(root(&other, 1), false, 0);
			}
			receive(&mut state, &secret, &[]);
			if !during {
				state.add(root(&other, 1), false, 0);
			}
			assert_eq!(state.nodes, std::slice::from_ref(&other));
			assert!(!subtree(&state, &other));
			receive(&mut state, &other, &[]);
			assert!(subtree(&state, &other));
			assert_eq!(state.ready.len(), 2);
		}
	}

	#[test]
	fn a_blocked_descendant_releases_the_transfers_above_it() {
		for permissions in [Set::NODE, Set::SUBTREE] {
			for (rooted, late) in [(true, false), (false, false), (true, true), (false, true)] {
				let mut state = roots();
				let first = subject();
				let second = subject();
				let [parent, top, shared, missing] = [(); 4].map(|()| id());
				let shared = std::slice::from_ref(&shared);
				let descendant = (missing.clone(), first.clone());
				let root_key = (top.clone(), second.clone());
				let entry = tangram_cache::permission::Entry {
					condition: Some(tangram_cache::permission::Condition {
						root: rooted.then(|| top.clone()),
						subject: second.clone(),
						sync: None,
					}),
					expires_at: 10,
					permissions: vec![tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Subtree,
					)],
				};

				// The first subject reads the shared node, but not its child.
				let key = (parent, first.clone());
				state.add(root(&key, 0), false, 0);
				receive_with_permissions(&mut state, &key, shared, Set::NODE);
				let key = (shared[0].clone(), first.clone());
				let children = std::slice::from_ref(&missing);
				receive_with_permissions(&mut state, &key, children, Set::NODE);
				assert_eq!(state.nodes.pop(), Some(descendant.clone()));

				// The second subject can wait for the shared node before or after the child is missing.
				if !late {
					state.add(root(&root_key, 1), false, 0);
					receive_with_permissions(&mut state, &root_key, shared, permissions);
					assert_eq!(state.nodes, Vec::<Key>::new());
				}
				state.block(&descendant);
				state.delegate(&descendant, vec![entry], 0);
				if late {
					state.add(root(&root_key, 1), false, 0);
					receive_with_permissions(&mut state, &root_key, shared, permissions);
				}
				let key = (shared[0].clone(), second.clone());
				receive_with_permissions(&mut state, &key, children, permissions);
				let key = (missing.clone(), second.clone());
				receive_with_permissions(&mut state, &key, &[], permissions);
				state.update_delegation(&descendant, 0);
				assert_eq!(state.ready.len(), 2);
				assert!(state.requests.is_empty());
				assert!(state.transfers.is_empty());
			}
		}
	}

	#[test]
	fn a_parent_of_a_blocked_node_releases_its_transfer() {
		let mut state = roots();
		let first = subject();
		let missing = (id(), first.clone());
		let shared = (id(), first.clone());
		let other = (shared.0.clone(), subject());
		state.add(root(&missing, 0), false, 0);
		state.nodes.clear();
		state.block(&missing);
		state.add(root(&shared, 1), false, 0);
		state.add(root(&other, 2), false, 0);
		assert_eq!(state.nodes, std::slice::from_ref(&shared));
		receive(&mut state, &shared, std::slice::from_ref(&missing.0));
		assert_eq!(state.nodes, [other]);
	}

	#[test]
	fn the_most_urgent_waiting_subject_sends_next() {
		for promote in [false, true] {
			let mut state = roots();
			let node = id();
			let keys = [(); 4].map(|()| (node.clone(), subject()));
			for (sequence, key) in (0..).zip(&keys) {
				let mut root = root(key, sequence);
				if sequence == 2 && !promote {
					root.priority = tg::sync::Priority::High;
				}
				state.add(root, false, 0);
			}
			if promote {
				let order = (tg::sync::Priority::High, state.requests[&keys[2]].order.1);
				state.promote(&keys[2], order);
				assert_eq!(state.requests[&keys[0]].order, order);
			}
			for index in [0, 2, 1, 3] {
				assert_eq!(state.nodes, std::slice::from_ref(&keys[index]));
				state.nodes.clear();
				state.finish(keys[index].clone(), false, 0);
			}
			assert!(state.requests.is_empty());
			assert!(state.transfers.is_empty());
		}
	}

	#[test]
	fn an_ordinary_sync_tracks_its_active_transfer() {
		let mut state = roots();
		state.runner = false;
		let first = (id(), subject());
		let second = (first.0.clone(), subject());
		state.add(root(&first, 0), false, 0);
		state.add(root(&second, 1), false, 0);
		assert_eq!(state.nodes, [first.clone(), second]);
		assert_eq!(state.active(&first.0), Some(&first.1));
		receive(&mut state, &first, &[]);
		assert_eq!(state.active(&first.0), None);
	}

	#[test]
	fn a_subject_specific_hit_cannot_complete_another_subject() {
		let mut state = roots();
		let a = (id(), subject());
		let b = (a.0.clone(), subject());
		state.add(root(&a, 0), false, 0);
		state.add(root(&b, 1), false, 0);
		assert_eq!(state.nodes.pop(), Some(a.clone()));
		state.cached(a, true, 0);
		assert_eq!(state.nodes, std::slice::from_ref(&b));
		assert_eq!(state.ready.len(), 1);
		receive(&mut state, &b, &[]);
		assert_eq!(state.ready.len(), 2);
	}

	#[test]
	fn repeated_roots_complete_individually_without_repeating_the_transfer() {
		let mut state = roots();
		let key = (id(), subject());
		state.add(root(&key, 0), false, 0);
		state.add(root(&key, 1), false, 0);
		assert_eq!(state.nodes.len(), 1);
		receive(&mut state, &key, &[]);
		state.add(root(&key, 2), false, 0);
		assert_eq!(state.nodes, Vec::<Key>::new());
		assert_eq!(
			state
				.ready
				.iter()
				.map(|root| root.sequence)
				.collect::<Vec<_>>(),
			[0, 1, 2]
		);
	}

	#[test]
	fn reject_a_response_until_the_request_is_sent() {
		let handle = Handle::new(mpsc::unbounded_channel().0, true, Arc::default());
		let key = (id(), subject());
		let subject = Some(key.1.clone());
		handle.queue.promote(
			&(key.0.clone(), subject.clone()),
			(tg::sync::Priority::Normal, None),
		);
		assert!(handle.receive(&key.0, subject.clone()).is_err());
		handle.try_send(key.clone(), subject.clone()).unwrap();
		assert_eq!(handle.receive(&key.0, subject.clone()).unwrap(), [key.1]);
		assert!(handle.receive(&key.0, subject).is_err());
	}

	#[test]
	fn only_outstanding_requests_with_the_same_wire_subject_are_shared() {
		let handle = Handle::new(mpsc::unbounded_channel().0, true, Arc::default());
		let id = id();
		let alice = subject();
		let bob = subject();
		let request =
			|subject: &Subject, wire| handle.try_send((id.clone(), subject.clone()), wire);

		// A response without a subject satisfies both subjects exactly once.
		assert!(request(&alice, None).is_some());
		assert!(request(&bob, None).is_none());
		assert_eq!(
			handle.receive(&id, None).unwrap(),
			[alice.clone(), bob.clone()]
		);
		assert!(handle.receive(&id, None).is_err());
		assert!(request(&bob, None).is_some());
		assert_eq!(
			handle.receive(&id, None).unwrap(),
			std::slice::from_ref(&bob)
		);

		// A runner's response satisfies just the named subject.
		assert!(request(&alice, Some(alice.clone())).is_some());
		assert!(request(&bob, Some(bob.clone())).is_some());
		assert_eq!(handle.receive(&id, Some(bob.clone())).unwrap(), [bob]);
		assert_eq!(handle.receive(&id, Some(alice.clone())).unwrap(), [alice]);
	}

	#[test]
	fn reuse_an_indexed_child_only_for_the_same_subject() {
		let mut state = roots();
		let child = (id(), subject());

		// Reuse the indexed subtree without transferring it through this sync.
		state.add(root(&child, 0), true, 0);
		let parent = (id(), child.1.clone());
		state.add(root(&parent, 1), false, 0);
		receive(&mut state, &parent, std::slice::from_ref(&child.0));
		assert_eq!(state.nodes, Vec::<Key>::new());
		assert_eq!(state.ready.len(), 2);
		let other = (id(), subject());
		state.add(root(&other, 2), false, 0);
		receive(&mut state, &other, std::slice::from_ref(&child.0));
		assert_eq!(state.nodes.len(), 1);
		assert_eq!(state.ready.len(), 2);
	}

	#[test]
	fn indexing_a_cached_directory_includes_its_new_children() {
		let mut state = roots();
		let parent = (id(), subject());
		let child = (id(), parent.1.clone());
		state.add(root(&parent, 0), false, 0);
		assert_eq!(state.nodes.pop(), Some(parent.clone()));

		// Discover the child from the directory already in the cache.
		let data = directory(std::slice::from_ref(&child.0));
		let update = crate::graph::UpdateObjectLocalArg {
			data: Some(&data),
			id: &parent.0,
			marked: None,
			metadata: Some(tg::object::Metadata::default()),
			permissions: None,
			put: None,
			requested: None,
			storage: Some(tg::object::storage::Set::NODE),
		};
		state.graph.lock().unwrap().update_object_local(update);
		state.receive(parent.clone(), Set::empty(), 0);
		receive(&mut state, &child, &[]);
		assert_eq!(state.ready.len(), 1);

		// Only the newly received child needs an object write.
		let mut graph = state.graph.lock().unwrap();
		let writes = graph
			.take_writes(&parent.0, true, 0, Duration::ZERO)
			.unwrap();
		assert_eq!(writes.len(), 1);
		assert_eq!(writes[0].id, child.0);
		assert!(
			graph
				.take_writes(&parent.0, true, 0, Duration::ZERO)
				.unwrap()
				.is_empty()
		);
	}

	#[test]
	fn indexing_a_cached_directory_includes_children_proven_by_another_subject() {
		let mut state = roots();
		let other = (id(), subject());
		let child = (id(), other.1.clone());
		state.add(root(&other, 0), false, 0);
		receive(&mut state, &other, &[child.0.clone(), id()]);
		receive(&mut state, &child, &[]);

		// Find a directory in the cache below a parent whose subtree the subject can read.
		let parent = (id(), subject());
		let cached = (id(), parent.1.clone());
		state.add(root(&parent, 1), false, 0);
		receive(&mut state, &parent, std::slice::from_ref(&cached.0));
		state.nodes.retain(|key| key != &cached);
		let data = directory(std::slice::from_ref(&child.0));
		let update = crate::graph::UpdateObjectLocalArg {
			data: Some(&data),
			id: &cached.0,
			marked: None,
			metadata: Some(tg::object::Metadata::default()),
			permissions: None,
			put: None,
			requested: None,
			storage: Some(tg::object::storage::Set::NODE),
		};
		state.graph.lock().unwrap().update_object_local(update);
		state.receive(cached, Set::empty(), 0);
		assert_eq!(state.ready.len(), 1);

		// The child needs an object write even though the root that transferred it is incomplete.
		let writes = state
			.graph
			.lock()
			.unwrap()
			.take_writes(&parent.0, true, 0, Duration::ZERO)
			.unwrap();
		let ids = writes.into_iter().map(|write| write.id).collect::<Vec<_>>();
		assert_eq!(ids, [parent.0, child.0]);
	}

	#[test]
	fn a_cached_node_completes_before_a_later_subtree_lookup() {
		let mut state = roots();
		let key = (id(), subject());
		let mut node = root(&key, 0);
		node.availability.subtree = false;
		state.add(node, false, 0);
		assert_eq!(state.nodes.pop(), Some(key.clone()));

		// Join the lookup after it has already requested just the node.
		state.add(root(&key, 1), false, 0);
		let update = crate::graph::UpdateObjectLocalArg {
			data: None,
			id: &key.0,
			marked: None,
			metadata: Some(tg::object::Metadata::default()),
			permissions: None,
			put: None,
			requested: None,
			storage: Some(tg::object::storage::Set::NODE),
		};
		state.graph.lock().unwrap().update_object_local(update);
		state.cached(key.clone(), false, 0);
		assert_eq!(state.ready.len(), 1);
		assert_eq!(state.ready.pop().unwrap().sequence, 0);
		assert_eq!(state.nodes.pop(), Some(key.clone()));
		assert!(state.requests[&key].subtree());

		// Expiring the completed root must leave the subtree request alive.
		{
			let mut graph = state.graph.lock().unwrap();
			graph.linger(key.0.clone(), 0);
			assert!(!graph.clean(0, 0, 32));
			assert_eq!(graph.permissions(&key.0, &key.1, 0), Set::NODE);
		}
		state.finish(key.clone(), false, 0);
		assert!(state.ready.is_empty());
		let mut graph = state.graph.lock().unwrap();
		assert!(!graph.clean(0, 0, 32));
		assert!(!graph.contains_node(&key.0.into()));
	}

	#[test]
	fn a_node_root_can_finish_while_its_parent_waits_for_another_subject() {
		let mut state = roots();
		let first = (id(), subject());
		let parent = (id(), subject());
		let file = (first.0.clone(), parent.1.clone());
		let blob = (id(), first.1.clone());
		state.add(root(&first, 0), false, 0);
		receive(&mut state, &first, std::slice::from_ref(&blob.0));
		state.add(root(&parent, 1), false, 0);
		receive(&mut state, &parent, std::slice::from_ref(&file.0));

		// Share the parent's child request with an independent node root.
		let mut node = root(&file, 2);
		node.availability.subtree = false;
		state.add(node, false, 0);
		assert!(state.ready.is_empty());
		receive(&mut state, &file, std::slice::from_ref(&blob.0));
		assert_eq!(state.ready.len(), 1);
		assert_eq!(state.ready.pop().unwrap().sequence, 2);
		assert_eq!(state.nodes, std::slice::from_ref(&blob));

		// Finish both subtrees with the same blob transfer.
		receive(&mut state, &blob, &[]);
		assert_eq!(state.ready.len(), 2);
		assert!(state.requests.is_empty());
		assert_eq!(state.nodes, Vec::<Key>::new());
	}

	#[test]
	fn a_node_root_does_not_require_or_prove_its_children() {
		let mut state = roots();
		let key = (id(), subject());
		let mut root = root(&key, 0);
		root.availability.subtree = false;
		state.add(root, false, 0);
		receive(&mut state, &key, &[id()]);
		assert_eq!(state.ready.len(), 1);
		assert_eq!(state.nodes, Vec::<Key>::new());
		assert_eq!(
			state.graph.lock().unwrap().permissions(&key.0, &key.1, 0),
			Set::NODE
		);
		assert_eq!(
			state.graph.lock().unwrap().stored(&key.0),
			tg::object::storage::Set::NODE
		);
	}

	#[tokio::test]
	async fn verification_promotes_only_the_requested_subject_before_the_next_batch() {
		use futures::FutureExt as _;
		let mut state = roots();
		state.runner = false;
		let slow = (id(), subject());
		let a = (id(), subject());
		let b = (a.0.clone(), subject());
		let kind = Some(tg::sync::PushKind::ScheduledCommand);
		for (sequence, key, kind) in [
			(0, &slow, Some(tg::sync::PushKind::ShortcutCommand)),
			(1, &a, kind),
			(2, &b, kind),
		] {
			let mut root = root(key, sequence);
			root.kind = kind;
			state.add(root, false, 0);
			let node = crate::queue::ObjectNode {
				descendants: true,
				eager: false,
				id: key.0.clone(),
				kind: None,
				parent: None,
				subject: Some(key.1.clone()),
			};
			let id = (node.id.clone(), node.subject.clone());
			state.queue.promote(&id, state.requests[key].order);
			state.queue.push(id, node).unwrap();
		}
		let queue = state.queue.clone();
		let batches = queue.batches(8, Duration::from_secs(60));
		tokio::pin!(batches);
		assert!(batches.next().now_or_never().is_none());
		state.promote(&b, (tg::sync::Priority::High, kind));
		assert!(state.outgoing.is_empty());
		let first = batches.next().now_or_never().unwrap().unwrap();
		assert_eq!(first.len(), 1);
		assert_eq!(first[0].subject, Some(b.1));
		queue.close();
		assert_eq!(batches.next().await.unwrap()[0].subject, Some(a.1));
		assert_eq!(batches.next().await.unwrap()[0].subject, Some(slow.1));
		assert!(batches.next().await.is_none());
	}

	#[test]
	fn promotion_reorders_queued_requests_and_never_repeats_a_sent_request() {
		let mut state = roots();
		let a = (id(), subject());
		let b = (id(), subject());
		state.add(root(&a, 0), false, 0);
		state.add(root(&b, 1), false, 0);
		let order = (
			tg::sync::Priority::High,
			Some(tg::sync::PushKind::ScheduledCommand),
		);
		state.promote(&b, order);
		state.promote(&b, order);
		assert!(matches!(
			state.outgoing.pop_front(),
			Some(GetMessage::Prioritize(_))
		));
		assert!(state.outgoing.is_empty());
		assert_eq!(state.nodes.len(), 2);
	}

	#[test]
	fn a_signed_root_requires_subtree_permission() {
		let state = roots();
		let root = id();
		let file = id();
		let subject = subject();
		state.graph.lock().unwrap().retain(&root);
		let mut arg = VerifyArg::object(file, Set::NODE, tg::object::storage::Set::empty());
		arg.principal = Some(subject.try_to_principal().unwrap());
		arg.root = Some(root.clone().into());
		state
			.graph
			.lock()
			.unwrap()
			.record(&root, subject.clone(), Set::NODE, 10);
		assert!(state.answer(&arg, 0).is_none());
		state
			.graph
			.lock()
			.unwrap()
			.record(&root, subject, full(), 10);
		assert!(state.answer(&arg, 0).is_some());
		assert!(state.answer(&arg, 11).is_none());
	}
}
