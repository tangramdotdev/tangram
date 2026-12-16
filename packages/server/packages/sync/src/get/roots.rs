use {
	crate::{Component, Key, Order, graph::Graph, service::Response},
	futures::{StreamExt as _, stream::FuturesUnordered},
	std::{
		collections::{BTreeMap, BTreeSet, VecDeque},
		sync::{Arc, Mutex},
		time::Duration,
	},
	tangram_client::{
		authorization::{Subject, permission::object::Set},
		object::Id,
		prelude::*,
		sync::{
			GetMessage, PutRootMessage,
			service::{ObjectOutput, Output, VerifyArg},
		},
	},
	tangram_index::prelude::*,
	tangram_server_core::{Session, sync::Submission},
	tangram_server_service::Reply,
	tokio::sync::{mpsc, oneshot},
};

type Completion = oneshot::Sender<tg::Result<()>>;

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
	End,
	Enqueued(tg::Result<Vec<PutRootMessage>>),
	Indexed(tg::Result<Vec<Id>>),
	Missing(Key, bool, bool),
	MissingObject(Key, Vec<tg::authorization::Token>),
	Root(PutRootMessage, tg::Result<()>),
	Stored(Key, Set),
	Submission(Option<Submission>),
	Tick,
	Verify(VerifyArg, Reply<Response>),
}

#[derive(Default)]
struct Roots {
	changed: BTreeSet<Id>,
	delegations: BTreeMap<Key, Vec<tg::authorization::Body>>,
	dependents: BTreeMap<Id, BTreeSet<Key>>,
	graph: Arc<Mutex<Graph>>,
	lifetime: i64,
	local: BTreeMap<u64, Completion>,
	next_waiter: u64,
	nodes: Vec<Key>,
	queue: Arc<crate::queue::ObjectQueue>,
	outgoing: VecDeque<GetMessage>,
	ready: Vec<PutRootMessage>,
	requests: BTreeMap<Key, RequestState>,
	source: Option<tg::Location>,
	transfers: BTreeMap<Id, Subject>,
	verify: BTreeSet<Key>,
	waiters: BTreeMap<u64, (VerifyArg, Reply<Response>)>,
	waiting: BTreeMap<Id, Vec<Key>>,
	watching: BTreeMap<Id, BTreeSet<u64>>,
}

struct RequestState {
	child: bool,
	order: Order,
	requested: bool,
	roots: Vec<PutRootMessage>,
	tokens: Arc<tg::authorization::Tokens>,
	verification: Option<futures::future::AbortHandle>,
	waiting_for: Option<Subject>,
}

impl RequestState {
	fn subtree(&self) -> bool {
		self.child || self.roots.iter().any(|root| root.availability.subtree)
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
			queue: get.queue.object.clone(),
			source,
			lifetime: i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap(),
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
				if runner.is_none() && root.principal == session.context.principal {
					get.graph.lock().unwrap().update_root_tokens(
						id,
						root.tokens.local_authorization(),
						node.options.tokens.local_authorization(),
					);
				}
				checks.push(check(session, runner.as_ref(), root));
			} else {
				Self::sync_get_node(get, initial).await?;
			}
		}
		let mut closed = false;

		let mut missing = FuturesUnordered::new();

		let mut enqueue = FuturesUnordered::new();
		let mut indexing = FuturesUnordered::new();
		let mut pending_index = Vec::new();
		let mut tick = server.clock.interval(Duration::from_secs(1));
		let mut cleaning = false;

		loop {
			let now = server.clock.unix_timestamp();

			// Replace stale checks before polling any result for the same request.
			while let Some(key) = state.verify.pop_first() {
				state.remove_delegation(&key);
				state.delegate(session, &sync, &key, now).await;
				let Some(request) = state.requests.get_mut(&key) else {
					continue;
				};
				let check = verify_missing(
					session,
					&sync,
					key,
					request.tokens.clone(),
					request.roots.iter().all(|root| root.availability.subtree),
				);
				let (check, handle) = futures::future::abortable(check);
				if let Some(old) = request.verification.replace(handle) {
					old.abort();
				}
				missing.push(check);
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
				let remote_tokens = if let Some(location) = &state.source {
					request
						.tokens
						.for_location(location)
						.local_authorization()
						.to_vec()
				} else if runner.is_none() && key.1 == session.context.principal.to_subject() {
					get.graph
						.lock()
						.unwrap()
						.get_node_remote_tokens(&key.0.clone().into())
				} else {
					Vec::new()
				};
				let local_tokens = if runner.is_some() {
					exact(&request.tokens, &key.0)
				} else {
					request.tokens.local_authorization().to_vec()
				};
				let node = crate::queue::ObjectNode {
					descendants: request.subtree(),
					eager: get.arg.eager,
					id: key.0,
					kind: None,
					local_tokens,
					parent: None,
					remote_tokens,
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
					let Ok((key, subtree, ok)) = result else { continue; };
					Event::Missing(key, subtree, ok)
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
					checks.push(check(session, runner.as_ref(), root));
				},
				Event::End => {
					closed = true;
				},
				Event::MissingObject(key, tokens) => {
					let Some(request) = state.requests.get_mut(&key) else {
						continue;
					};
					if !tokens.is_empty() {
						Arc::make_mut(&mut request.tokens)
							.inherit(&tg::authorization::Tokens::with_authorization(tokens));
					}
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
						checks.push(check(session, None, message));
					} else {
						submissions = None;
					}
				},
				Event::Missing(key, subtree, ok) => {
					// Check for permissions loaded from the shared cache during verification.
					if !ok
						&& state.requests.contains_key(&key)
						&& !state.delegations.contains_key(&key)
					{
						state.delegate(session, &sync, &key, now).await;
					}
					let Some(request) = state.requests.get_mut(&key) else {
						continue;
					};
					request.verification = None;
					if ok && !subtree {
						state.graph.lock().unwrap().store_node(&key.0);
					}
					if ok && !subtree && request.subtree() {
						state.node_ready(&key, now);
						state.verify.insert(key);
					} else if ok || !state.delegations.contains_key(&key) {
						state.finish(key, ok, now);
					}
				},
				Event::Root(root, result) => {
					if let Err(error) = result {
						if !get.roots.individual {
							return Err(error);
						}
						state.complete(root.sequence, Err(error));
						continue;
					}
					state.register(session, &sync, root, now).await;
				},
				Event::Indexed(result) => {
					for id in result? {
						state
							.graph
							.lock()
							.unwrap()
							.linger(id, server.clock.unix_timestamp() + 5);
					}
					cleaning = true;
				},
				Event::Verify(arg, reply) => state.watch(session, arg, reply).await,
				Event::Tick => {
					state.prune();
					for key in state.delegations.keys().cloned().collect::<Vec<_>>() {
						state.update_delegation(&key, now);
					}
					cleaning = get.roots.individual;
				},
				Event::Clean => {
					cleaning = state.graph.lock().unwrap().clean(now, 1024, 512);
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
	async fn register(
		&mut self,
		session: &Session,
		sync: &tg::sync::Id,
		root: PutRootMessage,
		now: i64,
	) {
		let reuse = if session.context.principal == root.principal {
			false
		} else {
			let entries =
				sync_permissions(session, sync, &root.principal, &root.id, &root.tokens, now).await;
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

	fn add(&mut self, mut root: PutRootMessage, reuse: bool, now: i64) {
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
		self.request(
			&key,
			order,
			false,
			Arc::new(std::mem::take(&mut root.tokens)),
		);
		let request = self.requests.get_mut(&key).unwrap();
		if !root.availability.subtree
			&& request.subtree()
			&& request.verification.is_some()
			&& request.roots.iter().all(|root| root.availability.subtree)
		{
			self.verify.insert(key);
		}
		request.roots.push(root);
	}

	fn request(
		&mut self,
		key: &Key,
		order: Order,
		child: bool,
		tokens: Arc<tg::authorization::Tokens>,
	) {
		if let Some(request) = self.requests.get_mut(key) {
			if !tokens.is_empty() && !Arc::ptr_eq(&request.tokens, &tokens) {
				let mut merged = (*request.tokens).clone();
				merged.inherit(&tokens);
				if merged != *request.tokens {
					request.tokens = Arc::new(merged);
					if request.verification.is_some() || self.delegations.contains_key(key) {
						self.verify.insert(key.clone());
					}
				}
			}
			request.child |= child;
			if order < request.order {
				self.promote(key, order);
			}
			return;
		}
		self.graph.lock().unwrap().retain(&key.0);
		self.transfers
			.entry(key.0.clone())
			.or_insert_with(|| key.1.clone());

		self.nodes.push(key.clone());
		self.requests.insert(
			key.clone(),
			RequestState {
				order,
				child,
				requested: true,
				roots: Vec::new(),
				tokens,
				verification: None,
				waiting_for: None,
			},
		);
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
			request.order = order;
			if request.requested {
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
			} else if let Some(subject) = &request.waiting_for {
				stack.push((key.0, subject.clone()));
			} else {
				stack.extend(
					self.graph
						.lock()
						.unwrap()
						.children(&key.0)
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
		request.requested = false;
		self.graph.lock().unwrap().prove(&key.0);
		if !request.subtree()
			|| self
				.graph
				.lock()
				.unwrap()
				.attested(&key.0, permissions)
				.contains(Set::SUBTREE)
		{
			self.finish(key, true, now);
			return;
		}
		self.node_ready(&key, now);
		if permissions.contains(Set::SUBTREE)
			&& let Some(subject) = self.transfers.get(&key.0).cloned()
			&& subject != key.1
		{
			let request = self.requests.get_mut(&key).unwrap();
			request.waiting_for = Some(subject.clone());
			let order = request.order;
			self.promote(&(key.0.clone(), subject), order);
			self.waiting.entry(key.0.clone()).or_default().push(key);
			return;
		}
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
		self.ready.extend(
			request
				.roots
				.extract_if(.., |root| !root.availability.subtree),
		);
	}

	fn expand(&mut self, key: Key, now: i64) {
		let children = self
			.graph
			.lock()
			.unwrap()
			.request_children(&key.0, &key.1, now);
		let request = self.requests.get_mut(&key).unwrap();
		request.waiting_for = None;
		let order = request.order;
		let tokens = request.tokens.clone();

		if children.is_empty() {
			self.finish(key, true, now);
			return;
		}
		for child in children {
			self.request(&(child, key.1.clone()), order, true, tokens.clone());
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
						graph.prove(&key.0);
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
			if self.transfers.get(&key.0) == Some(&key.1) {
				self.transfers.remove(&key.0);
				let waiting = self.waiting.remove(&key.0).unwrap_or_default();
				for other in waiting {
					if self
						.graph
						.lock()
						.unwrap()
						.attested(&key.0, Set::SUBTREE)
						.contains(Set::SUBTREE)
					{
						done.push((other, true));
					} else {
						self.expand(other, now);
					}
				}
			}
			for parent in parents {
				done.push(((parent, key.1.clone()), success));
			}
			for root in request.roots {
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
			permissions,
			storage,
			tokens: Vec::new(),
		});
		output.satisfies(arg).then_some(output)
	}

	async fn watch(&mut self, session: &Session, arg: VerifyArg, reply: Reply<Response>) {
		let now = session.server.clock.unix_timestamp();
		let Some(principal) = arg.principal.as_ref() else {
			reply.send(&Response(Component::sync_service_response(
				&session.server,
				&arg,
				Ok(None),
			)));
			return;
		};
		if let Some(output) = self.answer(&arg, now) {
			reply.send(&Response(Component::sync_service_response(
				&session.server,
				&arg,
				Ok(Some(output)),
			)));
			return;
		}
		tangram_server_core::checkpoint!(session.server,"sync.service.request.retain",node=%arg.node).await;
		let subject = principal.to_subject();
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
				.transfers
				.get(&object)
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
		reply.acknowledge();
		self.waiters.insert(waiter, (arg, reply));
	}

	// Retain only verified delegations that may still be satisfied by this sync.
	async fn delegate(&mut self, session: &Session, sync: &tg::sync::Id, key: &Key, now: i64) {
		let Ok(principal) = key.1.try_to_principal() else {
			return;
		};
		let entries = sync_permissions(
			session,
			sync,
			&principal,
			&key.0,
			&self.requests[key].tokens,
			now,
		)
		.await;
		let mut bodies = Vec::new();
		for body in entries {
			let Some(source) = &body.subject else {
				continue;
			};
			if !body.authorizes(tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)) {
				continue;
			}
			if self
				.graph
				.lock()
				.unwrap()
				.delegated(&key.0, &body, now)
				.contains(Set::SUBTREE)
			{
				self.finish(key.clone(), true, now);
				return;
			}
			if source != &key.1 || body.root.is_some() {
				bodies.push(body);
			}
		}
		if bodies.is_empty() {
			return;
		}
		for id in std::iter::once(&key.0).chain(bodies.iter().filter_map(|body| body.root.as_ref()))
		{
			self.dependents
				.entry(id.clone())
				.or_default()
				.insert(key.clone());
		}
		self.delegations.insert(key.clone(), bodies);
	}

	fn update_delegation(&mut self, key: &Key, now: i64) {
		let Some(bodies) = self.delegations.get(key) else {
			return;
		};
		let proven = bodies.iter().any(|body| {
			self.graph
				.lock()
				.unwrap()
				.delegated(&key.0, body, now)
				.contains(Set::SUBTREE)
		});
		if !proven && bodies.iter().any(|body| body.expires_at >= now) {
			return;
		}
		self.remove_delegation(key);
		if proven || self.requests[key].verification.is_none() {
			self.finish(key.clone(), proven, now);
		}
	}

	fn remove_delegation(&mut self, key: &Key) {
		let Some(bodies) = self.delegations.remove(key) else {
			return;
		};
		for id in std::iter::once(&key.0).chain(bodies.iter().filter_map(|body| body.root.as_ref()))
		{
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
		let (arg, reply) = self.remove(waiter);
		reply.send(&Response(Component::sync_service_response(
			&session.server,
			&arg,
			Ok(output),
		)));
	}

	fn remove(&mut self, waiter: u64) -> (VerifyArg, Reply<Response>) {
		let (arg, reply) = self.waiters.remove(&waiter).unwrap();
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
		(arg, reply)
	}

	fn prune(&mut self) {
		let cancelled = self
			.waiters
			.iter()
			.filter_map(|(id, (_, reply))| reply.is_cancelled().then_some(*id))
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
	runner: Option<&tg::runner::Id>,
	root: PutRootMessage,
) -> (PutRootMessage, tg::Result<()>) {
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
		Ok(())
	}
	.await;
	(root, result)
}

async fn sync_permissions(
	session: &Session,
	sync: &tg::sync::Id,
	principal: &tg::Principal,
	id: &Id,
	tokens: &tg::authorization::Tokens,
	now: i64,
) -> Vec<tg::authorization::Body> {
	let key = tangram_server_core::authorization::cache::Key {
		principal: principal.clone(),
		resource: id.clone().into(),
	};
	let cached = session.server.authorization_cache.get(&key, now).await;
	let cached = cached
		.into_iter()
		.filter(|entry| entry.sync.as_ref().is_some_and(|entry| &entry.id == sync))
		.map(|entry| entry.into_body(key.resource.clone()));
	let signed = exact(tokens, id)
		.into_iter()
		.filter(|token| {
			token.body.sync.as_ref() == Some(sync)
				&& session
					.server
					.components
					.authorization
					.verify_token(session, token)
		})
		.map(|token| token.body);
	cached.chain(signed).collect()
}

fn exact(tokens: &tg::authorization::Tokens, id: &Id) -> Vec<tg::authorization::Token> {
	let resource = tg::Id::from(id.clone());
	tokens
		.local_authorization()
		.iter()
		.filter(|token| token.body.resource == resource)
		.cloned()
		.collect()
}

async fn verify_missing(
	session: &Session,
	sync: &tg::sync::Id,
	key: Key,
	tokens: Arc<tg::authorization::Tokens>,
	subtree: bool,
) -> (Key, bool, bool) {
	let result: tg::Result<bool> = async {
		let context = tangram_server_core::context::Context {
			principal: key.1.try_to_principal()?,
			..tangram_server_core::context::Context::root()
		};
		let local = session.server.session(&context);
		let resource = tg::Referent::with_node_and_local_tokens(
			tg::Id::from(key.0.clone()),
			exact(&tokens, &key.0),
		);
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
			.verify(resource, permissions, storage, Some(sync))
			.await?;
		Ok(output.permissions.contains(permissions) && output.storage.contains(storage))
	}
	.await;
	(key, subtree, result.unwrap_or(false))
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
			tokens: tg::authorization::Tokens::default(),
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
		state.receive(key.clone(), Set::SUBTREE, 0);
	}

	#[test]
	fn shared_file_uses_one_blob_transfer_in_either_order() {
		for early in [true, false] {
			let mut state = Roots::default();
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
				receive(&mut state, &file, std::slice::from_ref(&blob.0));
				assert!(state.ready.is_empty());
				assert_eq!(
					state.graph.lock().unwrap().permissions(&file.0, &file.1, 0),
					Set::NODE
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
		let mut state = Roots::default();
		let child = (id(), subject());
		let blob = (id(), child.1.clone());
		let parent = (child.0.clone(), subject());
		for (sequence, key) in [(0, &child), (1, &parent)] {
			state.add(root(key, sequence), false, 0);
			receive(&mut state, key, std::slice::from_ref(&blob.0));
		}
		state.nodes.retain(|key| key != &blob);
		state.finish(blob.clone(), false, 0);
		assert!(state.ready.is_empty());
		receive(&mut state, &(blob.0, parent.1), &[]);
		assert_eq!(state.ready.len(), 1);
		assert_eq!(state.ready[0].sequence, 1);
	}

	#[test]
	fn repeated_roots_complete_individually_without_repeating_the_transfer() {
		let mut state = Roots::default();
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

		// A reply without a subject satisfies both subjects exactly once.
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

		// A runner's reply satisfies just the named subject.
		assert!(request(&alice, Some(alice.clone())).is_some());
		assert!(request(&bob, Some(bob.clone())).is_some());
		assert_eq!(handle.receive(&id, Some(bob.clone())).unwrap(), [bob]);
		assert_eq!(handle.receive(&id, Some(alice.clone())).unwrap(), [alice]);
	}

	#[test]
	fn reuse_an_indexed_child_only_for_the_same_subject() {
		let mut state = Roots::default();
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
		let mut state = Roots::default();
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
	fn a_cached_node_completes_before_a_later_subtree_lookup() {
		let mut state = Roots::default();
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
		let mut state = Roots::default();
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
		let mut state = Roots::default();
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
		let mut state = Roots::default();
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
				local_tokens: Vec::new(),
				parent: None,
				remote_tokens: Vec::new(),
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
		let mut state = Roots::default();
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
		let state = Roots::default();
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
