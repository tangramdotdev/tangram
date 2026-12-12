use {
	crate::{Component, Key, Order, graph::Graph, service::Response},
	futures::{StreamExt as _, stream::FuturesUnordered},
	std::{
		collections::{BTreeMap, BTreeSet, VecDeque},
		sync::{Arc, Mutex},
		time::Duration,
	},
	tangram_cache::prelude::*,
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
	expected: Mutex<BTreeMap<(Id, Option<Subject>), Subject>>,
	orders: Arc<Mutex<BTreeMap<Key, Order>>>,
}

impl Handle {
	pub fn new(events: Sender) -> Self {
		Self {
			events,
			expected: Mutex::default(),
			orders: Arc::default(),
		}
	}

	pub fn available(&self, key: Key, subtree: bool) {
		self.orders.lock().unwrap().remove(&key);
		self.events.send(Event::Available(key, subtree)).ok();
	}

	pub fn sent(&self, key: Key, subject: Option<Subject>) -> tg::Result<Order> {
		let order = self.orders.lock().unwrap().remove(&key).unwrap();
		if self
			.expected
			.lock()
			.unwrap()
			.insert((key.0, subject), key.1)
			.is_some()
		{
			return Err(tg::error!("duplicate object request"));
		}
		Ok(order)
	}

	pub fn receive(&self, id: &Id, subject: Option<Subject>) -> tg::Result<Subject> {
		self.expected
			.lock()
			.unwrap()
			.remove(&(id.clone(), subject))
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
	Missing(Key, bool),
	MissingObject(Key),
	Rechecked(u64, tg::Result<Option<Output>>),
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
	orders: Arc<Mutex<BTreeMap<Key, Order>>>,
	outgoing: VecDeque<GetMessage>,
	ready: Vec<PutRootMessage>,
	remote_tokens: BTreeMap<Id, tg::authorization::tokens::Entry>,
	requests: BTreeMap<Key, RequestState>,
	source: Option<tg::Location>,
	transfers: BTreeMap<Id, Subject>,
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
		let mut state = Roots {
			graph: get.graph.clone(),
			orders: get
				.roots
				.as_ref()
				.map_or_else(Arc::default, |roots| roots.orders.clone()),
			source,
			lifetime: i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap(),
			..Default::default()
		};

		// Register the initial roots before polling the input.
		let initial = &get.arg.get;
		let mut sequence = 0;
		for node in initial {
			if let tg::Selector::Id(id) = &node.node
				&& id.kind().is_object()
			{
				let root = crate::root::initial(
					&get.arg,
					id.clone().try_into()?,
					&session.context.principal,
					sequence,
				);
				sequence += 1;
				if get.roots.is_none() {
					get.graph.lock().unwrap().update_root_tokens(
						id,
						&root.tokens.local_entry(),
						&node.options.tokens.local_entry(),
					);
				}
				state
					.remote_tokens
					.entry(root.id.clone())
					.or_default()
					.inherit(&node.options.tokens.local_entry());
				state.register(session, &sync, root, server.clock.unix_timestamp());
			} else {
				Self::sync_get_node(get, node).await?;
			}
		}
		let mut closed = get.roots.is_none();

		let mut missing = FuturesUnordered::new();
		let mut checks = FuturesUnordered::new();
		let mut rechecks = FuturesUnordered::new();

		let mut enqueue = FuturesUnordered::new();
		let mut indexing = FuturesUnordered::new();
		let mut pending_index = Vec::new();
		let mut tick = server.clock.interval(Duration::from_secs(1));
		let mut cleaning = false;

		loop {
			let now = server.clock.unix_timestamp();
			state.notify(session, now);
			for key in state.nodes.drain(..) {
				let request = &state.requests[&key];
				let subject = get.roots.as_ref().map(|roots| {
					roots
						.orders
						.lock()
						.unwrap()
						.insert(key.clone(), request.order);
					key.1.clone()
				});
				let remote_tokens = state.remote_tokens.remove(&key.0).unwrap_or_else(|| {
					state
						.source
						.as_ref()
						.map_or_else(tg::authorization::tokens::Entry::default, |location| {
							request.tokens.for_location(location).local_entry()
						})
				});
				let local_tokens = if subject.is_some() {
					tg::authorization::tokens::Entry {
						authorization: exact(&request.tokens, &key.0),
					}
				} else {
					request.tokens.local_entry()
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
				let mut writes = state.writes(session, &batch, now)?;
				let sync = sync.clone();
				enqueue.push(async move {
					let server = &session.server;
					let mut accounts = BTreeMap::new();
					for root in &batch {
						accounts
							.entry(&root.principal)
							.or_insert_with(Vec::new)
							.push(root.id.clone());
					}
					for (principal, ids) in accounts {
						if let Some(account) = server
							.components
							.usage
							.usage_account(session, principal)
							.await?
						{
							tangram_index::usage::storage::put::put_account_objects(
								&mut writes,
								&account,
								&ids,
								now,
							);
						}
					}
					server.cache.flush().await?;
					let arg = tangram_index::write::Arg { writes };
					let arg = tangram_server_core::indexer::EnqueueArg::with_index(arg);
					tangram_server_core::checkpoint!(server,"sync.get.index.enqueue",sync=%sync)
						.await;
					server.components.indexer.enqueue(server, arg).await?;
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
				&& (get.roots.is_none() || state.requests.is_empty())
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
				submission = async { submissions.as_mut().unwrap().recv().await }, if submissions.is_some() && !closed => Event::Submission(submission),
				Some((waiter, result)) = rechecks.next() => Event::Rechecked(waiter, result),
				Some((root, result)) = checks.next() => Event::Root(root, result),
				Some(result) = indexing.next() => Event::Indexed(result),
				_ = tick.tick() => Event::Tick,
				() = tokio::task::yield_now(), if cleaning => Event::Clean,
				Some((key, ok)) = missing.next() => Event::Missing(key, ok),
				Some(result) = enqueue.next() => Event::Enqueued(result),
			};
			let now = server.clock.unix_timestamp();
			match event {
				Event::Add(root) => {
					if runner.is_none() || closed || root.sequence != sequence {
						return Err(tg::error!("unexpected sync root"));
					}
					sequence += 1;
					checks.push(check(session, runner.as_ref(), root));
				},
				Event::End => {
					if closed || runner.is_none() {
						return Err(tg::error!("unexpected end of roots"));
					}
					closed = true;
				},
				Event::MissingObject(key) => {
					let tokens = state.requests[&key].tokens.clone();
					missing.push(verify_missing(session, &sync, key, tokens));
				},
				Event::Available(key, subtree) => {
					// A second root may have requested the subtree during a node lookup.
					if !subtree && state.requests[&key].subtree() {
						state.nodes.push(key);
					} else {
						state.finish(key, true, now);
					}
				},
				Event::Stored(key, permissions) => state.receive(key, permissions, now),
				Event::Submission(submission) => {
					if let Some(Submission { completion, root }) = submission {
						state.local.insert(sequence, completion);
						let message = crate::root::submitted(root, sequence);
						sequence += 1;
						checks.push(check(session, None, message));
					} else {
						closed = true;
					}
				},
				Event::Missing(key, ok) => {
					if ok || !state.delegate(session, &sync, &key, now) {
						state.finish(key, ok, now);
					}
				},
				Event::Root(root, result) => {
					if let Err(error) = result {
						state.complete(root.sequence, Err(error));
						continue;
					}
					state.register(session, &sync, root, now);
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
				Event::Verify(arg, reply) => {
					if let Some(waiter) = state.watch(session, arg, reply).await {
						let arg = state.waiters[&waiter].0.clone();
						rechecks.push(async move { (waiter, recheck(session, arg).await) });
					}
				},
				Event::Rechecked(waiter, result) => {
					if state.waiters.contains_key(&waiter)
						&& let Ok(Some(output)) = result
					{
						state.respond(session, waiter, Some(output));
					}
				},
				Event::Tick => {
					state.prune();
					for key in state.delegations.keys().cloned().collect::<Vec<_>>() {
						state.update_delegation(&key, now);
					}
					cleaning = true;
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
						pending_index.push(root.id.clone());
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
	fn register(&mut self, session: &Session, sync: &tg::sync::Id, root: PutRootMessage, now: i64) {
		let reuse = exact(&root.tokens, &root.id).iter().any(|token| {
			token.body.sync.as_ref() == Some(sync)
				&& session
					.server
					.components
					.authorization
					.verify_token(session, token)
				&& self
					.graph
					.lock()
					.unwrap()
					.delegated(&root.id, &token.body, now)
					.contains(Set::SUBTREE)
		});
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
		self.requests.get_mut(&key).unwrap().roots.push(root);
	}

	fn request(
		&mut self,
		key: &Key,
		order: Order,
		child: bool,
		tokens: Arc<tg::authorization::Tokens>,
	) {
		if let Some(request) = self.requests.get_mut(key) {
			if !Arc::ptr_eq(&request.tokens, &tokens) {
				Arc::make_mut(&mut request.tokens).inherit(&tokens);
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
				if let Some(pending) = self.orders.lock().unwrap().get_mut(&key) {
					*pending = order;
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

	fn receive(&mut self, key: Key, permissions: Set, now: i64) {
		self.requests.get_mut(&key).unwrap().requested = false;
		self.graph.lock().unwrap().prove(&key.0);
		if !self
			.graph
			.lock()
			.unwrap()
			.permissions(&key.0, &key.1, now)
			.contains(Set::SUBTREE)
		{
			self.graph.lock().unwrap().record(
				&key.0,
				key.1.clone(),
				Set::NODE,
				now + self.lifetime,
			);
		}
		self.changed.insert(key.0.clone());
		if !self.requests[&key].subtree()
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

	fn writes(
		&mut self,
		session: &Session,
		batch: &[PutRootMessage],
		now: i64,
	) -> tg::Result<Vec<tangram_index::Write>> {
		let server = &session.server;
		let expires_at =
			now + i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap();
		let mut writes = Vec::new();
		for root in batch {
			writes.extend(self.graph.lock().unwrap().take_writes(
				&root.id,
				root.availability.subtree,
				now,
				server.config.object.time_to_touch,
			)?);
			let permissions = if root.availability.subtree {
				Set::SUBTREE
			} else {
				Set::NODE
			};
			let arg = tangram_index::permission::put::Arg {
				created_at: now,
				permissions: tg::authorization::permission::Set::Object(permissions),
				resource: root.id.clone().into(),
				source: tangram_index::permission::Source::Direct {
					expires_at: Some(expires_at),
				},
				subject: root.principal.to_subject(),
				time_to_touch: Some(server.config.object.permission_time_to_touch),
				version: None,
			};
			writes.push(tangram_index::Write::PutPermission(Box::new(arg)));
		}
		Ok(writes)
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

	async fn watch(
		&mut self,
		session: &Session,
		arg: VerifyArg,
		reply: Reply<Response>,
	) -> Option<u64> {
		let now = session.server.clock.unix_timestamp();
		let Some(principal) = arg.principal.as_ref() else {
			reply.send(&Response(Component::sync_service_response(
				&session.server,
				&arg,
				Ok(None),
			)));
			return None;
		};
		if let Some(output) = self.answer(&arg, now) {
			reply.send(&Response(Component::sync_service_response(
				&session.server,
				&arg,
				Ok(Some(output)),
			)));
			return None;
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

		Some(waiter)
	}

	// Retain only verified delegations that may still be satisfied by this sync.
	fn delegate(&mut self, session: &Session, sync: &tg::sync::Id, key: &Key, now: i64) -> bool {
		let tokens = exact(&self.requests[key].tokens, &key.0);
		let mut bodies = Vec::new();
		for token in tokens {
			if token.body.sync.as_ref() != Some(sync)
				|| !session
					.server
					.components
					.authorization
					.verify_token(session, &token)
			{
				continue;
			}
			let Some(source) = &token.body.subject else {
				continue;
			};
			if !token.body.authorizes(tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)) {
				continue;
			}
			if self
				.graph
				.lock()
				.unwrap()
				.delegated(&key.0, &token.body, now)
				.contains(Set::SUBTREE)
			{
				self.finish(key.clone(), true, now);
				return true;
			}
			if source != &key.1 || token.body.root.is_some() {
				bodies.push(token.body);
			}
		}
		if bodies.is_empty() {
			return false;
		}
		for id in std::iter::once(&key.0).chain(bodies.iter().filter_map(|body| body.root.as_ref()))
		{
			self.dependents
				.entry(id.clone())
				.or_default()
				.insert(key.clone());
		}
		self.delegations.insert(key.clone(), bodies);
		true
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
		let bodies = self.delegations.remove(key).unwrap();
		for id in std::iter::once(&key.0).chain(bodies.iter().filter_map(|body| body.root.as_ref()))
		{
			if let Some(keys) = self.dependents.get_mut(id) {
				keys.remove(key);
				if keys.is_empty() {
					self.dependents.remove(id);
				}
			}
		}
		self.finish(key.clone(), proven, now);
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

// Cover indexing and cleaning between the caller's first lookup and registration.
async fn recheck(session: &Session, arg: VerifyArg) -> tg::Result<Option<Output>> {
	let tg::storage::Set::Object(storage) = arg.storage else {
		return Ok(None);
	};
	if !storage.is_empty() {
		let id = Id::try_from(arg.node.clone())?;
		if !session
			.server
			.index
			.try_get_object(&id)
			.await?
			.is_some_and(|object| object.storage.contains(storage))
		{
			return Ok(None);
		}
	}
	let tg::authorization::permission::Set::Object(permissions) = arg.permissions else {
		return Ok(None);
	};
	let output = Output::Object(ObjectOutput {
		permissions,
		storage,
		tokens: Vec::new(),
	});
	if arg.permissions.is_empty() {
		return Ok(Some(output));
	}
	if arg.root_permissions.is_some() {
		return Ok(None);
	}
	let subject = arg.principal.unwrap().to_subject();
	let checks = std::iter::once(arg.node)
		.chain(arg.root)
		.map(|resource| tangram_index::permission::get::Arg {
			resource,
			subject: subject.clone(),
		})
		.collect::<Vec<_>>();
	let permissions = session.server.index.get_permissions(&checks).await?;
	let hit = permissions.iter().enumerate().any(|(i, permissions)| {
		if i == 0 {
			arg.permissions
				.iter()
				.all(|requested| permissions.iter().any(|p| p.implies(requested)))
		} else {
			permissions.contains(&tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			))
		}
	});
	Ok(hit.then_some(output))
}

async fn check(
	session: &Session,

	runner: Option<&tg::runner::Id>,
	root: PutRootMessage,
) -> (PutRootMessage, tg::Result<()>) {
	let result = async {
		let server = &session.server;
		if root.public {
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
) -> (Key, bool) {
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
		let permissions = tg::authorization::permission::Set::Object(Set::SUBTREE);
		let storage = tg::storage::Set::Object(tg::object::storage::Set::SUBTREE);
		let output = local
			.verify(resource, permissions, storage, Some(sync))
			.await?;
		Ok(output.permissions.contains(permissions) && output.storage.contains(storage))
	}
	.await;
	(key, result.unwrap_or(false))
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
		let handle = Handle::new(mpsc::unbounded_channel().0);
		let key = (id(), subject());
		let subject = Some(key.1.clone());
		handle
			.orders
			.lock()
			.unwrap()
			.insert(key.clone(), (tg::sync::Priority::Normal, None));
		assert!(handle.receive(&key.0, subject.clone()).is_err());
		handle.sent(key.clone(), subject.clone()).unwrap();
		assert_eq!(handle.receive(&key.0, subject.clone()).unwrap(), key.1);
		assert!(handle.receive(&key.0, subject).is_err());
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
