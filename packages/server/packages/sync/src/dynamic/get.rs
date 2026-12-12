use {
	super::{Input, Key, Order, Sender},
	crate::{
		Component,
		service::{self, Request, Response},
	},
	futures::{StreamExt as _, TryStreamExt as _, stream::FuturesUnordered},
	std::{
		collections::{BTreeMap, BTreeSet, VecDeque},
		sync::Arc,
		time::Duration,
	},
	tangram_cache::prelude::*,
	tangram_client::{
		authorization::{Subject, permission::object::Set},
		object::Id,
		prelude::*,
		sync::{
			GetMessage, Message, PutMessage, PutRootMessage,
			service::{ObjectOutput, Output, VerifyArg},
		},
	},
	tangram_index::prelude::*,
	tangram_server_core::{Session, sync::Submission},
	tangram_server_service::{Reply, Server},
	tangram_server_sync_graph::dynamic::Graph,
	tokio::sync::{mpsc, oneshot},
};

type Completion = oneshot::Sender<tg::Result<()>>;

enum Event {
	Clean,
	Enqueued(tg::Result<Vec<PutRootMessage>>),
	Indexed(tg::Result<Vec<Id>>),
	Input(tg::Result<Option<Message>>),
	Missing(Key, bool),
	Rechecked(u64, tg::Result<Option<Output>>),
	Root(PutRootMessage, tg::Result<bool>),
	Stored(Key, Set, tg::Result<tangram_index::object::put::Arg>),
	Submission(Option<Submission>),
	Tick,
	Verify(VerifyArg, Reply<Response>),
}

#[derive(Default)]
struct State {
	changed: BTreeSet<Id>,
	delegations: BTreeMap<Key, Vec<tg::authorization::Body>>,
	dependents: BTreeMap<Id, BTreeSet<Key>>,
	graph: Graph,
	lifetime: i64,
	local: BTreeMap<u64, Completion>,
	next_request: u64,
	next_waiter: u64,
	outgoing: VecDeque<GetMessage>,
	queued: BTreeSet<(Order, u64, Key)>,
	ready: Vec<PutRootMessage>,
	requests: BTreeMap<Key, RequestState>,
	source: Option<tg::Location>,
	transfers: BTreeMap<Id, Subject>,
	waiters: BTreeMap<u64, (VerifyArg, Reply<Response>)>,
	waiting: BTreeMap<Id, Vec<Key>>,
	watching: BTreeMap<Id, BTreeSet<u64>>,
}

struct RequestState {
	order: Order,
	parents: BTreeSet<(Key, u64)>,
	remaining: usize,
	requested: bool,
	roots: Vec<PutRootMessage>,
	sequence: u64,
	tokens: Arc<tg::authorization::Tokens>,
	waiting_for: Option<Subject>,
}

impl RequestState {
	fn subtree(&self) -> bool {
		!self.parents.is_empty() || self.roots.iter().any(|root| root.availability.subtree)
	}
}

impl Component {
	pub(in crate::dynamic) async fn get_roots(
		&self,
		session: &Session,
		runner: Option<tg::runner::Id>,
		mut submissions: Option<mpsc::Receiver<Submission>>,
		source: Option<tg::Location>,
		mut input: Input,
		sender: Sender,
	) -> tg::Result<()> {
		let server = &session.server;
		let sync = runner
			.as_ref()
			.map_or_else(tg::sync::Id::new, tg::sync::Id::with_runner);
		let observer = Arc::new(service::observer(server.checkpoints.clone()));
		let service = Server::start(
			&server.messenger,
			service::SUBJECT,
			&sync,
			server.config.sync.service.clone(),
			observer,
		);
		self.servers.insert(sync.clone(), service.clone());
		let _guard = std::mem::DropGuard::new(service.clone(), |service| {
			service.stop();
			self.servers
				.remove_if(&sync, |_, current| current.is_stopped());
		});
		let store_config = &session.server.config.sync.get.store;
		let store_config = match &session.server.config.cache {
			tangram_server_core::config::Cache::Fjall(_) => &store_config.fjall,
			tangram_server_core::config::Cache::Lmdb(_) => &store_config.lmdb,
			tangram_server_core::config::Cache::Memory(_) => &store_config.memory,
			tangram_server_core::config::Cache::Rocksdb(_) => &store_config.rocksdb,
			tangram_server_core::config::Cache::Scylla(_) => &store_config.scylla,
		};
		let concurrency = store_config.object_concurrency;
		let mut state = State {
			source,
			lifetime: i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap(),
			..State::default()
		};
		let mut sequence = 0;
		let mut closed = false;
		let mut draining = false;
		let mut missing = FuturesUnordered::new();
		let mut checks = FuturesUnordered::new();
		let mut rechecks = FuturesUnordered::new();
		let mut storing = FuturesUnordered::new();
		let mut enqueue = FuturesUnordered::new();
		let mut indexing = FuturesUnordered::new();
		let mut pending_index = Vec::new();
		let mut tick = server.clock.interval(Duration::from_secs(1));
		let mut cleaning = false;
		let mut disconnect = false;
		loop {
			let now = server.clock.unix_timestamp();
			state.notify(session, now);
			if !state.ready.is_empty() && enqueue.is_empty() {
				let batch = std::mem::take(&mut state.ready);
				let mut writes = state.writes(session, &batch, now);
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
			if disconnect && indexing.is_empty() && enqueue.is_empty() && state.ready.is_empty() {
				return Ok(());
			}
			if closed
				&& !draining
				&& state.requests.is_empty()
				&& enqueue.is_empty()
				&& checks.is_empty()
				&& state.ready.is_empty()
				&& storing.is_empty()
			{
				state.outgoing.push_back(GetMessage::End);
				draining = true;
			}
			let event = tokio::select! {
				result = sender.reserve(), if (!state.outgoing.is_empty() || !state.queued.is_empty()) && !disconnect => {
					if let Ok(permit) = result {
						permit.send(Ok(Message::Get(state.next_message())));
					} else {
						disconnect = true;
					}
					continue;
				},
				incoming = input.try_next(), if !disconnect && storing.len() < concurrency.max(1) => Event::Input(incoming),
				submission = async { submissions.as_mut().unwrap().recv().await }, if submissions.is_some() && !closed => Event::Submission(submission),
				Some((waiter, result)) = rechecks.next(), if !rechecks.is_empty() => Event::Rechecked(waiter, result),
				Some((root, result)) = checks.next(), if !checks.is_empty() => Event::Root(root, result),
				Some((key, permissions, result)) = storing.next(), if !storing.is_empty() => Event::Stored(key, permissions, result),
				Some(result) = indexing.next(), if !indexing.is_empty() => Event::Indexed(result),
				Some((Request::Verify(arg), reply)) = service.next() => Event::Verify(arg, reply),
				_ = tick.tick() => Event::Tick,
				() = tokio::task::yield_now(), if cleaning => Event::Clean,
				Some((key, ok)) = missing.next(), if !missing.is_empty() => Event::Missing(key, ok),
				Some(result) = enqueue.next(), if !enqueue.is_empty() => Event::Enqueued(result),
			};
			let now = server.clock.unix_timestamp();
			match event {
				Event::Input(incoming) => match incoming {
					Ok(Some(Message::Put(PutMessage::Root(root))))
						if runner.is_some() && !closed && root.sequence == sequence =>
					{
						sequence += 1;
						checks.push(check(session, &sync, runner.as_ref(), root));
					},
					Ok(Some(Message::Put(PutMessage::EndRoots))) if runner.is_some() && !closed => {
						closed = true;
					},
					Ok(Some(Message::Put(PutMessage::Node(tg::sync::PutNodeMessage::Object(
						message,
					))))) => {
						let subject = state.subject(
							&message.id,
							message.subject.clone(),
							runner.is_some(),
						)?;
						let key = (message.id.clone(), subject);
						if !state.take_request(&key) {
							return Err(tg::error!("unsolicited object"));
						}
						tangram_server_core::checkpoint!(session.server,"sync.get.input.object",id=%message.id).await;
						storing.push(store(session, key, message));
					},
					Ok(Some(Message::Put(PutMessage::Missing(message)))) => {
						let tg::Selector::Id(id) = message.selector else {
							return Err(tg::error!("expected an object"));
						};
						let id = Id::try_from(id)?;
						let subject = state.subject(&id, message.subject, runner.is_some())?;
						let key = (id, subject);
						if !state.take_request(&key) {
							return Err(tg::error!("unsolicited missing object"));
						}
						let tokens = state.requests[&key].tokens.clone();
						missing.push(verify_missing(session, &sync, key, tokens));
					},
					Ok(Some(Message::Put(PutMessage::End))) if draining => disconnect = true,
					Ok(Some(Message::Get(GetMessage::End))) if runner.is_none() => {
						sender
							.send(Ok(Message::Put(PutMessage::End)))
							.await
							.map_err(|_| tg::error!("the pull closed"))?;
					},
					Ok(Some(
						Message::Put(PutMessage::Progress(_) | PutMessage::Pending(_))
						| Message::Get(GetMessage::Progress(_)),
					)) if runner.is_none() => {},
					Ok(None) | Err(_) => disconnect = true,
					_ => return Err(tg::error!("unexpected object sync message")),
				},
				Event::Submission(submission) => {
					if let Some(Submission { completion, root }) = submission {
						state.local.insert(sequence, completion);
						let message = PutRootMessage {
							availability: root.availability,
							id: root.node.node,
							kind: root.kind,
							principal: root.principal,
							priority: root.priority,
							public: root.public,
							sequence,
							tokens: root.node.options.tokens,
						};
						sequence += 1;
						checks.push(check(session, &sync, None, message));
					} else {
						closed = true;
					}
				},
				Event::Missing(key, ok) => {
					if ok || !state.delegate(session, &sync, &key, now) {
						state.finish(key, ok, now);
					}
				},
				Event::Root(root, result) => match result {
					Err(error) => state.complete(root.sequence, Err(error)),
					Ok(reuse) => {
						let reusable = reuse
							|| exact(&root.tokens, &root.id).iter().any(|token| {
								token.body.sync.as_ref() == Some(&sync)
									&& server.components.authorization.verify_token(session, token)
									&& state
										.graph
										.delegated(&root.id, &token.body, now)
										.contains(Set::SUBTREE)
							});
						state.add(root, reusable, now);
					},
				},
				Event::Stored(key, permissions, result) => match result {
					Ok(write) => state.receive(key, write, permissions, now),
					Err(error) => {
						tracing::debug!(%error,"failed to receive the object");
						state.finish(key, false, now);
					},
				},
				Event::Indexed(result) => {
					for id in result? {
						state.graph.linger(id, server.clock.unix_timestamp() + 5);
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
					cleaning = state.graph.clean(now, 1024, 512);
				},
				Event::Enqueued(result) => {
					for root in result? {
						pending_index.push(root.id.clone());
						state.complete(root.sequence, Ok(()));
					}
				},
			}
		}
	}
}

impl State {
	fn subject(&self, id: &Id, subject: Option<Subject>, runner: bool) -> tg::Result<Subject> {
		if runner {
			return subject.ok_or_else(|| tg::error!("missing object subject"));
		}
		self.transfers
			.get(id)
			.cloned()
			.ok_or_else(|| tg::error!("unknown pull object"))
	}

	fn take_request(&mut self, key: &Key) -> bool {
		self.requests.get_mut(key).is_some_and(|request| {
			!self
				.queued
				.contains(&(request.order, request.sequence, key.clone()))
				&& std::mem::take(&mut request.requested)
		})
	}

	fn available(&self, id: &Id, subject: &Subject, now: i64) -> bool {
		self.graph
			.permissions(id, subject, now)
			.contains(Set::SUBTREE)
			&& self
				.graph
				.stored(id)
				.contains(tg::object::storage::Set::SUBTREE)
	}

	fn add(&mut self, mut root: PutRootMessage, reuse: bool, now: i64) {
		let key = (root.id.clone(), root.principal.to_subject());
		self.graph.retain(&key.0);
		if self.available(&key.0, &key.1, now) {
			self.ready.push(root);
			return;
		}
		if reuse {
			self.graph.store_subtree(&key.0);
			self.graph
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
			None,
			Arc::new(std::mem::take(&mut root.tokens)),
		);
		self.requests.get_mut(&key).unwrap().roots.push(root);
	}

	fn request(
		&mut self,
		key: &Key,
		order: Order,
		parent: Option<(Key, u64)>,
		tokens: Arc<tg::authorization::Tokens>,
	) {
		if let Some(request) = self.requests.get_mut(key) {
			if !Arc::ptr_eq(&request.tokens, &tokens) {
				Arc::make_mut(&mut request.tokens).inherit(&tokens);
			}
			if let Some(parent) = parent {
				request.parents.insert(parent);
			}
			if order < request.order {
				self.promote(key, order);
			}
			return;
		}
		self.graph.retain(&key.0);
		self.transfers
			.entry(key.0.clone())
			.or_insert_with(|| key.1.clone());
		let sequence = self.next_request;
		self.next_request += 1;
		self.queued.insert((order, sequence, key.clone()));
		self.requests.insert(
			key.clone(),
			RequestState {
				order,
				parents: parent.into_iter().collect(),
				remaining: 0,
				requested: true,
				roots: Vec::new(),
				sequence,
				tokens,
				waiting_for: None,
			},
		);
	}

	fn next_message(&mut self) -> GetMessage {
		if let Some(message) = self.outgoing.pop_front() {
			return message;
		}
		let ((priority, kind), _, key) = self.queued.pop_first().unwrap();
		let tokens = self
			.source
			.as_ref()
			.map_or_else(tg::authorization::Tokens::default, |source| {
				self.requests[&key].tokens.for_location(source)
			});
		let message = tg::sync::GetNodeMessage {
			descendants: false,
			eager: false,
			kind,
			priority,
			selector: tg::Selector::Id(key.0.into()),
			subject: self.source.is_none().then_some(key.1),
			tokens,
		};
		GetMessage::Node(message)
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
			let old = std::mem::replace(&mut request.order, order);
			if request.requested {
				if self.queued.remove(&(old, request.sequence, key.clone())) {
					self.queued.insert((order, request.sequence, key));
				} else if self.source.is_none() {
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
						.children(&key.0)
						.iter()
						.map(|id| (id.clone(), key.1.clone())),
				);
			}
		}
	}

	fn receive(
		&mut self,
		key: Key,
		write: tangram_index::object::put::Arg,
		permissions: Set,
		now: i64,
	) {
		self.graph.receive(write);
		if !self
			.graph
			.permissions(&key.0, &key.1, now)
			.contains(Set::SUBTREE)
		{
			self.graph
				.record(&key.0, key.1.clone(), Set::NODE, now + self.lifetime);
		}
		self.changed.insert(key.0.clone());
		if !self.requests[&key].subtree()
			|| self
				.graph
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
			.children(&key.0)
			.iter()
			.filter(|id| !self.available(id, &key.1, now))
			.cloned()
			.collect::<Vec<_>>();
		let request = self.requests.get_mut(&key).unwrap();
		request.waiting_for = None;
		let order = request.order;
		let tokens = request.tokens.clone();
		let sequence = request.sequence;
		request.remaining = children.len();
		if children.is_empty() {
			self.finish(key, true, now);
			return;
		}
		for child in children {
			self.request(
				&(child, key.1.clone()),
				order,
				Some((key.clone(), sequence)),
				tokens.clone(),
			);
		}
	}

	fn finish(&mut self, key: Key, success: bool, now: i64) {
		let mut done = vec![(key, success)];
		while let Some((key, success)) = done.pop() {
			let Some(request) = self.requests.remove(&key) else {
				continue;
			};
			self.graph.release(&key.0);
			if success && request.subtree() {
				self.graph.prove(&key.0);
				self.graph.store_subtree(&key.0);
				self.graph
					.record(&key.0, key.1.clone(), full(), now + self.lifetime);
			}
			self.changed.insert(key.0.clone());
			if self.transfers.get(&key.0) == Some(&key.1) {
				self.transfers.remove(&key.0);
				let waiting = self.waiting.remove(&key.0).unwrap_or_default();
				for other in waiting {
					if self
						.graph
						.attested(&key.0, Set::SUBTREE)
						.contains(Set::SUBTREE)
					{
						done.push((other, true));
					} else {
						self.expand(other, now);
					}
				}
			}
			for (parent, sequence) in request.parents {
				if let Some(parent_request) = self.requests.get_mut(&parent)
					&& parent_request.sequence == sequence
				{
					parent_request.remaining -= 1;
					if !success || parent_request.remaining == 0 {
						done.push((parent, success));
					}
				}
			}
			for root in request.roots {
				if success {
					self.ready.push(root);
				} else {
					self.graph.release(&root.id);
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
	) -> Vec<tangram_index::Write> {
		let server = &session.server;
		let expires_at =
			now + i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap();
		let mut writes = Vec::new();
		for root in batch {
			writes.extend(self.graph.take_writes(&root.id, root.availability.subtree));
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
		writes
	}
	fn answer(&self, arg: &VerifyArg, now: i64) -> Option<Output> {
		let id = Id::try_from(arg.node.clone()).ok()?;
		let subject = arg.principal.as_ref()?.to_subject();
		let mut permissions = self.graph.permissions(&id, &subject, now);
		if let Some(root) = &arg.root {
			let root = Id::try_from(root.clone()).ok()?;
			if let Some(scope) = arg.root_permissions
				&& (!scope.contains(tg::authorization::permission::Set::Object(Set::SUBTREE))
					|| !self.graph.is_descendant(&root, &id))
			{
				return None;
			}
			if self
				.graph
				.permissions(&root, &subject, now)
				.contains(Set::SUBTREE)
			{
				permissions = full();
			}
		}
		let storage = self.graph.stored(&id);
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
			self.graph.retain(&object);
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
					self.graph.release(&id);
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
	sync: &tg::sync::Id,
	runner: Option<&tg::runner::Id>,
	root: PutRootMessage,
) -> (PutRootMessage, tg::Result<bool>) {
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
		let context = tangram_server_core::context::Context {
			principal: root.principal.clone(),
			..tangram_server_core::context::Context::root()
		};
		let local = server.session(&context);
		let resource = tg::Referent::with_node_and_local_tokens(
			tg::Id::from(root.id.clone()),
			exact(&root.tokens, &root.id),
		);
		let permissions = tg::authorization::permission::Set::Object(Set::SUBTREE);
		let storage = tg::storage::Set::Object(tg::object::storage::Set::SUBTREE);
		let output = local
			.verify(resource, permissions, storage, Some(sync))
			.await?;
		Ok(output.permissions.contains(permissions) && output.storage.contains(storage))
	}
	.await;
	(root, result)
}

async fn store(
	session: &Session,
	key: Key,
	message: tg::sync::PutNodeObjectMessage,
) -> (Key, Set, tg::Result<tangram_index::object::put::Arg>) {
	let result = async {
		let id = message.id;
		let bytes = message.bytes;
		if tg::object::Id::new(id.kind(), &bytes) != id {
			return Err(tg::error!("invalid object id"));
		}
		let data = tg::object::Data::deserialize(id.kind(), bytes.clone())?;
		data.check_limits(bytes.len())?;
		let length = match &data {
			tg::object::Data::Blob(blob) => Some(blob.length()),
			_ => None,
		};
		let mut children = BTreeSet::new();
		data.children(&mut children);
		let node =
			tg::object::metadata::Node::with_data_and_size(&data, bytes.len().try_into().unwrap());
		let metadata = tg::object::Metadata {
			node,
			..Default::default()
		};
		let put = uuid::Uuid::now_v7().into_bytes();
		let arg = tangram_server_core::cache::object::put::Arg {
			bytes: Some(bytes),
			checkout_pointer: None,
			id: id.clone(),
			length,
			put,
		};
		tangram_server_core::checkpoint!(session.server,"sync.get.store.object",id=%id).await;
		session
			.server
			.components
			.object
			.put_object_batch(&session.server, vec![arg])
			.await?;
		let write = tangram_index::object::put::Arg {
			account: None,
			cached: true,
			checkout: None,
			children,
			id,
			metadata,
			permissions: Vec::new(),
			put,
			storage: tg::object::storage::Set::NODE,
			time_to_touch: session.server.config.object.time_to_touch,
			touched_at: session.server.clock.unix_timestamp(),
		};
		Ok(write)
	}
	.await;
	(key, message.permissions.unwrap_or_default(), result)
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
	fn receive(state: &mut State, key: &Key, children: &[Id]) {
		let request = &state.requests[key];
		assert!(
			state
				.queued
				.remove(&(request.order, request.sequence, key.clone()))
		);

		assert!(state.take_request(key));
		let write = tangram_index::object::put::Arg {
			account: None,
			cached: true,
			checkout: None,
			children: children.iter().cloned().collect(),
			id: key.0.clone(),
			metadata: tg::object::Metadata::default(),
			permissions: Vec::new(),
			put: [0; 16],
			storage: tg::object::storage::Set::NODE,
			time_to_touch: Duration::ZERO,
			touched_at: 0,
		};
		state.receive(key.clone(), write, Set::SUBTREE, 0);
	}

	#[test]
	fn shared_file_uses_one_blob_transfer_in_either_order() {
		for early in [true, false] {
			let mut state = State::default();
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
				assert_eq!(state.graph.permissions(&file.0, &file.1, 0), Set::NODE);
				let order = (
					tg::sync::Priority::High,
					Some(tg::sync::PushKind::ScheduledCommand),
				);
				state.promote(&parent, order);
				assert_eq!(state.requests[&blob].order, order);
				receive(&mut state, &blob, &[]);
			}
			assert_eq!(state.ready.len(), 2);
			assert!(state.queued.is_empty());
			let mut writes = state.graph.take_writes(&child.0, true);
			writes.extend(state.graph.take_writes(&parent.0, true));
			assert_eq!(writes.len(), 3);
			assert!(state.requests.is_empty());
		}
	}

	#[test]
	fn failed_blob_transfer_resumes_traversal_for_the_other_subject() {
		let mut state = State::default();
		let child = (id(), subject());
		let blob = (id(), child.1.clone());
		let parent = (child.0.clone(), subject());
		for (sequence, key) in [(0, &child), (1, &parent)] {
			state.add(root(key, sequence), false, 0);
			receive(&mut state, key, std::slice::from_ref(&blob.0));
		}
		let request = &state.requests[&blob];
		state
			.queued
			.remove(&(request.order, request.sequence, blob.clone()));
		state.finish(blob.clone(), false, 0);
		assert!(state.ready.is_empty());
		receive(&mut state, &(blob.0, parent.1), &[]);
		assert_eq!(state.ready.len(), 1);
		assert_eq!(state.ready[0].sequence, 1);
	}

	#[test]
	fn repeated_roots_complete_individually_without_repeating_the_transfer() {
		let mut state = State::default();
		let key = (id(), subject());
		state.add(root(&key, 0), false, 0);
		state.add(root(&key, 1), false, 0);
		assert_eq!(state.queued.len(), 1);
		receive(&mut state, &key, &[]);
		state.add(root(&key, 2), false, 0);
		assert!(state.queued.is_empty());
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
		let mut state = State::default();
		let key = (id(), subject());
		state.add(root(&key, 0), false, 0);
		assert!(!state.take_request(&key));
		assert!(matches!(state.next_message(), GetMessage::Node(_)));
		assert!(state.take_request(&key));
		assert!(!state.take_request(&key));
	}

	#[test]
	fn reuse_an_indexed_child_only_for_the_same_subject() {
		let mut state = State::default();
		let child = (id(), subject());

		// Reuse the indexed subtree without transferring it through this sync.
		state.add(root(&child, 0), true, 0);
		let parent = (id(), child.1.clone());
		state.add(root(&parent, 1), false, 0);
		receive(&mut state, &parent, std::slice::from_ref(&child.0));
		assert!(state.queued.is_empty());
		assert_eq!(state.ready.len(), 2);
		let other = (id(), subject());
		state.add(root(&other, 2), false, 0);
		receive(&mut state, &other, std::slice::from_ref(&child.0));
		assert_eq!(state.queued.len(), 1);
		assert_eq!(state.ready.len(), 2);
	}

	#[test]
	fn a_node_root_does_not_require_or_prove_its_children() {
		let mut state = State::default();
		let key = (id(), subject());
		let mut root = root(&key, 0);
		root.availability.subtree = false;
		state.add(root, false, 0);
		receive(&mut state, &key, &[id()]);
		assert_eq!(state.ready.len(), 1);
		assert!(state.queued.is_empty());
		assert_eq!(state.graph.permissions(&key.0, &key.1, 0), Set::NODE);
		assert_eq!(state.graph.stored(&key.0), tg::object::storage::Set::NODE);
	}

	#[test]
	fn promotion_reorders_queued_requests_and_never_repeats_a_sent_request() {
		let mut state = State::default();
		let a = (id(), subject());
		let b = (id(), subject());
		state.add(root(&a, 0), false, 0);
		state.add(root(&b, 1), false, 0);
		let order = (
			tg::sync::Priority::High,
			Some(tg::sync::PushKind::ScheduledCommand),
		);
		state.promote(&b, order);
		let GetMessage::Node(message) = state.next_message() else {
			panic!()
		};
		assert_eq!(message.subject, Some(b.1));
		assert!(message.priority.is_high());
		assert!(matches!(state.next_message(), GetMessage::Node(_)));
		state.promote(&a, order);
		state.promote(&a, order);
		assert!(matches!(state.next_message(), GetMessage::Prioritize(_)));
		assert!(state.queued.is_empty());
		assert!(state.outgoing.is_empty());
	}

	#[test]
	fn a_signed_root_requires_subtree_permission() {
		let mut state = State::default();
		let root = id();
		let file = id();
		let subject = subject();
		state.graph.retain(&root);
		let mut arg = VerifyArg::object(file, Set::NODE, tg::object::storage::Set::empty());
		arg.principal = Some(subject.try_to_principal().unwrap());
		arg.root = Some(root.clone().into());
		state.graph.record(&root, subject.clone(), Set::NODE, 10);
		assert!(state.answer(&arg, 0).is_none());
		state.graph.record(&root, subject, full(), 10);
		assert!(state.answer(&arg, 0).is_some());
		assert!(state.answer(&arg, 11).is_none());
	}
}
