use {
	crate::{Component, Key, Order, graph::Graph},
	futures::{StreamExt as _, future::AbortHandle, stream::FuturesUnordered},
	std::{
		collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
		sync::{Arc, Mutex},
		time::Duration,
	},
	tangram_client::{
		authorization::{Subject, permission::Set},
		prelude::*,
		sync::{GetMessage, PutRootMessage},
	},
	tangram_index::prelude::*,
	tangram_server_core::{Session, sync::Submission},
	tokio::sync::{mpsc, oneshot},
};

#[cfg(test)]
mod tests;

/// The maximum number of events to handle before polling the other futures.
const MAX_EVENTS: usize = 1024;

pub(crate) type Sender = mpsc::UnboundedSender<Event>;

pub(super) type Completion = oneshot::Sender<tg::Result<()>>;
type Permissions = Vec<tangram_cache::permission::Entry>;

/// A node and the subject that its messages name. Only a runner names the subjects.
type Name = (tg::Id, Option<Subject>);

pub(crate) enum Event {
	/// The node is not stored.
	Absent(Key),

	AddRoot(PutRootMessage),

	/// The node is stored, but its descendants may not be.
	Available(Key),

	Checked(PutRootMessage, tg::Result<Permissions>),
	Clean,
	Delegation(Key, Permissions, Step),

	/// The peer cannot send anything else.
	End,

	EndRoots,
	Enqueued(tg::Result<Vec<PutRootMessage>>),
	Indexed(tg::Result<Vec<tg::Id>>),

	/// The peer sent the node, but it is not stored yet.
	Input(Name, Set),

	/// The peer cannot send the node, but one of the ancestors may give permission on it.
	Missing(Name, Vec<tg::Id>),

	/// The peer is still looking for the node.
	Pending(tg::Id),

	/// A read waits for the node.
	Prioritize(Key),

	/// The peer found a node for the specifier, or none.
	Resolved(tg::Specifier, Option<tg::Id>),

	/// The sync needs the node with the specifier.
	Selector(tg::Specifier),

	/// The node that the peer sent is stored.
	Stored(Name, Set),

	Submission(Option<Submission>),
	Tick,
	Verified(Key, Step, bool),
}

/// A way to get a node that the peer cannot send.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Step {
	/// Find the permissions that depend on the other nodes of this sync.
	Delegation,

	/// Find the node and its descendants.
	Descendants,

	/// Find the node, and then get its children.
	Node,

	/// Find the permissions that the previous steps loaded.
	Recheck,
}

/// The nodes that a sync is getting.
#[derive(Default)]
struct Get {
	/// The nodes whose permissions changed.
	changed: BTreeSet<tg::Id>,

	/// The nodes whose children to enqueue.
	children: VecDeque<Key>,

	completions: BTreeMap<u64, Completion>,
	delegations: BTreeMap<Key, Permissions>,
	dependents: BTreeMap<tg::Id, BTreeSet<Key>>,
	eager: bool,

	/// Whether the peer cannot send anything else.
	ended: bool,

	graph: Arc<Mutex<Graph>>,

	/// The number of initial roots. The sync keeps these in the graph until it ends.
	initial: u64,

	/// The nodes of the initial roots. The peer can send these before this side asks for them.
	initial_nodes: BTreeSet<tg::Id>,

	lifetime: i64,

	/// The messages to send before any request for a node.
	messages: VecDeque<GetMessage>,

	/// Whether a pull has more than one subject.
	mixed: bool,

	next: u64,
	nodes: BTreeMap<Key, Node>,

	/// The requests for nodes, with the most urgent first.
	outgoing: BTreeMap<(Order, u64), Name>,

	queue: Arc<super::queue::Queue>,
	queued: VecDeque<Key>,
	ready: Vec<PutRootMessage>,

	/// The nodes that the peer has not answered for yet.
	requested: BTreeMap<Name, Requested>,

	runner: bool,
	sequence: u64,
	stored: VecDeque<Key>,
	subject: Option<Subject>,
	transfers: BTreeMap<tg::Id, Transfer>,

	/// The nodes that the peer is looking for or cannot send, although this side did not ask for them yet. A missing node has ancestors.
	unsolicited: HashMap<tg::Id, Option<Vec<tg::Id>>, fnv::FnvBuildHasher>,

	verify: BTreeMap<Key, Step>,
}

/// A node that a subject needs for a root or for a parent.
struct Node {
	ancestors: Vec<tg::Id>,

	/// Whether a parent needs the node.
	child: bool,

	/// Whether the children are enqueued.
	enqueued: bool,

	/// Whether the node could not be found elsewhere.
	failed: bool,

	/// Whether the peer cannot send the node.
	missing: bool,

	childless_roots: Vec<PutRootMessage>,
	order: Order,

	/// The permissions that the peer gave the subject on the node, or on a parent.
	permissions: Set,

	/// Whether the node waits for a missing node, and so cannot hold a transfer that others wait for.
	released: bool,

	/// Whether the subject needs more than the lookup in progress looks for.
	repeat: bool,

	roots: Vec<PutRootMessage>,

	/// Whether the descendants were looked for together.
	searched: bool,

	state: State,
	verification: Option<AbortHandle>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
	/// The queue stage is checking whether the node is stored.
	Queued,

	/// The peer must send the node.
	Requested,

	Stored,

	/// Another subject is transferring the node.
	Waiting(u64),
}

/// The parent that a subject needs a node for.
#[derive(Clone, Copy)]
struct Parent {
	/// The permissions that the subject has on the node through the parent.
	permissions: Set,

	/// Whether the peer sends the children of the parent without a request.
	sent: bool,
}

#[derive(Default)]
struct Requested {
	/// Whether the node arrived.
	input: bool,

	outgoing: Option<(Order, u64)>,

	/// The number of requests that the peer can still answer.
	sent: usize,

	/// Whether the peer no longer has to answer, so that a subject that needs the node must ask again.
	settled: bool,

	subjects: BTreeSet<Subject>,
}

/// The subjects of a runner take turns to transfer a node, because each needs its own permission on it.
struct Transfer {
	active: Subject,
	waiting: BTreeMap<(Order, u64), Subject>,
}

#[derive(Clone)]
enum Outcome {
	/// The subject no longer needs the node.
	Cancelled,

	Failed(tg::Error),
	Stored,
}

impl Node {
	fn descendants(&self) -> bool {
		self.child || !self.roots.is_empty()
	}

	fn rooted(&self) -> bool {
		!self.childless_roots.is_empty() || !self.roots.is_empty()
	}
}

impl Component {
	/// Get the roots and their descendants. The other stages report to this one, which alone decides what to get. Return the submitted roots that complete once the rest of the sync is indexed.
	pub(super) async fn sync_get_nodes(
		&self,
		session: &Session,
		get: &super::State,
		checkout_sender: mpsc::Sender<super::checkout::ObjectNode>,
		mut submissions: Option<mpsc::Receiver<Submission>>,
		mut events: mpsc::UnboundedReceiver<Event>,
	) -> tg::Result<Vec<Completion>> {
		let server = &session.server;
		let arg = &get.arg;
		let principal = &session.context.principal;
		let linger = server.config.sync.get.root_linger;
		let mut state = Get {
			eager: arg.eager,
			graph: get.graph.clone(),
			initial: u64::try_from(arg.get.len()).unwrap(),
			lifetime: i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap(),
			queue: get.queue.clone(),
			runner: arg.runner.is_some(),
			sequence: u64::try_from(arg.get.len()).unwrap(),
			..Default::default()
		};

		// Add the initial roots before polling the input.
		let mut checks = FuturesUnordered::new();
		let mut selectors = BTreeMap::<&tg::Specifier, tg::process::Availability>::new();
		for (sequence, root) in (0..).zip(&arg.get) {
			match &root.node.node {
				tg::Selector::Id(id) => {
					state.initial_nodes.insert(id.clone());
					let root = crate::root::initial(arg, root, id.clone(), principal, sequence);
					checks.push(check(session, get, root));
				},
				tg::Selector::Specifier(specifier) => {
					let goal = selectors.entry(specifier).or_default();
					if let tg::Availability::Process(availability) = &root.availability {
						goal.merge(availability);
					}
				},
			}
		}
		for (specifier, goal) in selectors {
			let mut graph = state.graph.lock().unwrap();
			graph.insert_local_selector(specifier.clone());
			drop(graph);
			state.enqueue_selector(specifier.clone(), true, goal);
		}
		let mut closed = false;
		let mut completions = Vec::new();

		// Keep polling all index reads together. A pending check can hold the next slot in
		// the LMDB read channel, so awaiting a separate lookup here can deadlock the sync.
		let mut verifications = FuturesUnordered::new();
		let mut enqueue = FuturesUnordered::new();
		let mut indexing = FuturesUnordered::new();
		let mut pending_index = Vec::new();
		let mut tick = server.clock.interval(Duration::from_secs(1));
		let mut cleaning = false;
		let mut handled = 0;

		loop {
			state.drain(server.clock.unix_timestamp());

			// Handle the waiting events together, so that a large sync does not poll every future for each node.
			let event = if handled < MAX_EVENTS
				&& let Ok(event) = events.try_recv()
			{
				handled += 1;
				event
			} else {
				handled = 0;

				// Replace stale verifications before polling any result for the same node.
				while let Some((key, step)) = state.verify.pop_first() {
					let Some(node) = state.nodes.get_mut(&key) else {
						continue;
					};
					let ancestors = node.ancestors.clone();
					let future = self.verify(session, get, &checkout_sender, key, ancestors, step);
					let (future, handle) = futures::future::abortable(future);
					if let Some(previous) = node.verification.replace(handle) {
						previous.abort();
					}
					verifications.push(future);
				}

				// Enqueue completed roots in batches and retain them until indexing catches up.
				if !state.ready.is_empty() && enqueue.is_empty() {
					let batch = std::mem::take(&mut state.ready);
					enqueue.push(async move {
						Self::sync_get_index_roots(session, get, &batch).await?;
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
					&& checks.is_empty()
					&& enqueue.is_empty()
					&& indexing.is_empty()
					&& pending_index.is_empty()
					&& state.is_empty()
				{
					break;
				}

				tokio::select! {
					permit = get.sender.reserve(), if state.has_messages() => {
						let mut permit = permit.map_err(|_| tg::error!("the sync closed"))?;
						while let Some(message) = state.next_message() {
							permit.send(Ok(message));
							let Ok(next) = get.sender.try_reserve() else {
								break;
							};
							permit = next;
						}
						continue;
					},
					Some(event) = events.recv() => event,
					submission = async { submissions.as_mut().unwrap().recv().await }, if submissions.is_some() => Event::Submission(submission),
					Some((root, result)) = checks.next() => Event::Checked(root, result),
					Some(result) = indexing.next() => Event::Indexed(result),
					_ = tick.tick() => Event::Tick,
					() = tokio::task::yield_now(), if cleaning => Event::Clean,
					Some(result) = verifications.next() => {
						let Ok(event) = result else {
							continue;
						};
						event
					},
					Some(result) = enqueue.next() => Event::Enqueued(result),
				}
			};
			let now = server.clock.unix_timestamp();
			match event {
				Event::Absent(key) => state.absent(&key, now),
				Event::AddRoot(root) => {
					if submissions.is_some() || closed || root.sequence != state.sequence {
						return Err(tg::error!("unexpected sync root"));
					}
					state.sequence += 1;
					checks.push(check(session, get, root));
				},
				Event::Available(key) => state.available(&key, now),
				Event::Checked(root, result) => match result {
					Ok(entries) => state.add_root(root, &entries, now),
					Err(error) => state.finish_root(root.sequence, Err(error)),
				},
				Event::Clean => {
					let mut graph = state.graph.lock().unwrap();
					cleaning = graph.clean(now, linger.capacity, 512);
				},
				Event::Delegation(key, permissions, step) => {
					state.delegate(&key, permissions, step, now);
				},
				Event::End => state.end(now)?,
				Event::EndRoots => closed = true,
				Event::Enqueued(result) => {
					for root in result? {
						// The caller's permission on the root covers its descendants in the final index write.
						if let tg::Availability::Object(availability) = &root.availability
							&& availability.subtree
							&& root.principal == *principal
						{
							let mut graph = state.graph.lock().unwrap();
							graph.set_subtree_enqueued(&root.id);
						}

						// Only the sync of a runner indexes the other kinds of nodes before it ends.
						if root.id.kind().is_object() || state.runner {
							if root.sequence >= state.initial && !get.checkout_pointers {
								pending_index.push(root.id);
							}
						} else if let Some(completion) = state.completions.remove(&root.sequence) {
							completions.push(completion);
							continue;
						}
						state.finish_root(root.sequence, Ok(()));
					}
				},
				Event::Indexed(result) => {
					let duration = i64::try_from(linger.duration.as_secs()).unwrap_or(i64::MAX);
					let until = now.saturating_add(duration);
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
				Event::Input(name, permissions) => state.input(&name, permissions)?,
				Event::Missing(name, ancestors) => state.missing(&name, &ancestors, now),
				Event::Pending(id) => state.pending(&id, now),
				Event::Prioritize(key) => state.prioritize(&key),
				Event::Resolved(specifier, id) => {
					if !state.resolve(&specifier, id.as_ref()) {
						continue;
					}
					let Some(id) = id else {
						continue;
					};
					let selector = tg::Selector::Specifier(specifier);
					for (sequence, root) in (0..).zip(&arg.get) {
						if root.node.node == selector {
							let id = id.clone();
							let root = crate::root::initial(arg, root, id, principal, sequence);
							checks.push(check(session, get, root));
						}
					}
				},
				Event::Selector(specifier) => {
					let goal = tg::process::Availability::default();
					state.enqueue_selector(specifier, false, goal);
				},
				Event::Stored(name, permissions) => state.reply(&name, permissions)?,
				Event::Submission(submission) => {
					if let Some(Submission { completion, root }) = submission {
						let root = crate::root::submitted(root, state.sequence);
						state.completions.insert(state.sequence, completion);
						state.sequence += 1;
						checks.push(check(session, get, root));
					} else {
						submissions = None;
					}
				},
				Event::Tick => {
					for key in state.delegations.keys().cloned().collect::<Vec<_>>() {
						state.update_delegation(&key, now);
					}
					cleaning = true;
				},
				Event::Verified(key, step, found) => state.verified(&key, step, found, now),
			}
		}

		// Tell the peer that this side needs nothing else.
		drop(events);
		get.queue.close();
		get.sender
			.send(Ok(GetMessage::End))
			.await
			.map_err(|error| tg::error!(!error, "failed to send the get end message"))?;

		Ok(completions)
	}

	async fn verify(
		&self,
		session: &Session,
		get: &super::State,
		checkout_sender: &mpsc::Sender<super::checkout::ObjectNode>,
		key: Key,
		ancestors: Vec<tg::Id>,
		step: Step,
	) -> Event {
		let (id, subject) = &key;
		if matches!(step, Step::Delegation | Step::Recheck) {
			let permissions = {
				let graph = get.graph.lock().unwrap();
				graph.required_permissions(id, subject, true)
			};
			let permissions = sync_permissions(session, get, subject, id, permissions).await;
			return Event::Delegation(key, permissions, step);
		}
		let descendants = step == Step::Descendants;
		let result = self
			.sync_get_index_verify(session, get, checkout_sender, &key, ancestors, descendants)
			.await;
		if let Err(error) = &result {
			tracing::debug!(%id, error = %error.trace(), "failed to verify the missing node");
		}
		Event::Verified(key, step, result.unwrap_or(false))
	}
}

impl Get {
	fn is_empty(&self) -> bool {
		self.nodes.is_empty()
			&& self.ready.is_empty()
			&& !self.has_messages()
			&& !self.graph.lock().unwrap().has_local_selectors()
	}

	/// Handle everything that the last event led to.
	fn drain(&mut self, now: i64) {
		loop {
			if let Some(key) = self.children.pop_front() {
				self.enqueue_children(&key, now);
			} else if let Some(key) = self.stored.pop_front() {
				self.stored(&key, now);
			} else if let Some(id) = self.changed.pop_first() {
				for key in self.dependents.get(&id).cloned().unwrap_or_default() {
					self.update_delegation(&key, now);
				}
			} else if let Some(key) = self.queued.pop_front() {
				let Some(node) = self.nodes.get(&key) else {
					continue;
				};
				if !key.0.kind().is_object() && key.0.kind() != tg::id::Kind::Process {
					self.absent(&key, now);
					continue;
				}
				let (descendants, order) = (node.descendants(), node.order);
				let node = super::queue::Node {
					descendants,
					key: key.clone(),
				};
				self.queue.enqueue(node, order);
			} else {
				break;
			}
		}
	}

	fn add_root(
		&mut self,
		root: PutRootMessage,
		entries: &[tangram_cache::permission::Entry],
		now: i64,
	) {
		let key = (root.id.clone(), root.principal.to_subject());
		let (id, subject) = &key;
		self.mixed |= !self.runner && self.subject.as_ref().is_some_and(|other| other != subject);
		self.subject.get_or_insert_with(|| subject.clone());

		// Skip a root that the subject already has, or whose permissions depend on another root that it has.
		let descendants = Graph::root_descendants(&root);
		let increased = {
			let mut graph = self.graph.lock().unwrap();
			graph.retain(id);
			let increased = match &root.availability {
				tg::Availability::Object(_) => false,
				tg::Availability::Process(goal) => graph.require_local_process(id, subject, goal),
			};
			if entries
				.iter()
				.any(|entry| graph.delegated(id, subject, descendants, entry, now))
			{
				graph.complete(id, subject, descendants, now + self.lifetime);
			}
			if graph.available(id, subject, descendants, now) {
				self.changed.insert(id.clone());
				self.ready.push(root);
				return;
			}
			increased
		};

		let previous = self.nodes.get(&key).map(Node::descendants);
		self.enqueue_node(&key, (root.priority, root.kind), None, false, now);
		let node = self.nodes.get_mut(&key).unwrap();
		if descendants {
			node.roots.push(root);
			if previous.is_some_and(|previous| increased || !previous) {
				self.increase(&key);
			}
			return;
		}
		node.childless_roots.push(root);

		// Get the node without waiting for another subject's descendants, or for its own.
		if matches!(node.state, State::Waiting(_)) {
			self.start(&key);
		} else if node.childless_roots.len() == 1 && node.verification.is_some() {
			self.verify.insert(key, Step::Node);
		}
	}

	fn finish_root(&mut self, sequence: u64, result: tg::Result<()>) {
		if let Some(completion) = self.completions.remove(&sequence) {
			completion.send(result).ok();
			return;
		}
		let error = result.err().map(|error| {
			let tg::Either::Left(data) = error.to_data_or_id() else {
				unreachable!()
			};
			data
		});
		let message = tg::sync::GetRootMessage { error, sequence };
		self.messages.push_back(GetMessage::Root(message));
	}

	fn enqueue_selector(
		&mut self,
		specifier: tg::Specifier,
		descendants: bool,
		goal: tg::process::Availability,
	) {
		let message = tg::sync::GetNodeMessage {
			descendants,
			eager: self.eager,
			kind: None,
			priority: tg::sync::Priority::Normal,
			process: goal,
			selector: tg::Selector::Specifier(specifier),
			subject: None,
		};
		self.messages.push_back(GetMessage::Node(message));
	}

	/// Record the answer to a specifier, and return whether the sync asked for it.
	fn resolve(&mut self, specifier: &tg::Specifier, id: Option<&tg::Id>) -> bool {
		let mut graph = self.graph.lock().unwrap();
		if !graph.resolve_local_selector(specifier, id) {
			return false;
		}

		// The peer sent the node itself as the answer.
		if let Some(id) = id {
			graph.retain(id);
			let requested = self.requested.entry((id.clone(), None)).or_default();
			requested.sent = requested.sent.max(1);
		}

		true
	}

	/// Enqueue a node for a root or for a parent. The caller adds the root.
	fn enqueue_node(
		&mut self,
		key: &Key,
		mut order: Order,
		parent: Option<Parent>,
		increased: bool,
		now: i64,
	) {
		let (id, subject) = key;
		let permissions =
			parent.map_or_else(|| Graph::empty_permissions(id), |parent| parent.permissions);
		if let Some(node) = self.nodes.get_mut(key) {
			let increased = increased || (parent.is_some() && !node.descendants());
			node.child |= parent.is_some();
			node.permissions.insert(permissions);
			if order < node.order {
				self.promote(key, order);
			}
			if increased {
				self.increase(key);
			}
			return;
		}
		let (descendants_transferred, transferred) = {
			let mut graph = self.graph.lock().unwrap();
			if graph.has_reads(id) {
				order.0 = tg::sync::Priority::High;
			}
			graph.retain(id);
			(graph.descendants_transferred(id), graph.transferred(id))
		};
		let mut node = Node {
			ancestors: Vec::new(),
			child: parent.is_some(),
			enqueued: false,
			failed: false,
			missing: false,
			childless_roots: Vec::new(),
			order,
			permissions,
			released: false,
			repeat: false,
			roots: Vec::new(),
			searched: false,
			state: State::Queued,
			verification: None,
		};
		if !self.runner {
			// One answer from the peer is enough for every subject of a pull.
			if transferred {
				self.nodes.insert(key.clone(), node);
				self.stored.push_back(key.clone());
			} else if parent.is_some_and(|parent| parent.sent) {
				node.state = State::Requested;
				self.nodes.insert(key.clone(), node);
				self.request(key, true, now);
			} else {
				self.nodes.insert(key.clone(), node);
				self.queued.push_back(key.clone());
			}
			return;
		}

		// Wait for the active transfer, unless everything below the node already arrived.
		if let Some(transfer) = self.transfers.get_mut(id) {
			if !descendants_transferred {
				let sequence = self.next;
				self.next += 1;
				let active = (id.clone(), transfer.active.clone());
				transfer.waiting.insert((order, sequence), subject.clone());
				node.state = State::Waiting(sequence);
				self.nodes.insert(key.clone(), node);
				self.promote(&active, order);
				return;
			}
		} else {
			let transfer = Transfer {
				active: subject.clone(),
				waiting: BTreeMap::new(),
			};
			self.transfers.insert(id.clone(), transfer);
		}
		self.nodes.insert(key.clone(), node);
		self.queued.push_back(key.clone());
	}

	fn enqueue_children(&mut self, key: &Key, now: i64) {
		let Some(node) = self.nodes.get_mut(key) else {
			return;
		};
		if !self.graph.lock().unwrap().has_children(&key.0) {
			return;
		}
		node.enqueued = true;
		let order = node.order;
		let state = node.state;
		let permitted = self.permitted(key);
		let (id, subject) = key;
		let (children, transferred) = {
			let mut graph = self.graph.lock().unwrap();
			let children = graph.enqueue_children(id, subject, permitted, now);
			(children, graph.transferred(id))
		};

		// An eager peer sends the children of each node that it sends.
		let sent = self.eager && (transferred || state == State::Requested);
		let mut released = false;
		for child in children {
			let parent = Parent {
				permissions: child.permissions,
				sent,
			};
			let key = (child.id, subject.clone());
			self.enqueue_node(&key, order, Some(parent), child.increased, now);
			released |= self.nodes.get(&key).is_some_and(|node| node.released);
		}
		if released {
			self.release_transfers(key);
		}
	}

	/// Whether the subject has permission on everything that it needs below the node, so that it can use what this sync already transferred. Only the subjects of a runner have to prove it.
	fn permitted(&self, key: &Key) -> bool {
		if !self.runner {
			return true;
		}
		let (id, subject) = key;
		let required = {
			let graph = self.graph.lock().unwrap();
			graph.required_permissions(id, subject, true)
		};
		self.nodes[key].permissions.contains(required)
	}

	/// Get more of a node, because a root or a parent now needs more of it.
	fn increase(&mut self, key: &Key) {
		let name = self.name(key);
		let node = self.nodes.get_mut(key).unwrap();
		if matches!(node.state, State::Waiting(_)) {
			return;
		}
		if node.state == State::Queued {
			node.repeat = true;
			return;
		}

		// The peer gives a runner's subject permission on a process each time that it sends the process, so get it again.
		if self.runner && !key.0.kind().is_object() {
			let requested = self.requested.get(&name);
			if node.state == State::Stored {
				node.enqueued = false;
				node.state = State::Queued;
				self.queued.push_back(key.clone());
			} else if requested.is_none_or(|requested| requested.outgoing.is_none()) {
				node.repeat = true;
			}
			return;
		}

		// Tell the peer, unless it learns the same from the parents or the request is still to be sent.
		let requested = self.requested.get(&name);
		let outgoing = requested.is_some_and(|requested| requested.outgoing.is_some());
		let input = requested.is_some_and(|requested| requested.input);
		let needed = if self.eager {
			node.rooted()
		} else {
			!key.0.kind().is_object()
		};
		let order = node.order;
		if needed && !outgoing && !node.missing {
			let message = self.get_message(&name, order);
			self.messages.push_back(message);
		}

		// Get the children again, and load them if the last lookup did not.
		let transferred = self.graph.lock().unwrap().transferred(&key.0);
		let node = self.nodes.get_mut(key).unwrap();
		if input || (transferred && node.state == State::Stored) {
			self.children.push_back(key.clone());
		} else if node.state == State::Stored {
			node.enqueued = false;
			node.state = State::Queued;
			self.queued.push_back(key.clone());
		}
	}

	fn name(&self, key: &Key) -> Name {
		(key.0.clone(), self.runner.then(|| key.1.clone()))
	}

	/// Wait for the peer to send the node, and ask for it unless it is already coming.
	fn request(&mut self, key: &Key, sent: bool, now: i64) {
		let name = self.name(key);
		let order = self.nodes[key].order;
		let unsolicited = self.unsolicited.get(&key.0).cloned();
		if let Some(Some(ancestors)) = unsolicited {
			self.search(key, ancestors, true, now);
			return;
		}
		let requested = self.requested.entry(name.clone()).or_default();
		requested.subjects.insert(key.1.clone());
		if requested.input {
			self.children.push_back(key.clone());
		} else if let Some(outgoing) = &mut requested.outgoing {
			if order < outgoing.0 {
				self.outgoing.remove(outgoing);
				outgoing.0 = order;
				self.outgoing.insert(*outgoing, name);
			}
		} else if self.ended {
			requested.subjects.remove(&key.1);
			self.search(key, Vec::new(), true, now);
			return;
		} else if sent && requested.sent == 0 {
			requested.sent = 1;
		} else if requested.sent == 0 || requested.settled {
			let outgoing = (order, self.next);
			self.next += 1;
			requested.outgoing = Some(outgoing);
			self.outgoing.insert(outgoing, name);
		}
		if unsolicited.is_some() {
			self.search(key, Vec::new(), false, now);
		}
	}

	fn has_messages(&self) -> bool {
		!self.messages.is_empty() || !self.outgoing.is_empty()
	}

	fn next_message(&mut self) -> Option<GetMessage> {
		if let Some(message) = self.messages.pop_front() {
			return Some(message);
		}
		let ((order, _), name) = self.outgoing.pop_first()?;
		let requested = self.requested.get_mut(&name).unwrap();
		requested.outgoing = None;
		requested.sent += 1;
		requested.settled = false;

		Some(self.get_message(&name, order))
	}

	/// Ask the peer for everything that the subjects need from the node.
	fn get_message(&self, name: &Name, order: Order) -> GetMessage {
		let (id, subject) = name;

		// The peer gets a request for each child from a runner's subject.
		let descendants = subject.is_none()
			&& (!id.kind().is_object() || {
				let requested = self.requested.get(name);
				let mut subjects = requested.into_iter().flat_map(|node| &node.subjects);
				subjects.any(|subject| {
					let key = (id.clone(), subject.clone());
					self.nodes.get(&key).is_some_and(Node::descendants)
				})
			});
		let process = {
			let graph = self.graph.lock().unwrap();
			match subject {
				Some(subject) => graph.subject_process_goal(id, subject),
				None => graph.local_process_goal(id),
			}
		};
		GetMessage::Node(tg::sync::GetNodeMessage {
			descendants,
			eager: self.eager,
			kind: order.1,
			priority: order.0,
			process,
			selector: tg::Selector::Id(id.clone()),
			subject: subject.clone(),
		})
	}

	/// Get a node that is not stored from the peer.
	fn absent(&mut self, key: &Key, now: i64) {
		let Some(node) = self.nodes.get_mut(key) else {
			self.release_cancelled(&key.0);
			return;
		};
		if node.state != State::Queued {
			return;
		}
		node.repeat = false;
		node.state = State::Requested;
		if !self.runner && self.graph.lock().unwrap().transferred(&key.0) {
			self.stored.push_back(key.clone());
		} else {
			self.request(key, false, now);
		}
	}

	/// Use a node that was already stored.
	fn available(&mut self, key: &Key, now: i64) {
		let (id, subject) = key;
		let node = self.nodes.get(key);
		let descendants = node.is_none_or(Node::descendants);
		let (available, complete, has_children, availability) = {
			let graph = self.graph.lock().unwrap();
			(
				graph.available(id, subject, descendants, now),
				graph.available(id, subject, true, now),
				graph.has_children(id),
				graph.availability(id, subject, now),
			)
		};

		// Tell the peer what it can skip, or that it can look up the children. Another subject of a pull may still need an answer.
		let queued = node.is_some_and(|node| node.state == State::Queued);
		if let Some(mut availability) = availability {
			let lookup = queued && descendants && !complete;
			let skip = !self.mixed
				&& match &availability {
					tg::Availability::Object(availability) => availability.subtree,
					tg::Availability::Process(availability) => {
						Graph::process_any_available(availability)
					},
				};
			if self.mixed
				&& let tg::Availability::Process(availability) = &mut availability
			{
				*availability = tg::process::Availability::default();
			}
			if lookup || skip {
				self.send_available(key, availability);
			}
		}

		let Some(node) = self.nodes.get_mut(key) else {
			self.release_cancelled(&key.0);
			return;
		};
		if available {
			self.finish(key, Outcome::Stored, now);
		} else if node.state == State::Queued {
			if std::mem::take(&mut node.repeat) || !has_children {
				self.ready.append(&mut node.childless_roots);
				self.queued.push_back(key.clone());
			} else {
				self.stored.push_back(key.clone());
			}
		}
	}

	fn send_available(&mut self, key: &Key, availability: tg::Availability) {
		let id = key.0.clone();
		let subject = self.runner.then(|| key.1.clone());
		let message = match availability {
			tg::Availability::Object(availability) => {
				tg::sync::GetAvailableMessage::Object(tg::sync::GetAvailableObjectMessage {
					availability,
					id: id.try_into().unwrap(),
					subject,
				})
			},
			tg::Availability::Process(availability) => {
				tg::sync::GetAvailableMessage::Process(tg::sync::GetAvailableProcessMessage {
					availability,
					id: id.try_into().unwrap(),
					subject,
				})
			},
		};
		self.messages.push_back(GetMessage::Available(message));
	}

	/// Enqueue the children of a node as soon as it arrives.
	fn input(&mut self, name: &Name, permissions: Set) -> tg::Result<()> {
		let (id, subject) = name;

		// A runner can only give a subject the nodes that this side asked for.
		if subject.is_some() && self.requested.get(name).is_none_or(|node| node.sent == 0) {
			return Err(tg::error!(%id, "received an unsolicited node"));
		}
		self.unsolicited.remove(id);

		// The children of a process are not known until it is stored.
		let permissions = Graph::normalize_permissions(permissions);
		let has_children = self.graph.lock().unwrap().has_children(id);
		let requested = self.requested.entry(name.clone()).or_default();
		requested.input = true;
		if let Some(outgoing) = requested.outgoing.take() {
			self.outgoing.remove(&outgoing);
		}
		for subject in &requested.subjects {
			let key = (id.clone(), subject.clone());
			let Some(node) = self.nodes.get_mut(&key) else {
				continue;
			};
			node.permissions.insert(permissions);

			// A node that the peer will send again waits for the permissions that come with it.
			if node.descendants() && has_children && !node.repeat {
				self.children.push_back(key);
			}
		}

		Ok(())
	}

	/// Continue for each subject that waited for the peer to send the node.
	fn reply(&mut self, name: &Name, permissions: Set) -> tg::Result<()> {
		if !self.requested.get(name).is_some_and(|node| node.input) {
			self.input(name, permissions)?;
		}
		let mut requested = self.requested.remove(name).unwrap();
		let subjects = std::mem::take(&mut requested.subjects);
		if requested.sent > 1 {
			requested.input = false;
			requested.sent -= 1;
			requested.settled = true;
			self.requested.insert(name.clone(), requested);
		}
		if subjects.is_empty() {
			self.release_cancelled(&name.0);
		}
		for subject in subjects {
			self.stored.push_back((name.0.clone(), subject));
		}

		Ok(())
	}

	/// Let the graph of a runner drop a node that was found after the last subject stopped needing it. The other syncs index every node that arrived.
	fn release_cancelled(&self, id: &tg::Id) {
		if self.runner {
			let mut graph = self.graph.lock().unwrap();
			graph.retain(id);
			graph.release(id);
		}
	}

	/// Get the children of a node that is stored, or finish it.
	fn stored(&mut self, key: &Key, now: i64) {
		let Some(node) = self.nodes.get_mut(key) else {
			return;
		};
		node.state = State::Stored;
		self.ready.append(&mut node.childless_roots);

		// The peer answered before the subject needed more of the node.
		if self.runner && std::mem::take(&mut node.repeat) {
			node.enqueued = false;
			node.state = State::Queued;
			self.queued.push_back(key.clone());
			return;
		}
		let (id, subject) = key;
		let (has_children, transferred) = {
			let mut graph = self.graph.lock().unwrap();
			graph.complete(id, subject, false, now + self.lifetime);
			(graph.has_children(id), graph.descendants_transferred(id))
		};
		self.changed.insert(id.clone());
		if self.nodes[key].descendants() && !(transferred && self.permitted(key)) {
			let node = self.nodes.get_mut(key).unwrap();
			if !has_children {
				node.state = State::Queued;
				self.queued.push_back(key.clone());
				return;
			}
			if !node.enqueued {
				self.enqueue_children(key, now);
			}
			if self.graph.lock().unwrap().has_pending_children(id, subject) {
				return;
			}
		}
		self.finish(key, Outcome::Stored, now);
	}

	/// Look elsewhere for the nodes that the peer did not send.
	fn end(&mut self, now: i64) -> tg::Result<()> {
		if self.graph.lock().unwrap().has_local_selectors() {
			return Err(tg::error!("the peer did not send every node"));
		}
		self.ended = true;
		let names = self
			.requested
			.iter()
			.filter(|(_, requested)| !requested.input)
			.map(|(name, _)| name.clone())
			.collect::<Vec<_>>();
		for name in names {
			self.missing(&name, &[], now);
		}

		Ok(())
	}

	fn missing(&mut self, name: &Name, ancestors: &[tg::Id], now: i64) {
		let (id, _) = name;
		let unsolicited = self.eager || self.initial_nodes.contains(id);
		if unsolicited {
			self.unsolicited
				.insert(id.clone(), Some(ancestors.to_vec()));
		}
		let Some(requested) = self.requested.get_mut(name) else {
			return;
		};
		requested.input = false;
		requested.sent = requested.sent.saturating_sub(1);
		requested.settled = true;
		let subjects = std::mem::take(&mut requested.subjects);
		if let Some(outgoing) = requested.outgoing.take() {
			self.outgoing.remove(&outgoing);
		}
		if requested.sent == 0 {
			self.requested.remove(name);
		}
		for subject in subjects {
			self.search(&(id.clone(), subject), ancestors.to_vec(), true, now);
		}
	}

	fn pending(&mut self, id: &tg::Id, now: i64) {
		let name = (id.clone(), None);
		let subjects = self
			.requested
			.get(&name)
			.map_or_default(|requested| requested.subjects.clone());
		if subjects.is_empty() {
			self.unsolicited.entry(id.clone()).or_default();
		}
		for subject in subjects {
			self.search(&(id.clone(), subject), Vec::new(), false, now);
		}
	}

	/// Look for a node elsewhere, because the peer may not be able to send it.
	fn search(&mut self, key: &Key, ancestors: Vec<tg::Id>, missing: bool, now: i64) {
		let Some(node) = self.nodes.get_mut(key) else {
			return;
		};
		if node.state != State::Requested {
			return;
		}
		node.missing |= missing;

		// Only the peer can supply the other kinds of nodes.
		if !key.0.kind().is_object() && key.0.kind() != tg::id::Kind::Process {
			self.fail(key, now);
			return;
		}
		let restart = !ancestors.is_empty() && node.ancestors != ancestors;
		if restart {
			node.ancestors = ancestors;
			node.failed = false;
		}
		let failed = node.failed;
		let running = node.verification.is_some();

		// The verification can depend on a transfer that waits for this node.
		if missing {
			self.release_transfers(key);
		}
		if failed {
			self.fail(key, now);
		} else if restart
			|| !(running || self.delegations.contains_key(key) || self.verify.contains_key(key))
		{
			self.verify.insert(key.clone(), Step::Delegation);
		}
	}

	fn verified(&mut self, key: &Key, step: Step, found: bool, now: i64) {
		let Some(node) = self.nodes.get_mut(key) else {
			return;
		};
		node.verification = None;
		if !found {
			if step == Step::Descendants {
				self.verify.insert(key.clone(), Step::Node);
			} else if !self.delegations.contains_key(key) {
				self.verify.insert(key.clone(), Step::Recheck);
			}
			return;
		}
		let (id, subject) = key;
		let descendants = node.descendants();
		if self
			.graph
			.lock()
			.unwrap()
			.available(id, subject, descendants, now)
		{
			self.finish(key, Outcome::Stored, now);
		} else if self.runner && descendants && !node.searched {
			node.searched = true;
			self.ready.append(&mut node.childless_roots);
			self.graph
				.lock()
				.unwrap()
				.complete(id, subject, false, now + self.lifetime);
			self.changed.insert(id.clone());
			self.verify.insert(key.clone(), Step::Descendants);
		} else {
			self.stored.push_back(key.clone());
		}
	}

	/// Fail a node that could not be found, unless the peer may still send it.
	fn fail(&mut self, key: &Key, now: i64) {
		let node = self.nodes.get_mut(key).unwrap();
		if !node.missing {
			node.failed = true;
			return;
		}
		let id = &key.0;
		let error = match id.kind() {
			tg::id::Kind::Process => tg::error!(%id, "failed to find the process"),
			kind if kind.is_object() => tg::error!(%id, "failed to find the object"),
			_ => tg::error!(%id, "failed to find the node"),
		};
		self.finish(key, Outcome::Failed(error), now);
	}

	fn finish(&mut self, key: &Key, outcome: Outcome, now: i64) {
		let mut stack = vec![(key.clone(), outcome)];
		while let Some((key, outcome)) = stack.pop() {
			let Some(node) = self.nodes.remove(&key) else {
				continue;
			};
			let (id, subject) = &key;
			if let Some(handle) = &node.verification {
				handle.abort();
			}
			self.verify.remove(&key);
			self.remove_delegation(&key);
			let failed = matches!(outcome, Outcome::Failed(_));
			let stored = matches!(outcome, Outcome::Stored);
			self.leave(&key, &node, !failed);
			let (finished, transferred) = {
				let mut graph = self.graph.lock().unwrap();
				if stored {
					graph.complete(id, subject, node.descendants(), now + self.lifetime);
				}
				let finished = graph.finish_node(id, subject, stored);
				(finished, stored && graph.descendants_transferred(id))
			};
			self.changed.insert(id.clone());

			// Complete the other subjects that have permission, and let the rest send the node to establish theirs.
			if let State::Waiting(sequence) = node.state {
				if let Some(transfer) = self.transfers.get_mut(id) {
					transfer.waiting.remove(&(node.order, sequence));
				}
			} else if self.active(id) == Some(subject) {
				if transferred {
					let transfer = self.transfers.remove(id).unwrap();
					for subject in transfer.waiting.into_values() {
						let other = (id.clone(), subject);
						if self.permitted(&other) {
							stack.push((other, Outcome::Stored));
						} else {
							self.start(&other);
						}
					}
				} else {
					self.release_transfer(&key);
				}
			}

			// Cancel the children that only this node needed. The siblings of a failed node continue, because another attempt can use them.
			if !failed {
				for id in finished.orphans {
					let orphan = (id, subject.clone());
					if let Some(node) = self.nodes.get_mut(&orphan) {
						node.child = false;
						if !node.rooted() {
							stack.push((orphan, Outcome::Cancelled));
						}
					}
				}
			}
			for id in finished.parents {
				let parent = (id, subject.clone());
				if let Some(node) = self.nodes.get(&parent)
					&& (failed || node.state == State::Stored)
				{
					stack.push((parent, outcome.clone()));
				}
			}

			for root in node.childless_roots.into_iter().chain(node.roots) {
				match &outcome {
					Outcome::Cancelled => unreachable!(),
					Outcome::Failed(error) => {
						if root.sequence >= self.initial {
							self.graph.lock().unwrap().release(&root.id);
						}
						self.finish_root(root.sequence, Err(error.clone()));
					},
					Outcome::Stored => self.ready.push(root),
				}
			}
		}
	}

	/// Stop waiting for the peer to send a node, and tell it to stop looking for a node that the subject has.
	fn leave(&mut self, key: &Key, node: &Node, available: bool) {
		let name = self.name(key);
		let Some(requested) = self.requested.get_mut(&name) else {
			return;
		};
		if !requested.subjects.remove(&key.1) || !requested.subjects.is_empty() {
			return;
		}
		if let Some(outgoing) = requested.outgoing.take() {
			self.outgoing.remove(&outgoing);
		}
		if requested.sent == 0 {
			self.requested.remove(&name);
			return;
		}
		if !available || self.runner || requested.input || requested.settled || !node.descendants()
		{
			return;
		}
		requested.settled = true;
		let (id, subject) = key;
		if id.kind().is_object() {
			let availability = tg::object::Availability { subtree: true };
			self.send_available(key, tg::Availability::Object(availability));
		} else if id.kind() == tg::id::Kind::Process {
			let goal = self.graph.lock().unwrap().subject_process_goal(id, subject);
			self.send_available(key, tg::Availability::Process(goal));
		}
	}

	/// Get a node sooner for a read.
	fn prioritize(&mut self, key: &Key) {
		let (id, subject) = key;
		let priority = tg::sync::Priority::High;
		let mut keys = Vec::new();
		if self.nodes.contains_key(key) {
			keys.push(key.clone());
		} else if let Some(active) = self.active(id) {
			keys.push((id.clone(), active.clone()));
		} else if let Some(requested) = self.requested.get(&(id.clone(), None)) {
			let subjects = requested.subjects.iter().cloned();
			keys.extend(subjects.map(|subject| (id.clone(), subject)));
		} else if self.runner {
			// The runner may not have announced the root yet.
			let message = tg::sync::GetPrioritizeMessage {
				id: id.clone(),
				kind: None,
				priority,
				subject: subject.clone(),
			};
			self.messages.push_back(GetMessage::Prioritize(message));
		}
		for key in keys {
			if let Some(node) = self.nodes.get(&key) {
				self.promote(&key, (priority, node.order.1));
			}
		}
	}

	fn promote(&mut self, key: &Key, order: Order) {
		let mut stack = vec![key.clone()];
		while let Some(key) = stack.pop() {
			let name = self.name(&key);
			let Some(node) = self.nodes.get_mut(&key) else {
				continue;
			};
			if node.order <= order {
				continue;
			}
			let previous = std::mem::replace(&mut node.order, order);
			let (id, subject) = &key;
			match node.state {
				State::Queued => {
					self.queue.promote(&key, order);
				},
				State::Requested => {
					if let Some(requested) = self.requested.get_mut(&name) {
						if let Some(outgoing) = &mut requested.outgoing {
							if order < outgoing.0 {
								self.outgoing.remove(outgoing);
								outgoing.0 = order;
								self.outgoing.insert(*outgoing, name);
							}
						} else if !requested.input {
							// A promotion must never start a second transfer if the response is already on the wire.
							let message = tg::sync::GetPrioritizeMessage {
								id: id.clone(),
								kind: order.1,
								priority: order.0,
								subject: subject.clone(),
							};
							self.messages.push_back(GetMessage::Prioritize(message));
						}
					}
				},
				State::Stored => {},
				State::Waiting(sequence) => {
					let transfer = self.transfers.get_mut(id).unwrap();
					transfer.waiting.remove(&(previous, sequence));
					transfer.waiting.insert((order, sequence), subject.clone());
					stack.push((id.clone(), transfer.active.clone()));
				},
			}
			let children = self.graph.lock().unwrap().pending_children(id, subject);
			stack.extend(children.into_iter().map(|id| (id, subject.clone())));
		}
	}

	fn active(&self, id: &tg::Id) -> Option<&Subject> {
		Some(&self.transfers.get(id)?.active)
	}

	fn start(&mut self, key: &Key) {
		let node = self.nodes.get_mut(key).unwrap();
		if let State::Waiting(sequence) = node.state
			&& let Some(transfer) = self.transfers.get_mut(&key.0)
		{
			transfer.waiting.remove(&(node.order, sequence));
		}
		node.state = State::Queued;
		self.queued.push_back(key.clone());
	}

	/// Release the transfers of a node that may depend on another subject, and of the nodes that wait for it.
	fn release_transfers(&mut self, key: &Key) {
		if !self.runner {
			return;
		}
		let mut stack = vec![key.clone()];
		while let Some(key) = stack.pop() {
			let Some(node) = self.nodes.get_mut(&key) else {
				continue;
			};
			if std::mem::replace(&mut node.released, true) {
				continue;
			}
			self.release_transfer(&key);
			let parents = self.graph.lock().unwrap().pending_parents(&key.0, &key.1);
			stack.extend(parents.into_iter().map(|parent| (parent, key.1.clone())));
		}
	}

	/// Let the most urgent waiting subject transfer the node with its own permission.
	fn release_transfer(&mut self, key: &Key) {
		let (id, subject) = key;
		if self.active(id) != Some(subject) {
			return;
		}
		let transfer = self.transfers.get_mut(id).unwrap();
		let Some(subject) = transfer.waiting.values().next().cloned() else {
			self.transfers.remove(id);
			return;
		};
		transfer.active = subject.clone();
		self.start(&(id.clone(), subject));
	}

	/// Keep the permissions that the other nodes of this sync may still satisfy, and then take the next step.
	fn delegate(&mut self, key: &Key, permissions: Permissions, step: Step, now: i64) {
		self.remove_delegation(key);
		let Some(node) = self.nodes.get_mut(key) else {
			return;
		};
		node.verification = None;
		let (id, subject) = key;
		let (required, satisfied) = {
			let graph = self.graph.lock().unwrap();
			let required = graph.required_permissions(id, subject, node.descendants());
			let satisfied = permissions
				.iter()
				.any(|entry| graph.delegated(id, subject, node.descendants(), entry, now));
			(required, satisfied)
		};
		if satisfied {
			self.finish(key, Outcome::Stored, now);
			return;
		}
		let entries = permissions
			.into_iter()
			.filter(|entry| {
				entry.condition.as_ref().is_some_and(|condition| {
					condition.subject != *subject || condition.root.is_some()
				}) && required
					.iter()
					.all(|permission| entry.authorizes(permission))
			})
			.collect::<Permissions>();
		if !entries.is_empty() {
			for id in dependencies(key, &entries) {
				let keys = self.dependents.entry(id).or_default();
				keys.insert(key.clone());
			}
			self.delegations.insert(key.clone(), entries);
		}
		if step == Step::Recheck {
			if !self.delegations.contains_key(key) {
				self.fail(key, now);
			}
			return;
		}

		// A runner cannot send the children of a node that it does not have, so look for all of them together. Any other peer can, so find only the node and do not wait for its descendants.
		let node = self.nodes.get_mut(key).unwrap();
		let step = if self.runner && node.childless_roots.is_empty() && node.descendants() {
			node.searched = true;
			Step::Descendants
		} else {
			Step::Node
		};
		self.verify.insert(key.clone(), step);
	}

	fn update_delegation(&mut self, key: &Key, now: i64) {
		let Some(entries) = self.delegations.get(key) else {
			return;
		};
		let (id, subject) = key;
		let node = &self.nodes[key];
		let satisfied = {
			let graph = self.graph.lock().unwrap();
			entries
				.iter()
				.any(|entry| graph.delegated(id, subject, node.descendants(), entry, now))
		};
		if !satisfied && entries.iter().any(|entry| now < entry.expires_at) {
			return;
		}
		let running = node.verification.is_some() || self.verify.contains_key(key);
		self.remove_delegation(key);
		if satisfied {
			self.finish(key, Outcome::Stored, now);
		} else if !running {
			self.fail(key, now);
		}
	}

	fn remove_delegation(&mut self, key: &Key) {
		let Some(entries) = self.delegations.remove(key) else {
			return;
		};
		for id in dependencies(key, &entries) {
			if let Some(keys) = self.dependents.get_mut(&id) {
				keys.remove(key);
				if keys.is_empty() {
					self.dependents.remove(&id);
				}
			}
		}
	}
}

/// Get the nodes whose permissions can satisfy the entries.
fn dependencies(
	key: &Key,
	entries: &[tangram_cache::permission::Entry],
) -> impl Iterator<Item = tg::Id> {
	let roots = entries
		.iter()
		.filter_map(|entry| entry.condition.as_ref()?.root.clone())
		.map(tg::Id::from)
		.collect::<Vec<_>>();
	std::iter::once(key.0.clone()).chain(roots)
}

async fn check(
	session: &Session,
	get: &super::State,
	root: PutRootMessage,
) -> (PutRootMessage, tg::Result<Permissions>) {
	let result = async {
		let server = &session.server;
		let object = root.id.kind().is_object();
		if object != matches!(root.availability, tg::Availability::Object(_)) {
			return Err(tg::error!("the availability does not match the root"));
		}
		if let Some(runner) = &get.arg.runner {
			if root.public {
				return Err(tg::error!(unauthorized, "unexpected public root"));
			}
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
		}
		if session.context.principal == root.principal {
			return Ok(Vec::new());
		}
		if get.arg.runner.is_none() && !session.context.principal.is_root() {
			return Err(tg::error!(unauthorized, "invalid pull principal"));
		}
		if !crate::names_subject(&root.id) {
			return Err(tg::error!("expected an object root or a process root"));
		}
		let permissions = match &root.availability {
			tg::Availability::Object(goal) => Graph::goal_permissions(&root.id, goal.subtree),
			tg::Availability::Process(goal) => Graph::process_goal_permissions(goal),
		};
		let subject = root.principal.to_subject();
		Ok(sync_permissions(session, get, &subject, &root.id, permissions).await)
	}
	.await;
	(root, result)
}

/// Get the permissions that the principal has on the node once other nodes of this sync arrive.
async fn sync_permissions(
	session: &Session,
	get: &super::State,
	subject: &Subject,
	id: &tg::Id,
	permissions: Set,
) -> Permissions {
	let arg = tangram_server_core::verify::Arg::new(id.clone())
		.optional(permissions)
		.search(false)
		.resolve_syncs(false);
	let output = match session
		.server
		.verify(session.context.origin, subject.clone(), arg)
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
		.filter(|entry| entry.sync.as_ref() == Some(&get.id) && entry.expires_at > now)
		.map(|entry| tangram_cache::permission::Entry {
			condition: Some(entry.to_cache()),
			expires_at: entry.expires_at,
			permissions: entry.permissions.iter().collect(),
		})
		.collect()
}
