use {
	super::Graph,
	std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
	tangram_client::{
		authorization::{Subject, permission::Set},
		prelude::*,
		sync::{GetMessage, PutRootMessage},
	},
};

#[cfg(test)]
mod tests;

/// A node and a subject that needs it.
pub type Key = (tg::Id, Subject);

/// A node and the subject that its messages name. Only a runner names the subjects.
pub type Name = (tg::Id, Option<Subject>);

/// The order in which to get or put a node. A lower value is more urgent.
pub type Order = (tg::sync::Priority, Option<tg::sync::PushKind>);

/// The permissions that depend on other nodes of this sync.
pub type Permissions = Vec<tangram_cache::permission::Entry>;

/// What the stages of a get must do after the graph changed.
#[derive(Default)]
pub struct Actions {
	/// The roots whose principals to check.
	pub checks: Vec<PutRootMessage>,

	/// The results of the roots that were submitted on this side.
	pub completions: Vec<(u64, tg::Result<()>)>,

	/// The nodes of completed roots to keep until the index has them.
	pub indexing: Vec<tg::Id>,

	pub lookups: Vec<Lookup>,

	/// The nodes to check for on this side.
	pub nodes: Vec<Queued>,

	/// The queued nodes that are more urgent now.
	pub promotions: Vec<(Key, Order)>,

	/// The roots that have every node that they need, and so can be indexed.
	pub roots: Vec<PutRootMessage>,
}

/// A change to the lookups of the nodes that the peer may not be able to send.
#[derive(Debug)]
pub enum Lookup {
	Start(LookupArg),

	/// Stop the lookup with the sequence number.
	Stop(u64),
}

#[derive(Debug)]
pub struct LookupArg {
	pub ancestors: Vec<tg::Id>,
	pub key: Key,
	pub sequence: u64,
	pub step: Step,
}

/// A node to check for on this side.
#[derive(Debug)]
pub struct Queued {
	pub descendants: bool,
	pub key: Key,
	pub order: Order,
}

/// A way to get a node that the peer cannot send.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Step {
	/// Find the permissions that depend on the other nodes of this sync.
	Delegation,

	/// Find the node and its descendants.
	Descendants,

	/// Find the node, and then get its children.
	Node,

	/// Find the permissions that the previous steps loaded.
	Recheck,
}

/// The state of a get that does not belong to one node.
#[derive(Default)]
pub(super) struct State {
	actions: Actions,

	/// The nodes whose permissions changed.
	changed: BTreeSet<tg::Id>,

	/// The nodes whose children to enqueue.
	children: VecDeque<Key>,

	/// Whether the sync needs nothing else, and so sends nothing else.
	closed: bool,

	/// The number of subjects that need a node, over every node.
	count: usize,

	delegations: BTreeMap<Key, Permissions>,

	/// The nodes whose permissions depend on each node.
	dependents: BTreeMap<tg::Id, BTreeSet<Key>>,

	/// Whether the peer cannot send anything else.
	ended: bool,

	/// The number of completed roots that the index does not have yet.
	indexing: usize,

	/// The number of initial roots. The graph keeps these until the sync ends.
	pub(super) initial: u64,

	/// The nodes of the initial roots. The peer can send these before this side asks for them.
	pub(super) initial_nodes: BTreeSet<tg::Id>,

	/// The number of seconds that permissions last for a subject.
	lifetime: i64,

	/// The lookups to start.
	lookups: BTreeMap<Key, Step>,

	/// The messages to send before any request for a node.
	messages: VecDeque<GetMessage>,

	/// Whether a pull has more than one subject.
	mixed: bool,

	/// The next number for a lookup, or for the order of a request or of a waiting subject.
	next: u64,

	/// The nodes to ask the peer for, with the most urgent first.
	outgoing: BTreeMap<(Order, u64), Name>,

	queued: VecDeque<Key>,
	roots: BTreeMap<u64, Root>,

	/// The sequence number of the next root.
	pub(super) sequence: u64,

	/// The number of sources that can still add roots.
	sources: usize,

	stored: VecDeque<Key>,
	subject: Option<Subject>,

	/// The nodes that the peer is looking for or cannot send, although this side did not ask for them yet. A missing node has ancestors.
	unsolicited: HashMap<tg::Id, Option<Vec<tg::Id>>, fnv::FnvBuildHasher>,
}

/// A root that is not complete.
struct Root {
	message: PutRootMessage,

	/// Whether the root was submitted on this side, rather than by the peer.
	submitted: bool,
}

/// What a subject needs from a node, and how far the sync is with it.
#[derive(Clone, Debug)]
pub(super) struct Get {
	ancestors: Vec<tg::Id>,

	/// Whether a parent needs the node.
	child: bool,

	/// Whether the children are enqueued.
	enqueued: bool,

	/// Whether the node could not be found elsewhere.
	failed: bool,

	/// The lookup in progress.
	lookup: Option<u64>,

	/// Whether the peer cannot send the node.
	missing: bool,

	/// The roots that need only the node.
	node_roots: Vec<u64>,

	order: Order,

	/// The permissions that the peer gave the subject on the node, or on a parent.
	permissions: Set,

	/// Whether the node waits for a missing node, and so cannot hold a transfer that others wait for.
	released: bool,

	/// Whether the subject needs more than the lookup in progress looks for.
	repeat: bool,

	/// The roots that need the node and its descendants.
	roots: Vec<u64>,

	/// Whether the descendants were looked for together.
	searched: bool,

	status: Status,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Status {
	/// The queue stage is checking whether the node is stored.
	Queued,

	/// The peer must send the node.
	Requested,

	Stored,

	/// Another subject is transferring the node.
	Waiting(u64),
}

/// A node that the peer has not answered for yet.
#[derive(Clone, Debug, Default)]
pub(super) struct Requested {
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
#[derive(Clone, Debug)]
pub(super) struct Transfer {
	active: Subject,
	waiting: BTreeMap<(Order, u64), Subject>,
}

/// The parent that a subject needs a node for.
#[derive(Clone, Copy)]
struct Parent {
	/// The permissions that the subject has on the node through the parent.
	permissions: Set,

	/// Whether the peer sends the children of the parent without a request.
	sent: bool,
}

#[derive(Clone)]
enum Outcome {
	/// The subject no longer needs the node.
	Cancelled,

	Failed(tg::Error),
	Stored,
}

impl Get {
	fn descendants(&self) -> bool {
		self.child || !self.roots.is_empty()
	}

	fn rooted(&self) -> bool {
		!self.node_roots.is_empty() || !self.roots.is_empty()
	}
}

impl Graph {
	/// Prepare to get nodes. Each source can add roots until it ends, and the permissions of a subject last for the lifetime.
	pub fn start_local(&mut self, lifetime: i64, sources: usize) {
		self.get.lifetime = lifetime;
		self.get.sources = sources;
	}

	/// Take what the stages must do after the updates since the last call.
	pub fn take_local_actions(&mut self) -> Actions {
		std::mem::take(&mut self.get.actions)
	}

	/// End the sync if it needs nothing else from the peer and every root is complete. Nothing is sent after this.
	pub fn end_local(&mut self) -> bool {
		self.get.closed |= self.get.sources == 0
			&& self.get.roots.is_empty()
			&& self.get.count == 0
			&& self.get.indexing == 0
			&& !self.has_local_messages()
			&& !self.has_local_selectors();

		self.get.closed
	}

	/// Whether the sync ended.
	#[must_use]
	pub fn local_ended(&self) -> bool {
		self.get.closed
	}

	/// Record that one of the sources cannot add any more roots.
	pub fn end_local_roots(&mut self) {
		self.get.sources = self.get.sources.saturating_sub(1);
	}

	/// Get the sequence number of the next root.
	pub fn next_local_root(&mut self) -> u64 {
		let sequence = self.get.sequence;
		self.get.sequence += 1;
		sequence
	}

	/// Add a root to get. The sync gets its nodes once its principal is checked.
	pub fn insert_local_root(&mut self, message: PutRootMessage, submitted: bool) {
		self.get.actions.checks.push(message.clone());
		let root = Root { message, submitted };
		self.get.roots.insert(root.message.sequence, root);
	}

	/// Record the check of a root's principal. Get the nodes of the root, or fail it.
	pub fn update_local_root_checked(
		&mut self,
		sequence: u64,
		result: tg::Result<Permissions>,
		now: i64,
	) {
		match result {
			Ok(permissions) => self.enqueue_local_root(sequence, &permissions, now),
			Err(error) => self.finish_local_root(sequence, Err(error)),
		}
		self.propagate_get(now);
	}

	fn enqueue_local_root(&mut self, sequence: u64, permissions: &Permissions, now: i64) {
		let root = self.get.roots[&sequence].message.clone();
		let key = (root.id.clone(), root.principal.to_subject());
		let (id, subject) = &key;
		let other = self.get.subject.get_or_insert_with(|| subject.clone());
		self.get.mixed |= !self.runner && other != subject;

		// Skip a root that the subject already has, or whose permissions depend on another root that it has.
		self.retain(id);
		let descendants = Self::root_descendants(&root);
		let increased = match &root.availability {
			tg::Availability::Object(_) => false,
			tg::Availability::Process(goal) => self.require_local_process(id, subject, goal),
		};
		if permissions
			.iter()
			.any(|entry| self.delegated(id, subject, descendants, entry, now))
		{
			self.complete(id, subject, descendants, now + self.get.lifetime);
		}
		if self.available(id, subject, descendants, now) {
			self.get.changed.insert(id.clone());
			self.index_local_roots([sequence]);
			return;
		}

		let previous = self.try_get(&key).map(Get::descendants);
		self.enqueue_get(&key, (root.priority, root.kind), None, false, now);
		let get = self.try_get_mut(&key).unwrap();
		if descendants {
			get.roots.push(sequence);
			if previous.is_some_and(|previous| increased || !previous) {
				self.increase_get(&key);
			}
			return;
		}
		get.node_roots.push(sequence);

		// Get the node without waiting for another subject's descendants, or for its own.
		if matches!(get.status, Status::Waiting(_)) {
			self.restart_get(&key);
		} else if get.node_roots.len() == 1 && get.lookup.is_some() {
			self.get.lookups.insert(key, Step::Node);
		}
	}

	/// Index the roots, which have everything that they need.
	fn index_local_roots(&mut self, sequences: impl IntoIterator<Item = u64>) {
		for sequence in sequences {
			let root = self.get.roots[&sequence].message.clone();
			self.get.actions.roots.push(root);
		}
	}

	/// Record that the index writes of the roots are enqueued, which completes the roots.
	pub fn update_local_roots_enqueued(&mut self, sequences: impl IntoIterator<Item = u64>) {
		for sequence in sequences {
			let Root { message, submitted } = &self.get.roots[&sequence];
			let (id, submitted) = (message.id.clone(), *submitted);
			let object = id.kind().is_object();

			// The caller's permission on the root covers its descendants in the final index write.
			if let tg::Availability::Object(availability) = &message.availability
				&& availability.subtree
				&& message.principal.to_subject() == self.principal
			{
				self.set_subtree_enqueued(&id);
			}

			// Only the sync of a runner indexes the other kinds of nodes before it ends.
			if object || self.runner {
				if sequence >= self.get.initial && !self.checkout.pointers {
					self.get.indexing += 1;
					self.get.actions.indexing.push(id);
				}
			} else if submitted {
				self.get.roots.remove(&sequence);
				continue;
			}
			self.finish_local_root(sequence, Ok(()));
		}
	}

	/// Record that the index has the nodes of completed roots. Keep them for later roots until the time, if there is one.
	pub fn update_local_roots_indexed(
		&mut self,
		ids: impl IntoIterator<Item = tg::Id>,
		until: Option<i64>,
	) {
		for id in ids {
			self.get.indexing -= 1;
			if let Some(until) = until {
				self.linger(id, until);
			} else {
				self.release(&id);
			}
		}
	}

	/// Complete or fail a root, and tell whoever added it.
	fn finish_local_root(&mut self, sequence: u64, result: tg::Result<()>) {
		let root = self.get.roots.remove(&sequence).unwrap();
		if root.submitted {
			self.get.actions.completions.push((sequence, result));
			return;
		}
		let error = result.err().map(|error| {
			let tg::Either::Left(data) = error.to_data_or_id() else {
				unreachable!()
			};
			data
		});
		let message = tg::sync::GetRootMessage { error, sequence };
		self.push_local_message(GetMessage::Root(message));
	}

	fn push_local_message(&mut self, message: GetMessage) {
		if !self.get.closed {
			self.get.messages.push_back(message);
		}
	}

	#[must_use]
	pub fn has_local_messages(&self) -> bool {
		!self.get.messages.is_empty() || !self.get.outgoing.is_empty()
	}

	/// Get the next message to send to the peer, and record that it was sent.
	pub fn next_local_message(&mut self) -> Option<GetMessage> {
		if let Some(message) = self.get.messages.pop_front() {
			return Some(message);
		}
		let ((order, _), name) = self.get.outgoing.pop_first()?;
		let requested = self.try_get_requested_mut(&name).unwrap();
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
				let requested = self.try_get_requested(name);
				let mut subjects = requested.into_iter().flat_map(|node| &node.subjects);
				subjects.any(|subject| {
					let key = (id.clone(), subject.clone());
					self.try_get(&key).is_some_and(Get::descendants)
				})
			});
		let process = match subject {
			Some(subject) => self.subject_process_goal(id, subject),
			None => self.local_process_goal(id),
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

	/// Record a specifier to get, and ask the peer for it. Return false if the sync already got it or asked for it.
	pub fn insert_local_selector(
		&mut self,
		specifier: tg::Specifier,
		descendants: bool,
		goal: tg::process::Availability,
	) -> bool {
		if self.local_specifiers.contains(&specifier)
			|| !self.local_selectors.insert(specifier.clone())
		{
			return false;
		}
		let message = tg::sync::GetNodeMessage {
			descendants,
			eager: self.eager,
			kind: None,
			priority: tg::sync::Priority::Normal,
			process: goal,
			selector: tg::Selector::Specifier(specifier),
			subject: None,
		};
		self.push_local_message(GetMessage::Node(message));

		true
	}

	/// Record the peer's answer to a specifier, and return whether this side asked for it.
	pub fn resolve_local_selector(
		&mut self,
		specifier: &tg::Specifier,
		id: Option<&tg::Id>,
	) -> bool {
		if !self.local_selectors.remove(specifier) {
			return false;
		}

		// The peer sent the node itself as the answer.
		if let Some(id) = id {
			self.retain_selector_ancestors(specifier, id);
			self.retain(id);
			let requested = self.get_requested_mut(&(id.clone(), None));
			requested.sent = requested.sent.max(1);
		}

		true
	}

	/// Record that this side does not have the node, and get it from the peer.
	pub fn update_node_local_absent(&mut self, key: &Key, now: i64) {
		self.absent_get(key, now);
		self.propagate_get(now);
	}

	fn absent_get(&mut self, key: &Key, now: i64) {
		let Some(get) = self.try_get_mut(key) else {
			self.release_cancelled(&key.0);
			return;
		};
		if get.status != Status::Queued {
			return;
		}
		get.repeat = false;
		get.status = Status::Requested;
		if !self.runner && self.transferred(&key.0) {
			self.get.stored.push_back(key.clone());
		} else {
			self.request_get(key, false, now);
		}
	}

	/// Record that this side already has the node, although it may not have its descendants.
	pub fn update_node_local_available(&mut self, key: &Key, now: i64) {
		let (id, subject) = key;
		let get = self.try_get(key);
		let descendants = get.is_none_or(Get::descendants);
		let queued = get.is_some_and(|get| get.status == Status::Queued);
		let available = self.available(id, subject, descendants, now);

		// Tell the peer what it can skip, or that it can look up the children. Another subject of a pull may still need an answer.
		if let Some(mut availability) = self.availability(id, subject, now) {
			let lookup = queued && descendants && !self.available(id, subject, true, now);
			let skip = !self.get.mixed
				&& match &availability {
					tg::Availability::Object(availability) => availability.subtree,
					tg::Availability::Process(availability) => {
						Self::process_any_available(availability)
					},
				};
			if self.get.mixed
				&& let tg::Availability::Process(availability) = &mut availability
			{
				*availability = tg::process::Availability::default();
			}
			if lookup || skip {
				self.push_available_message(key, availability);
			}
		}

		if self.try_get(key).is_none() {
			self.release_cancelled(id);
		} else if available {
			self.finish_get(key, Outcome::Stored, now);
		} else if queued {
			let has_children = self.has_children(id);
			let get = self.try_get_mut(key).unwrap();
			if std::mem::take(&mut get.repeat) || !has_children {
				let roots = std::mem::take(&mut get.node_roots);
				self.index_local_roots(roots);
				self.get.queued.push_back(key.clone());
			} else {
				self.get.stored.push_back(key.clone());
			}
		}
		self.propagate_get(now);
	}

	fn push_available_message(&mut self, key: &Key, availability: tg::Availability) {
		let (id, subject) = self.name(key);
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
		self.push_local_message(GetMessage::Available(message));
	}

	/// Record that the peer sent the node, which is not stored yet. Enqueue the children if they are known.
	pub fn update_node_local_input(
		&mut self,
		name: &Name,
		permissions: Set,
		now: i64,
	) -> tg::Result<()> {
		self.input_get(name, permissions)?;
		self.propagate_get(now);

		Ok(())
	}

	fn input_get(&mut self, name: &Name, permissions: Set) -> tg::Result<()> {
		let (id, subject) = name;

		// A runner can only give a subject the nodes that this side asked for.
		if subject.is_some()
			&& self
				.try_get_requested(name)
				.is_none_or(|requested| requested.sent == 0)
		{
			return Err(tg::error!(%id, "received an unsolicited node"));
		}
		self.get.unsolicited.remove(id);

		// The children of a process are not known until it is stored.
		let permissions = Self::normalize_permissions(permissions);
		let has_children = self.has_children(id);
		let requested = self.get_requested_mut(name);
		requested.input = true;
		let outgoing = requested.outgoing.take();
		let subjects = requested.subjects.clone();
		if let Some(outgoing) = outgoing {
			self.get.outgoing.remove(&outgoing);
		}
		for subject in subjects {
			let key = (id.clone(), subject);
			let Some(get) = self.try_get_mut(&key) else {
				continue;
			};
			get.permissions.insert(permissions);

			// A node that the peer will send again waits for the permissions that come with it.
			if get.descendants() && has_children && !get.repeat {
				self.get.children.push_back(key);
			}
		}

		Ok(())
	}

	/// Record that the node that the peer sent is stored, and continue for each subject that waited for it.
	pub fn update_node_local_stored(
		&mut self,
		name: &Name,
		permissions: Set,
		now: i64,
	) -> tg::Result<()> {
		let (id, _) = name;
		if !self
			.try_get_requested(name)
			.is_some_and(|requested| requested.input)
		{
			self.input_get(name, permissions)?;
		}
		let requested = self.get_requested_mut(name);
		let subjects = std::mem::take(&mut requested.subjects);
		if requested.sent > 1 {
			requested.input = false;
			requested.sent -= 1;
			requested.settled = true;
		} else {
			self.remove_requested(name);
		}
		if subjects.is_empty() {
			self.release_cancelled(id);
		}
		for subject in subjects {
			self.get.stored.push_back((id.clone(), subject));
		}
		self.propagate_get(now);

		Ok(())
	}

	/// Record that the peer cannot send the node, although one of the ancestors may give permission on it.
	pub fn update_node_local_missing(&mut self, name: &Name, ancestors: &[tg::Id], now: i64) {
		self.missing_get(name, ancestors, now);
		self.propagate_get(now);
	}

	fn missing_get(&mut self, name: &Name, ancestors: &[tg::Id], now: i64) {
		let (id, _) = name;
		if self.eager || self.get.initial_nodes.contains(id) {
			let ancestors = Some(ancestors.to_vec());
			self.get.unsolicited.insert(id.clone(), ancestors);
		}
		let Some(requested) = self.try_get_requested_mut(name) else {
			return;
		};
		requested.input = false;
		requested.sent = requested.sent.saturating_sub(1);
		requested.settled = true;
		let subjects = std::mem::take(&mut requested.subjects);
		let outgoing = requested.outgoing.take();
		if requested.sent == 0 {
			self.remove_requested(name);
		}
		if let Some(outgoing) = outgoing {
			self.get.outgoing.remove(&outgoing);
		}
		for subject in subjects {
			self.search_get(&(id.clone(), subject), ancestors.to_vec(), true, now);
		}
	}

	/// Record that the peer is still looking for the node.
	pub fn update_node_local_pending(&mut self, id: &tg::Id, now: i64) {
		let subjects = self
			.try_get_requested(&(id.clone(), None))
			.map_or_default(|requested| requested.subjects.clone());
		if subjects.is_empty() {
			self.get.unsolicited.entry(id.clone()).or_default();
		}
		for subject in subjects {
			self.search_get(&(id.clone(), subject), Vec::new(), false, now);
		}
		self.propagate_get(now);
	}

	/// Record that the peer cannot send anything else, and look elsewhere for the nodes that it did not send.
	pub fn end_local_input(&mut self, now: i64) -> tg::Result<()> {
		if self.get.closed {
			return Ok(());
		}
		if self.has_local_selectors() {
			return Err(tg::error!("the peer did not send every node"));
		}
		self.get.ended = true;
		let names = self
			.nodes
			.iter()
			.filter_map(|(id, node)| Some((id, node.subjects.as_ref()?)))
			.flat_map(|(id, subjects)| {
				subjects
					.requested
					.iter()
					.filter(|(_, requested)| !requested.input)
					.map(|(subject, _)| (id.clone(), subject.clone()))
			})
			.collect::<Vec<_>>();
		for name in names {
			self.missing_get(&name, &[], now);
		}
		self.propagate_get(now);

		Ok(())
	}

	/// Record the permissions that a lookup found, which the other nodes of this sync may still satisfy, and take the next step.
	pub fn update_node_local_delegated(
		&mut self,
		key: &Key,
		sequence: u64,
		step: Step,
		permissions: Permissions,
		now: i64,
	) {
		if self.finish_lookup(key, sequence) {
			self.delegate_get(key, step, permissions, now);
		}
		self.propagate_get(now);
	}

	/// Record whether a lookup found the node.
	pub fn update_node_local_found(
		&mut self,
		key: &Key,
		sequence: u64,
		step: Step,
		found: bool,
		now: i64,
	) {
		if self.finish_lookup(key, sequence) {
			self.found_get(key, step, found, now);
		}
		self.propagate_get(now);
	}

	/// Forget a lookup that finished, and return false if another one replaced it or the subject no longer needs the node.
	fn finish_lookup(&mut self, key: &Key, sequence: u64) -> bool {
		self.try_get_mut(key)
			.and_then(|get| get.lookup.take_if(|current| *current == sequence))
			.is_some()
	}

	fn delegate_get(&mut self, key: &Key, step: Step, permissions: Permissions, now: i64) {
		self.remove_delegation(key);
		let (id, subject) = key;
		let descendants = self.try_get(key).unwrap().descendants();
		if permissions
			.iter()
			.any(|entry| self.delegated(id, subject, descendants, entry, now))
		{
			self.finish_get(key, Outcome::Stored, now);
			return;
		}
		let required = self.required_permissions(id, subject, descendants);
		let permissions = permissions
			.into_iter()
			.filter(|entry| {
				entry.condition.as_ref().is_some_and(|condition| {
					condition.subject != *subject || condition.root.is_some()
				}) && required
					.iter()
					.all(|permission| entry.authorizes(permission))
			})
			.collect::<Permissions>();
		if !permissions.is_empty() {
			for id in dependencies(key, &permissions) {
				let keys = self.get.dependents.entry(id).or_default();
				keys.insert(key.clone());
			}
			self.get.delegations.insert(key.clone(), permissions);
		}
		if step == Step::Recheck {
			if !self.get.delegations.contains_key(key) {
				self.fail_get(key, now);
			}
			return;
		}

		// A runner cannot send the children of a node that it does not have, so look for all of them together. Any other peer can, so find only the node and do not wait for its descendants.
		let runner = self.runner;
		let get = self.try_get_mut(key).unwrap();
		let step = if runner && get.node_roots.is_empty() && descendants {
			get.searched = true;
			Step::Descendants
		} else {
			Step::Node
		};
		self.get.lookups.insert(key.clone(), step);
	}

	fn found_get(&mut self, key: &Key, step: Step, found: bool, now: i64) {
		if !found {
			if step == Step::Descendants {
				self.get.lookups.insert(key.clone(), Step::Node);
			} else if !self.get.delegations.contains_key(key) {
				self.get.lookups.insert(key.clone(), Step::Recheck);
			}
			return;
		}
		let (id, subject) = key;
		let get = self.try_get(key).unwrap();
		let (descendants, searched) = (get.descendants(), get.searched);
		if self.available(id, subject, descendants, now) {
			self.finish_get(key, Outcome::Stored, now);
		} else if self.runner && descendants && !searched {
			let get = self.try_get_mut(key).unwrap();
			get.searched = true;
			let roots = std::mem::take(&mut get.node_roots);
			self.index_local_roots(roots);
			self.complete(id, subject, false, now + self.get.lifetime);
			self.get.changed.insert(id.clone());
			self.get.lookups.insert(key.clone(), Step::Descendants);
		} else {
			self.get.stored.push_back(key.clone());
		}
	}

	/// Check the permissions that depend on other nodes again, because some may have expired.
	pub fn update_local_delegations(&mut self, now: i64) {
		for key in self.get.delegations.keys().cloned().collect::<Vec<_>>() {
			self.update_delegation(&key, now);
		}
		self.propagate_get(now);
	}

	/// Get a node sooner, because a read waits for it.
	pub fn prioritize_local(&mut self, key: &Key) {
		let (id, subject) = key;
		let priority = tg::sync::Priority::High;
		let mut keys = Vec::new();
		if self.try_get(key).is_some() {
			keys.push(key.clone());
		} else if let Some(active) = self.active(id) {
			keys.push((id.clone(), active.clone()));
		} else if let Some(requested) = self.try_get_requested(&(id.clone(), None)) {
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
			self.push_local_message(GetMessage::Prioritize(message));
		}
		for key in keys {
			if let Some(get) = self.try_get(&key) {
				let order = (priority, get.order.1);
				self.promote_get(&key, order);
			}
		}
	}

	/// Propagate everything that the last update led to.
	fn propagate_get(&mut self, now: i64) {
		loop {
			if let Some(key) = self.get.children.pop_front() {
				self.enqueue_child_gets(&key, now);
			} else if let Some(key) = self.get.stored.pop_front() {
				self.stored_get(&key, now);
			} else if let Some(id) = self.get.changed.pop_first() {
				for key in self.get.dependents.get(&id).cloned().unwrap_or_default() {
					self.update_delegation(&key, now);
				}
			} else if let Some(key) = self.get.queued.pop_front() {
				let Some(get) = self.try_get(&key) else {
					continue;
				};
				let (descendants, order) = (get.descendants(), get.order);

				// This side only looks for objects and processes.
				if !names_subject(&key.0) {
					self.absent_get(&key, now);
					continue;
				}
				self.get.actions.nodes.push(Queued {
					descendants,
					key,
					order,
				});
			} else if let Some((key, step)) = self.get.lookups.pop_first() {
				let sequence = self.next_get();
				let Some(get) = self.try_get_mut(&key) else {
					continue;
				};
				let ancestors = get.ancestors.clone();
				let previous = get.lookup.replace(sequence);
				let lookups = &mut self.get.actions.lookups;
				lookups.extend(previous.map(Lookup::Stop));
				lookups.push(Lookup::Start(LookupArg {
					ancestors,
					key,
					sequence,
					step,
				}));
			} else {
				break;
			}
		}
	}

	/// Get a node for a root or for a parent. The caller adds the root.
	fn enqueue_get(
		&mut self,
		key: &Key,
		mut order: Order,
		parent: Option<Parent>,
		increased: bool,
		now: i64,
	) {
		let (id, subject) = key;
		let permissions =
			parent.map_or_else(|| Self::empty_permissions(id), |parent| parent.permissions);
		if let Some(get) = self.try_get_mut(key) {
			let increased = increased || (parent.is_some() && !get.descendants());
			get.child |= parent.is_some();
			get.permissions.insert(permissions);
			if order < get.order {
				self.promote_get(key, order);
			}
			if increased {
				self.increase_get(key);
			}
			return;
		}
		if self.has_reads(id) {
			order.0 = tg::sync::Priority::High;
		}
		self.retain(id);
		self.get.count += 1;
		let get = Get {
			ancestors: Vec::new(),
			child: parent.is_some(),
			enqueued: false,
			failed: false,
			lookup: None,
			missing: false,
			node_roots: Vec::new(),
			order,
			permissions,
			released: false,
			repeat: false,
			roots: Vec::new(),
			searched: false,
			status: Status::Queued,
		};
		let index = self.nodes.get_index_of(id).unwrap();
		self.subjects_mut(index).gets.insert(subject.clone(), get);
		if !self.runner {
			// One answer from the peer is enough for every subject of a pull.
			if self.transferred(id) {
				self.get.stored.push_back(key.clone());
			} else if parent.is_some_and(|parent| parent.sent) {
				self.try_get_mut(key).unwrap().status = Status::Requested;
				self.request_get(key, true, now);
			} else {
				self.get.queued.push_back(key.clone());
			}
			return;
		}

		// Wait for the active transfer, unless everything below the node already arrived.
		if let Some(active) = self.active(id).cloned() {
			if !self.descendants_transferred(id) {
				let sequence = self.next_get();
				let transfer = self.subjects_mut(index).transfer.as_mut().unwrap();
				transfer.waiting.insert((order, sequence), subject.clone());
				self.try_get_mut(key).unwrap().status = Status::Waiting(sequence);
				self.promote_get(&(id.clone(), active), order);
				return;
			}
		} else {
			let transfer = Transfer {
				active: subject.clone(),
				waiting: BTreeMap::new(),
			};
			self.subjects_mut(index).transfer = Some(transfer);
		}
		self.get.queued.push_back(key.clone());
	}

	fn enqueue_child_gets(&mut self, key: &Key, now: i64) {
		let (id, subject) = key;
		if self.try_get(key).is_none() || !self.has_children(id) {
			return;
		}
		let permitted = self.permitted(key);
		let get = self.try_get_mut(key).unwrap();
		get.enqueued = true;
		let (order, status) = (get.order, get.status);
		let children = self.require_children(id, subject, permitted, now);

		// An eager peer sends the children of each node that it sends.
		let sent = self.eager && (self.transferred(id) || status == Status::Requested);
		let mut released = false;
		for child in children {
			let parent = Parent {
				permissions: child.permissions,
				sent,
			};
			let key = (child.id, subject.clone());
			self.enqueue_get(&key, order, Some(parent), child.increased, now);
			released |= self.try_get(&key).is_some_and(|get| get.released);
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
		let required = self.required_permissions(id, subject, true);
		self.try_get(key).unwrap().permissions.contains(required)
	}

	/// Get more of a node, because a root or a parent now needs more of it.
	fn increase_get(&mut self, key: &Key) {
		let (id, _) = key;
		let name = self.name(key);
		let (eager, runner) = (self.eager, self.runner);
		let requested = self.try_get_requested(&name);
		let outgoing = requested.is_some_and(|requested| requested.outgoing.is_some());
		let input = requested.is_some_and(|requested| requested.input);
		let transferred = self.transferred(id);
		let get = self.try_get_mut(key).unwrap();
		match get.status {
			Status::Queued => {
				get.repeat = true;
				return;
			},
			Status::Waiting(_) => return,
			Status::Requested | Status::Stored => {},
		}

		// The peer gives a runner's subject permission on a process each time that it sends the process, so get it again.
		if runner && !id.kind().is_object() {
			if get.status == Status::Stored {
				get.enqueued = false;
				get.status = Status::Queued;
				self.get.queued.push_back(key.clone());
			} else if !outgoing {
				get.repeat = true;
			}
			return;
		}

		// Get the children again, and load them if the last lookup did not.
		let needed = if eager {
			get.rooted()
		} else {
			!id.kind().is_object()
		};
		let message = (needed && !outgoing && !get.missing).then_some(get.order);
		if input || (transferred && get.status == Status::Stored) {
			self.get.children.push_back(key.clone());
		} else if get.status == Status::Stored {
			get.enqueued = false;
			get.status = Status::Queued;
			self.get.queued.push_back(key.clone());
		}

		// Tell the peer, unless it learns the same from the parents or the request is still to be sent.
		if let Some(order) = message {
			let message = self.get_message(&name, order);
			self.push_local_message(message);
		}
	}

	/// Wait for the peer to send the node, and ask for it unless it is already coming.
	fn request_get(&mut self, key: &Key, sent: bool, now: i64) {
		let (id, subject) = key;
		let name = self.name(key);
		let order = self.try_get(key).unwrap().order;
		let unsolicited = self.get.unsolicited.get(id).cloned();
		if let Some(Some(ancestors)) = unsolicited {
			self.search_get(key, ancestors, true, now);
			return;
		}
		let requested = self.try_get_requested(&name);
		let input = requested.is_some_and(|requested| requested.input);
		let outgoing = requested.and_then(|requested| requested.outgoing);
		if self.get.ended && !input && outgoing.is_none() {
			self.search_get(key, Vec::new(), true, now);
			return;
		}
		let sequence = self.next_get();
		let requested = self.get_requested_mut(&name);
		requested.subjects.insert(subject.clone());
		if input {
			self.get.children.push_back(key.clone());
		} else if outgoing.is_some() {
			self.promote_requested(&name, order);
		} else if sent && requested.sent == 0 {
			requested.sent = 1;
		} else if requested.sent == 0 || requested.settled {
			requested.outgoing = Some((order, sequence));
			self.get.outgoing.insert((order, sequence), name);
		}
		if unsolicited.is_some() {
			self.search_get(key, Vec::new(), false, now);
		}
	}

	/// Send a request sooner, and return false if it was already sent.
	fn promote_requested(&mut self, name: &Name, order: Order) -> bool {
		let Some(outgoing) = self
			.try_get_requested_mut(name)
			.and_then(|requested| requested.outgoing.as_mut())
		else {
			return false;
		};
		if order < outgoing.0 {
			let previous = std::mem::replace(outgoing, (order, outgoing.1));
			let sequence = previous.1;
			self.get.outgoing.remove(&previous);
			self.get.outgoing.insert((order, sequence), name.clone());
		}

		true
	}

	/// Get the children of a node that is stored, or finish it.
	fn stored_get(&mut self, key: &Key, now: i64) {
		let (id, subject) = key;
		let runner = self.runner;
		let Some(get) = self.try_get_mut(key) else {
			return;
		};
		get.status = Status::Stored;
		let roots = std::mem::take(&mut get.node_roots);

		// The peer answered before the subject needed more of the node.
		let repeat = runner && std::mem::take(&mut get.repeat);
		if repeat {
			get.enqueued = false;
			get.status = Status::Queued;
		}
		self.index_local_roots(roots);
		if repeat {
			self.get.queued.push_back(key.clone());
			return;
		}
		self.complete(id, subject, false, now + self.get.lifetime);
		self.get.changed.insert(id.clone());
		let skip = self.descendants_transferred(id) && self.permitted(key);
		let has_children = self.has_children(id);
		let get = self.try_get_mut(key).unwrap();
		if get.descendants() && !skip {
			if !has_children {
				get.status = Status::Queued;
				self.get.queued.push_back(key.clone());
				return;
			}
			if !get.enqueued {
				self.enqueue_child_gets(key, now);
			}
			if self.has_pending_children(id, subject) {
				return;
			}
		}
		self.finish_get(key, Outcome::Stored, now);
	}

	/// Look for a node elsewhere, because the peer may not be able to send it.
	fn search_get(&mut self, key: &Key, ancestors: Vec<tg::Id>, missing: bool, now: i64) {
		let Some(get) = self.try_get_mut(key) else {
			return;
		};
		if get.status != Status::Requested {
			return;
		}
		get.missing |= missing;

		// Only the peer can supply the other kinds of nodes.
		if !names_subject(&key.0) {
			self.fail_get(key, now);
			return;
		}
		let restart = !ancestors.is_empty() && get.ancestors != ancestors;
		if restart {
			get.ancestors = ancestors;
			get.failed = false;
		}
		let failed = get.failed;
		let running = get.lookup.is_some();

		// The lookup can depend on a transfer that waits for this node.
		if missing {
			self.release_transfers(key);
		}
		if failed {
			self.fail_get(key, now);
		} else if restart
			|| !(running
				|| self.get.delegations.contains_key(key)
				|| self.get.lookups.contains_key(key))
		{
			self.get.lookups.insert(key.clone(), Step::Delegation);
		}
	}

	/// Fail a node that could not be found, unless the peer may still send it.
	fn fail_get(&mut self, key: &Key, now: i64) {
		let get = self.try_get_mut(key).unwrap();
		if !get.missing {
			get.failed = true;
			return;
		}
		let id = &key.0;
		let error = match id.kind() {
			tg::id::Kind::Process => tg::error!(%id, "failed to find the process"),
			kind if kind.is_object() => tg::error!(%id, "failed to find the object"),
			_ => tg::error!(%id, "failed to find the node"),
		};
		self.finish_get(key, Outcome::Failed(error), now);
	}

	/// Complete, fail or cancel a node for a subject. Propagate the result to the parents that waited for the node, and to the roots.
	fn finish_get(&mut self, key: &Key, outcome: Outcome, now: i64) {
		let mut stack = vec![(key.clone(), outcome)];
		while let Some((key, outcome)) = stack.pop() {
			let (id, subject) = &key;
			let Some(get) = self
				.nodes
				.get_mut(id)
				.and_then(|node| node.subjects.as_mut()?.gets.remove(subject))
			else {
				continue;
			};
			self.get.count -= 1;
			let stop = get.lookup.map(Lookup::Stop);
			self.get.actions.lookups.extend(stop);
			self.get.lookups.remove(&key);
			self.remove_delegation(&key);
			let failed = matches!(outcome, Outcome::Failed(_));
			let stored = matches!(outcome, Outcome::Stored);
			self.leave_requested(&key, &get, !failed);
			if stored {
				self.complete(id, subject, get.descendants(), now + self.get.lifetime);
			}
			let finished = self.finish_children(id, subject, stored);
			self.get.changed.insert(id.clone());

			// Complete the other subjects that have permission, and let the rest send the node to establish theirs.
			let index = self.nodes.get_index_of(id).unwrap();
			if let Status::Waiting(sequence) = get.status {
				if let Some(transfer) = &mut self.subjects_mut(index).transfer {
					transfer.waiting.remove(&(get.order, sequence));
				}
			} else if self.active(id) == Some(subject) {
				if stored && self.descendants_transferred(id) {
					let transfer = self.subjects_mut(index).transfer.take().unwrap();
					for subject in transfer.waiting.into_values() {
						let other = (id.clone(), subject);
						if self.permitted(&other) {
							stack.push((other, Outcome::Stored));
						} else {
							self.restart_get(&other);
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
					if let Some(get) = self.try_get_mut(&orphan) {
						get.child = false;
						if !get.rooted() {
							stack.push((orphan, Outcome::Cancelled));
						}
					}
				}
			}
			for id in finished.parents {
				let parent = (id, subject.clone());
				if let Some(get) = self.try_get(&parent)
					&& (failed || get.status == Status::Stored)
				{
					stack.push((parent, outcome.clone()));
				}
			}

			let roots = get.node_roots.into_iter().chain(get.roots);
			match &outcome {
				Outcome::Cancelled => debug_assert_eq!(roots.count(), 0),
				Outcome::Failed(error) => {
					for sequence in roots {
						if sequence >= self.get.initial {
							self.release(id);
						}
						self.finish_local_root(sequence, Err(error.clone()));
					}
				},
				Outcome::Stored => self.index_local_roots(roots),
			}
		}
	}

	/// Stop waiting for the peer to send a node, and tell it to stop looking for a node that the subject has.
	fn leave_requested(&mut self, key: &Key, get: &Get, available: bool) {
		let (id, subject) = key;
		let name = self.name(key);
		let runner = self.runner;
		let Some(requested) = self.try_get_requested_mut(&name) else {
			return;
		};
		if !requested.subjects.remove(subject) || !requested.subjects.is_empty() {
			return;
		}
		let outgoing = requested.outgoing.take();
		let sent = requested.sent > 0;
		let settle = available
			&& sent
			&& !runner
			&& !requested.input
			&& !requested.settled
			&& get.descendants();
		requested.settled |= settle;
		if let Some(outgoing) = outgoing {
			self.get.outgoing.remove(&outgoing);
		}
		if !sent {
			self.remove_requested(&name);
			return;
		}
		if !settle {
			return;
		}
		if id.kind().is_object() {
			let availability = tg::object::Availability { subtree: true };
			self.push_available_message(key, tg::Availability::Object(availability));
		} else if id.kind() == tg::id::Kind::Process {
			let goal = self.subject_process_goal(id, subject);
			self.push_available_message(key, tg::Availability::Process(goal));
		}
	}

	fn promote_get(&mut self, key: &Key, order: Order) {
		let mut stack = vec![key.clone()];
		while let Some(key) = stack.pop() {
			let (id, subject) = &key;
			let Some(get) = self.try_get_mut(&key) else {
				continue;
			};
			if get.order <= order {
				continue;
			}
			let previous = std::mem::replace(&mut get.order, order);
			match get.status {
				Status::Queued => {
					self.get.actions.promotions.push((key.clone(), order));
				},
				Status::Requested => {
					// A promotion must never start a second transfer if the response is already on the wire.
					let name = self.name(&key);
					if !self.promote_requested(&name, order)
						&& self
							.try_get_requested(&name)
							.is_some_and(|requested| !requested.input)
					{
						let message = tg::sync::GetPrioritizeMessage {
							id: id.clone(),
							kind: order.1,
							priority: order.0,
							subject: subject.clone(),
						};
						self.push_local_message(GetMessage::Prioritize(message));
					}
				},
				Status::Stored => {},
				Status::Waiting(sequence) => {
					let index = self.nodes.get_index_of(id).unwrap();
					let transfer = self.subjects_mut(index).transfer.as_mut().unwrap();
					transfer.waiting.remove(&(previous, sequence));
					transfer.waiting.insert((order, sequence), subject.clone());
					stack.push((id.clone(), transfer.active.clone()));
				},
			}
			let children = self.pending_children(id, subject);
			stack.extend(children.into_iter().map(|id| (id, subject.clone())));
		}
	}

	/// Check for the node on this side, without waiting for another subject to transfer it.
	fn restart_get(&mut self, key: &Key) {
		let (id, _) = key;
		let get = self.try_get_mut(key).unwrap();
		let order = get.order;
		let status = std::mem::replace(&mut get.status, Status::Queued);
		let index = self.nodes.get_index_of(id).unwrap();
		if let Status::Waiting(sequence) = status
			&& let Some(transfer) = &mut self.subjects_mut(index).transfer
		{
			transfer.waiting.remove(&(order, sequence));
		}
		self.get.queued.push_back(key.clone());
	}

	/// Get the subject that is transferring the node.
	fn active(&self, id: &tg::Id) -> Option<&Subject> {
		Some(&self.subjects(id)?.transfer.as_ref()?.active)
	}

	/// Release the transfers of a node that may depend on another subject, and of the nodes that wait for it.
	fn release_transfers(&mut self, key: &Key) {
		if !self.runner {
			return;
		}
		let mut stack = vec![key.clone()];
		while let Some(key) = stack.pop() {
			let (id, subject) = &key;
			let Some(get) = self.try_get_mut(&key) else {
				continue;
			};
			if std::mem::replace(&mut get.released, true) {
				continue;
			}
			self.release_transfer(&key);
			let parents = self.pending_parents(id, subject);
			stack.extend(parents.into_iter().map(|parent| (parent, subject.clone())));
		}
	}

	/// Let the most urgent waiting subject transfer the node with its own permission.
	fn release_transfer(&mut self, key: &Key) {
		let (id, subject) = key;
		if self.active(id) != Some(subject) {
			return;
		}
		let index = self.nodes.get_index_of(id).unwrap();
		let transfer = &mut self.subjects_mut(index).transfer;
		let current = transfer.as_mut().unwrap();
		let Some(subject) = current.waiting.values().next().cloned() else {
			*transfer = None;
			return;
		};
		current.active = subject.clone();
		self.restart_get(&(id.clone(), subject));
	}

	/// Finish a node whose permissions depend on other nodes once those permit it, or fail it once they no longer can.
	fn update_delegation(&mut self, key: &Key, now: i64) {
		let Some(permissions) = self.get.delegations.get(key) else {
			return;
		};
		let (id, subject) = key;
		let get = self.try_get(key).unwrap();
		let satisfied = permissions
			.iter()
			.any(|entry| self.delegated(id, subject, get.descendants(), entry, now));
		if !satisfied && permissions.iter().any(|entry| now < entry.expires_at) {
			return;
		}
		let running = get.lookup.is_some() || self.get.lookups.contains_key(key);
		self.remove_delegation(key);
		if satisfied {
			self.finish_get(key, Outcome::Stored, now);
		} else if !running {
			self.fail_get(key, now);
		}
	}

	fn remove_delegation(&mut self, key: &Key) {
		let Some(permissions) = self.get.delegations.remove(key) else {
			return;
		};
		for id in dependencies(key, &permissions) {
			if let Some(keys) = self.get.dependents.get_mut(&id) {
				keys.remove(key);
				if keys.is_empty() {
					self.get.dependents.remove(&id);
				}
			}
		}
	}

	/// Let the graph of a runner drop a node that was found after the last subject stopped needing it. The other syncs index every node that arrived.
	fn release_cancelled(&mut self, id: &tg::Id) {
		if self.runner {
			self.retain(id);
			self.release(id);
		}
	}

	fn next_get(&mut self) -> u64 {
		let next = self.get.next;
		self.get.next += 1;
		next
	}

	fn name(&self, key: &Key) -> Name {
		(key.0.clone(), self.runner.then(|| key.1.clone()))
	}

	fn try_get(&self, key: &Key) -> Option<&Get> {
		self.subjects(&key.0)?.gets.get(&key.1)
	}

	fn try_get_mut(&mut self, key: &Key) -> Option<&mut Get> {
		let node = self.nodes.get_mut(&key.0)?;
		node.subjects.as_mut()?.gets.get_mut(&key.1)
	}

	fn try_get_requested(&self, name: &Name) -> Option<&Requested> {
		self.subjects(&name.0)?.requested.get(&name.1)
	}

	fn try_get_requested_mut(&mut self, name: &Name) -> Option<&mut Requested> {
		let node = self.nodes.get_mut(&name.0)?;
		node.subjects.as_mut()?.requested.get_mut(&name.1)
	}

	fn get_requested_mut(&mut self, name: &Name) -> &mut Requested {
		let index = self.nodes.ensure(name.0.clone());
		let requested = &mut self.subjects_mut(index).requested;
		requested.entry(name.1.clone()).or_default()
	}

	/// Forget a request, and let the graph drop the node if nothing else needs it.
	fn remove_requested(&mut self, name: &Name) {
		let (id, subject) = name;
		let index = self.nodes.get_index_of(id).unwrap();
		let subjects = self.subjects_mut(index);
		subjects.requested.remove(subject);
		if subjects.references == 0 && !self.stored(id) {
			self.retain(id);
			self.release(id);
		}
	}
}

/// Whether the messages for a node name the subject that it is for.
#[must_use]
pub fn names_subject(id: &tg::Id) -> bool {
	id.kind().is_object() || id.kind() == tg::id::Kind::Process
}

/// Get the nodes whose permissions can satisfy the entries.
fn dependencies(
	key: &Key,
	permissions: &[tangram_cache::permission::Entry],
) -> impl Iterator<Item = tg::Id> {
	let roots = permissions
		.iter()
		.filter_map(|entry| entry.condition.as_ref()?.root.clone())
		.map(tg::Id::from)
		.collect::<Vec<_>>();
	std::iter::once(key.0.clone()).chain(roots)
}
