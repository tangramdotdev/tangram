use {
	super::{Graph, Inner, Key, ObjectKind, Order, Parent},
	std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
	tangram_client::{
		authorization::{Subject, permission::Set},
		prelude::*,
		sync::{GetNodeMessage, Priority, PushKind, PutRootMessage},
	},
};

#[cfg(test)]
mod tests;

/// The maximum number of nodes that the peer can ask for before they are in scope.
const MAX_WAITING_NODES: usize = 65_536;

/// What the stages of a put must do after the graph changed.
#[derive(Default)]
pub struct Actions {
	/// Whether the peer has nodes that it did not have before.
	pub available: bool,

	/// The subjects whose lookups finished, or none for the caller.
	pub lookups: Vec<Option<Subject>>,

	pub nodes: Vec<Node>,

	/// The nodes that are more urgent now.
	pub promotions: Vec<(tg::Id, Order)>,

	/// The specifiers to resolve.
	pub specifiers: Vec<tg::Specifier>,
}

/// A node of any kind to put.
#[derive(Clone, Debug)]
pub struct Node {
	/// Whether the peer already has everything that it needs from the node.
	pub available: bool,

	pub descendants: bool,
	pub eager: bool,
	pub id: tg::Id,
	pub kind: Option<ObjectKind>,

	/// Whether the peer has the node, and so this side only finds its children.
	pub lookup: bool,

	pub parent: Option<tg::Id>,

	/// The permissions that the subject has on the node.
	pub permissions: Set,

	pub push_kind: Option<PushKind>,
	pub selector: Option<tg::Selector<tg::Id>>,
	pub send: bool,

	/// The subject to put the node for, or none for the caller. The peer asks for each node of another subject individually.
	pub subject: Option<Subject>,
}

/// The state of a put that does not belong to one node.
#[derive(Default)]
pub(super) struct State {
	actions: Actions,

	/// The number of nodes that the stages have not finished.
	count: usize,

	/// Whether the peer cannot ask for anything else.
	ended: bool,

	/// The order of each node that the peer needs urgently, although the node is not in scope yet.
	orders: BTreeMap<Key, Order>,

	/// The requests for nodes that are not in scope yet.
	requests: BTreeMap<Key, GetNodeMessage>,

	/// Whether to put only the roots and their descendants, rather than every node that the peer asks for.
	restricted: bool,

	/// The roots that were submitted on this side and that the peer has not finished.
	roots: BTreeMap<u64, Root>,

	/// The requests whose specifiers are not resolved yet.
	selectors: HashMap<tg::Specifier, Selector, fnv::FnvBuildHasher>,

	/// The sequence number of the next root.
	sequence: u64,
}

/// A root that was submitted on this side.
struct Root {
	descendants: bool,
	id: tg::Id,
	subject: Subject,
}

/// What the peer needs from the node that a specifier names.
struct Selector {
	descendants: bool,
	eager: bool,
	process: tg::process::Availability,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Descendants {
	pub(super) eager: bool,
	pub(super) requested: bool,
}

/// What this side must do for a request.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Action {
	pub descendants: bool,
	pub send: bool,
}

/// A request for a node to be sent to the other side.
#[derive(Default)]
pub(super) struct Request {
	pub descendants: bool,
	pub eager: bool,
	pub kind: Option<ObjectKind>,
	pub parent: Option<tg::Id>,
	pub selector: Option<tg::Selector<tg::Id>>,
}

impl Node {
	#[must_use]
	pub fn new(id: tg::Id, eager: bool) -> Self {
		let permissions = Graph::goal_permissions(&id, false);
		Self {
			available: false,
			descendants: true,
			eager,
			id,
			kind: None,
			lookup: false,
			parent: None,
			permissions,
			push_kind: None,
			selector: None,
			send: true,
			subject: None,
		}
	}
}

impl Graph {
	/// Prepare to put nodes. A restricted put has only the roots and their descendants, rather than every node that the peer asks for.
	pub fn start_remote(&mut self, restricted: bool) {
		self.put.restricted = restricted;
	}

	/// Take what the stages must do after the updates since the last call.
	pub fn take_remote_actions(&mut self) -> Actions {
		std::mem::take(&mut self.put.actions)
	}

	/// Record that the peer cannot ask for anything else.
	pub fn end_remote_input(&mut self) {
		self.put.ended = true;
	}

	/// Whether the peer cannot ask for anything else, and the stages finished every node.
	#[must_use]
	pub fn end_remote(&self) -> bool {
		self.put.ended && self.put.selectors.is_empty() && self.put.count == 0
	}

	/// Add a root, and assign its sequence number.
	pub fn insert_remote_root(
		&mut self,
		root: &mut PutRootMessage,
		ancestors: &[tg::Id],
		submitted: bool,
	) {
		root.sequence = self.put.sequence;
		self.put.sequence += 1;
		let subject = root.principal.to_subject();

		// The goal of a root that is not an object decides which of its descendants are in scope.
		let descendants = !root.id.kind().is_object() || Self::root_descendants(root);

		if submitted {
			let key = (root.id.clone(), subject.clone());
			if self.put.orders.remove(&key).is_some() {
				root.priority = Priority::High;
			}
			let (id, subject) = key;
			let submitted = Root {
				descendants,
				id,
				subject,
			};
			self.put.roots.insert(root.sequence, submitted);
		}
		if let tg::Availability::Process(goal) = &root.availability {
			self.require_remote_process(&root.id, &subject, goal);
		}
		let added = self.insert_scope(&root.id, &subject, ancestors, descendants);
		self.enqueue_waiting(added, &subject);

		// A runner waits until the peer asks for the node of a root.
		if !self.runner {
			if root.priority.is_high() {
				self.promote_remote(&root.id, (root.priority, root.kind));
			}
			let node = Node {
				descendants,
				push_kind: root.kind,
				subject: (subject != self.principal).then_some(subject),
				..Node::new(root.id.clone(), self.eager)
			};
			self.enqueue_remote_root(node);
		}
	}

	/// Record that the peer finished a root that was submitted on this side. Return false if there is no such root.
	pub fn finish_remote_root(&mut self, sequence: u64) -> bool {
		let Some(root) = self.put.roots.remove(&sequence) else {
			return false;
		};
		self.release_scope(&root.id, &root.subject, root.descendants);

		true
	}

	/// Whether the peer has to finish any root that was submitted on this side.
	#[must_use]
	pub fn has_remote_roots(&self) -> bool {
		!self.put.roots.is_empty()
	}

	/// Record that the peer asked for a node by its specifier, which a stage must resolve first.
	pub fn insert_remote_selector(&mut self, specifier: tg::Specifier, message: &GetNodeMessage) {
		if let Some(selector) = self.put.selectors.get_mut(&specifier) {
			selector.descendants |= message.descendants;
			selector.eager |= message.eager;
			selector.process.merge(&message.process);
			return;
		}
		let selector = Selector {
			descendants: message.descendants,
			eager: message.eager,
			process: message.process.clone(),
		};
		self.put.actions.specifiers.push(specifier.clone());
		self.put.selectors.insert(specifier, selector);
	}

	/// Record the node that a specifier names, or that there is none.
	pub fn resolve_remote_selector(
		&mut self,
		specifier: &tg::Specifier,
		id: Option<tg::Id>,
	) -> tg::Result<()> {
		let selector = self
			.put
			.selectors
			.remove(specifier)
			.ok_or_else(|| tg::error!(%specifier, "missing the selector request"))?;
		let Some(id) = id else {
			return Ok(());
		};
		self.retain_selector_ancestors(specifier, &id);
		let subject = self.principal.clone();
		self.require_remote_process(&id, &subject, &selector.process);
		let node = Node {
			descendants: selector.descendants,
			selector: Some(tg::Selector::Specifier(specifier.clone())),
			..Node::new(id, selector.eager)
		};
		self.enqueue_remote_root(node);

		Ok(())
	}

	/// Record that the peer asked for a node. Return false if the node will never be in scope.
	pub fn update_node_remote_requested(
		&mut self,
		id: tg::Id,
		message: GetNodeMessage,
	) -> tg::Result<bool> {
		let order = (message.priority, message.kind);
		let subject = message
			.subject
			.clone()
			.unwrap_or_else(|| self.principal.clone());
		let mut descendants = message.descendants;
		let mut eager = message.eager;
		if self.put.restricted {
			let Some(scope) = self.scope_descendants(&id, &subject) else {
				// A peer that names the subject only asks for the children of the nodes that it has.
				if message.subject.is_some() {
					return Ok(false);
				}
				let key = (id, subject);
				if order.0.is_high() {
					self.insert_waiting_order(key.clone(), order);
				}

				// Keep a lazy request until its node is in scope, because the peer sends each request once.
				if !self.eager {
					self.insert_waiting_request(key, message)?;
				}

				return Ok(true);
			};
			descendants &= scope;
			eager |= self.eager;
		} else if descendants {
			// A peer can ask for descendants only within the goals of an explicit put.
			self.require_remote_process(&id, &subject, &message.process);
		}
		if order.0.is_high() {
			self.promote_remote(&id, order);
		}
		let node = Node {
			descendants,
			push_kind: message.kind,
			subject: message.subject,
			..Node::new(id, eager)
		};
		self.enqueue_remote_root(node);

		Ok(true)
	}

	/// Record that the peer needs a node for a subject, or for the caller, in the order.
	pub fn prioritize_remote(&mut self, id: &tg::Id, subject: Option<&Subject>, order: Order) {
		let subject = subject.unwrap_or(&self.principal);
		let known = if self.put.restricted {
			self.in_scope(id, subject)
		} else {
			self.contains_node(id)
		};
		if known {
			self.promote_remote(id, order);
		} else if self.put.restricted && order.0.is_high() {
			let key = (id.clone(), subject.clone());
			self.insert_waiting_order(key, order);
		}
	}

	/// Record what the peer has of a node for a subject, or for the caller. The peer asks for the children that it still needs, so find them first. Return whether there is a lookup to wait for.
	pub fn update_node_remote_available(
		&mut self,
		id: &tg::Id,
		subject: Option<&Subject>,
		availability: &tg::Availability,
	) -> bool {
		let available = match (subject, availability) {
			(Some(_), tg::Availability::Object(availability)) => availability.subtree,
			(Some(subject), tg::Availability::Process(availability)) => {
				let goal = self.remote_process_goal(id, subject);
				Self::process_available(availability, &goal)
			},
			(None, _) => {
				self.merge_remote_availability(id, availability);
				self.node_remote_available(id)
			},
		};
		let in_scope =
			!self.put.restricted || self.in_scope(id, subject.unwrap_or(&self.principal));

		// An eager sync finds every child in any case.
		if available || !in_scope || (self.put.restricted && self.eager) {
			return false;
		}
		let node = Node {
			descendants: false,
			lookup: true,
			send: false,
			subject: subject.cloned(),
			..Node::new(id.clone(), false)
		};
		self.push_remote(node);

		true
	}

	fn merge_remote_availability(&mut self, id: &tg::Id, availability: &tg::Availability) {
		let index = self.nodes.ensure(id.clone());
		match (&mut self.nodes[index].inner, availability) {
			(Inner::Object(inner), tg::Availability::Object(availability)) => {
				inner.remote_availability = Some(availability.clone());
			},
			(Inner::Process(inner), tg::Availability::Process(availability)) => {
				let mut availability = availability.clone();
				Self::normalize_process_availability(&mut availability);
				inner.remote_availability = Some(Self::merge_process_availability(
					inner.remote_availability.as_ref(),
					availability,
				));
			},
			_ => return,
		}
		self.put.actions.available = true;
		self.propagate_local();
		self.propagate_process_remote_availability([index]);
	}

	/// Try again to send a missing object, with a new path to verify it with.
	pub fn retry_object(&mut self, arg: tg::node::Arg<tg::object::Id>) -> tg::Result<()> {
		let id = tg::Id::from(arg.node);
		let Some(node) = self.nodes.get_mut(&id) else {
			return Err(tg::error!(%id, "unexpected object retry"));
		};
		if !node.remote_missing {
			return Err(tg::error!(%id, "the object is not missing"));
		}
		let goal = std::mem::take(&mut node.remote_descendants);
		node.remote_missing = false;
		self.ancestors.insert(id.clone(), arg.ancestors);
		let node = Node {
			descendants: goal.requested,
			..Node::new(id, goal.eager)
		};
		self.enqueue_remote(node);

		Ok(())
	}

	/// Record the children of a node that this side read with the goal. Do this before sending the node, so that a lazy request can reach them immediately.
	pub fn update_node_remote_children(
		&mut self,
		node: &Node,
		children: &[tg::Id],
		goal: &tg::process::Availability,
	) {
		// Ignore a read that outlived its last root.
		let subject = node.subject.as_ref().unwrap_or(&self.principal).clone();
		if self.put.restricted && !self.in_scope(&node.id, &subject) {
			return;
		}
		let child_goal = if node.id.kind() == tg::id::Kind::Process {
			Self::process_availability_for_child(goal)
		} else {
			goal.clone()
		};
		let increased = children
			.iter()
			.filter(|child| self.require_remote_process(child, &subject, &child_goal))
			.collect::<Vec<_>>();
		if !self.put.restricted {
			return;
		}
		let permissions = Self::permissions_for_goal(&node.id, goal);
		let authorized = node.permissions.contains(permissions);
		let added = self.extend_scope(&node.id, &subject, children, authorized);
		self.enqueue_waiting(added, &subject);

		// Read the children again for the stronger goal, which an eager sync does in any case.
		if !self.eager {
			for child in increased {
				self.enqueue_remote(Node::new(child.clone(), false));
			}
		}
	}

	/// Record that this side is looking for a node. Return whether the peer does not know this yet.
	pub fn update_node_remote_pending(&mut self, id: &tg::Id) -> bool {
		let index = self.nodes.ensure(id.clone());
		!std::mem::replace(&mut self.nodes[index].remote_pending, true)
	}

	/// Record that this side sent a node.
	pub fn update_node_remote_sent(&mut self, node: &Node) {
		// The peer asks for the nodes of other subjects individually.
		if node.subject.is_some() {
			return;
		}
		let index = self.nodes.ensure(node.id.clone());
		let node = &mut self.nodes[index];
		node.remote_missing = false;
		node.remote_requested = false;
		node.remote_sent = true;
		match &mut node.inner {
			Inner::Database(inner) => inner.remote_selectors.clear(),
			Inner::Object(_) => (),
			Inner::Process(inner) => {
				self.put.actions.available |= inner.remote_availability.is_none();
				inner.remote_availability.get_or_insert_default();
			},
		}
	}

	/// Record that this side cannot send a node, and get the selectors to report to the peer.
	pub fn update_node_remote_missing(&mut self, node: &Node) -> BTreeSet<tg::Selector<tg::Id>> {
		let selector = tg::Selector::Id(node.id.clone());
		if !node.send {
			return BTreeSet::new();
		}
		if node.subject.is_some() {
			return [selector].into();
		}
		let index = self.nodes.ensure(node.id.clone());
		let node = &mut self.nodes[index];
		if node.remote_missing {
			return BTreeSet::new();
		}
		node.remote_missing = true;
		node.remote_requested = false;
		let mut selectors = match &mut node.inner {
			Inner::Database(inner) => std::mem::take(&mut inner.remote_selectors),
			Inner::Object(_) | Inner::Process(_) => BTreeSet::new(),
		};
		if selectors.is_empty() {
			selectors.insert(selector);
		}

		selectors
	}

	/// Record that a stage finished a node, and enqueue its children if the sync is eager.
	pub fn finish_node_remote(
		&mut self,
		node: &Node,
		children: impl IntoIterator<Item = (tg::Id, Option<ObjectKind>)>,
	) {
		if node.descendants && node.eager {
			for (id, kind) in children {
				let child = Node {
					kind: kind.or(node.kind),
					parent: Some(node.id.clone()),
					..Node::new(id, true)
				};
				self.enqueue_remote(child);
			}
		}
		if node.lookup {
			self.put.actions.lookups.push(node.subject.clone());
		}
		self.put.count = self
			.put
			.count
			.checked_sub(1)
			.expect("the number of unfinished nodes must be positive");
	}

	/// Get the order in which to put a node. A node without a kind of push takes the kind that it was promoted with.
	#[must_use]
	pub fn remote_order(&self, node: &Node) -> Order {
		let order = (Priority::Normal, node.push_kind);
		let promoted = self.nodes.get(&node.id).and_then(|node| node.remote_order);
		match promoted {
			Some(promoted) if node.push_kind.is_none() => promoted,
			Some(promoted) => order.min(promoted),
			None => order,
		}
	}

	/// Get whether the other side already has everything that it needs from the node.
	#[must_use]
	pub fn node_remote_available(&self, id: &tg::Id) -> bool {
		match self.nodes.get(id).map(|node| &node.inner) {
			Some(Inner::Object(inner)) => inner
				.remote_availability
				.as_ref()
				.is_some_and(|availability| availability.subtree),
			Some(Inner::Process(inner)) => {
				inner
					.remote_availability
					.as_ref()
					.is_some_and(|availability| {
						let goal = self.remote_process_goal(id, &self.principal);
						Self::process_available(availability, &goal)
					})
			},
			Some(Inner::Database(_)) | None => false,
		}
	}

	/// Whether this side told the peer that it cannot send the node.
	#[must_use]
	pub fn node_remote_missing(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| node.remote_missing)
	}

	#[must_use]
	pub fn node_remote_sent(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| node.remote_sent)
	}

	/// Keep a request until its node is in scope. The sync fails if too many requests wait at once.
	fn insert_waiting_request(&mut self, key: Key, request: GetNodeMessage) -> tg::Result<()> {
		let requests = &mut self.put.requests;
		if requests.len() >= MAX_WAITING_NODES && !requests.contains_key(&key) {
			return Err(tg::error!(
				"the peer sent too many requests for nodes that are not in the scope of the sync"
			));
		}
		requests.insert(key, request);

		Ok(())
	}

	/// Remember the order of a node until it is in scope.
	fn insert_waiting_order(&mut self, key: Key, order: Order) {
		let orders = &mut self.put.orders;
		if orders.len() < MAX_WAITING_NODES || orders.contains_key(&key) {
			orders.insert(key, order);
		}
	}

	/// Enqueue the nodes that the peer asked for before they were in scope.
	fn enqueue_waiting(&mut self, added: Vec<tg::Id>, subject: &Subject) {
		for id in added {
			if self.put.orders.is_empty() && self.put.requests.is_empty() {
				break;
			}
			let key = (id, subject.clone());
			let order = self.put.orders.remove(&key);
			let request = self.put.requests.remove(&key);
			let (id, _) = key;
			if let Some(order) = order {
				self.promote_remote(&id, order);
			}
			if let Some(request) = request {
				let node = Node {
					descendants: request.descendants,
					push_kind: request.kind,
					..Node::new(id, request.eager)
				};
				self.enqueue_remote_root(node);
			}
		}
	}

	/// Put a node in the order, whenever it is enqueued.
	fn promote_remote(&mut self, id: &tg::Id, order: Order) {
		let index = self.nodes.ensure(id.clone());
		let promoted = &mut self.nodes[index].remote_order;
		if promoted.is_some_and(|promoted| promoted <= order) {
			return;
		}
		*promoted = Some(order);
		self.put.actions.promotions.push((id.clone(), order));
	}

	/// Enqueue a root, or a node that the peer asked for.
	fn enqueue_remote_root(&mut self, node: Node) {
		if node.subject.is_none() {
			let index = self.nodes.ensure(node.id.clone());
			self.nodes[index].remote_root = true;

			// A lazy peer asks again only if another subject needs the node.
			if !node.eager {
				self.reset_node_remote(index);
			}
		}
		self.enqueue_remote(node);
	}

	/// Forget that the other side had the node or that this side could not send it.
	fn reset_node_remote(&mut self, index: usize) {
		let node = &mut self.nodes[index];
		node.remote_descendants = Descendants::default();
		node.remote_missing = false;
		match &mut node.inner {
			Inner::Database(_) => (),
			Inner::Object(inner) => inner.remote_availability = None,
			Inner::Process(inner) => inner.remote_availability = None,
		}
	}

	fn enqueue_remote(&mut self, mut node: Node) {
		if node.subject.is_some() {
			node.descendants = false;
			self.push_remote(node);
			return;
		}

		// Skip what this side already sent, and what the peer already has.
		let selector = node
			.selector
			.take()
			.unwrap_or_else(|| tg::Selector::Id(node.id.clone()));
		let request = Request {
			descendants: node.descendants,
			eager: node.eager,
			kind: node.kind,
			parent: node.parent.take(),
			selector: Some(selector.clone()),
		};
		let action = self.update_node_remote(&node.id, request);
		node.available = self.node_remote_available(&node.id);
		node.descendants = action.descendants;
		node.selector = Some(selector);
		node.send = action.send;
		if node.available || node.descendants || node.send {
			self.push_remote(node);
		}
	}

	/// Give a node to the stages, which must finish it.
	fn push_remote(&mut self, node: Node) {
		self.put.count += 1;
		self.put.actions.nodes.push(node);
	}

	/// Record a request from the other side for the node, and get what this side must do for it.
	pub(super) fn update_node_remote(&mut self, id: &tg::Id, arg: Request) -> Action {
		let Request {
			descendants,
			eager,
			kind,
			parent,
			selector,
		} = arg;
		let index = self.nodes.ensure(id.clone());
		let available = self.node_remote_available(id);

		// Update the remote state.
		let node = &mut self.nodes[index];
		if let Inner::Database(inner) = &mut node.inner {
			if node.remote_missing {
				// Another selector can request a missing node again.
				node.remote_descendants = Descendants::default();
				node.remote_missing = false;
			}
			if !node.remote_sent {
				inner.remote_selectors.extend(selector);
			}
		}
		let descendants = node
			.remote_descendants
			.request(descendants, eager, available);
		let send =
			!available && !node.remote_missing && !node.remote_requested && !node.remote_sent;
		node.remote_requested |= send;
		let action = Action { descendants, send };
		self.queue_local(index);
		if !action.descendants && !action.send && parent.is_none() {
			self.propagate_local();
			return action;
		}

		// Add the parent edge.
		let mut available = vec![index];
		if let Some(parent) = parent {
			let index_ = self.nodes.get_index_of(&parent).unwrap();
			let parent = match (&self.nodes[index_].inner, kind) {
				(Inner::Database(_), _) => Parent::Node(index_),
				(Inner::Object(_), _) => Parent::Object(index_),
				(Inner::Process(_), None) => Parent::Process(index_),
				(Inner::Process(_), Some(kind)) => Parent::ProcessObject {
					index: index_,
					kind,
				},
			};
			if self.insert_remote_edge(parent, index) && matches!(parent, Parent::Process(_)) {
				available.extend(self.inherit_process_remote_availability(index_, &[index]));
			}
			self.insert_local_edge(parent, index);
		}
		self.propagate_local();

		self.propagate_process_remote_availability(available);

		action
	}

	/// Record an edge that was found by sending the parent. Return false if the edge was already recorded.
	fn insert_remote_edge(&mut self, parent: Parent, child: usize) -> bool {
		let node = &mut self.nodes[parent.index()];
		if let Parent::ProcessObject { kind, .. } = parent {
			let inner = node.inner.unwrap_process_mut();
			if !inner.remote_objects.insert((child, kind)) {
				return false;
			}
			if let Some(objects) = &mut inner.objects {
				objects.push((child, kind));
			}
		} else {
			if !node.remote_children.insert(child) {
				return false;
			}
			if let Some(children) = &mut node.children {
				children.push(child);
			}
		}

		true
	}

	pub(super) fn inherit_process_remote_availability(
		&mut self,
		parent: usize,
		children: &[usize],
	) -> Vec<usize> {
		let Some(availability) = self.nodes.get_index(parent).and_then(|(_, node)| {
			let node = node.inner.try_unwrap_process_ref().ok()?;
			let availability = node.remote_availability.as_ref()?;
			let availability = Self::process_availability_for_child(availability);
			Self::process_any_available(&availability).then_some(availability)
		}) else {
			return Vec::new();
		};
		children
			.iter()
			.copied()
			.filter(|&child| self.merge_process_remote_availability_at(child, &availability))
			.collect()
	}

	pub(super) fn propagate_process_remote_availability(
		&mut self,
		indices: impl IntoIterator<Item = usize>,
	) {
		// Seed the queue.
		let mut queue = VecDeque::new();
		let mut queued = HashSet::<usize, fnv::FnvBuildHasher>::default();
		for index in indices {
			if queued.insert(index) {
				queue.push_back(index);
			}
		}

		// Propagate each newly available field.
		while let Some(index) = queue.pop_front() {
			queued.remove(&index);
			let Some(availability) = self.take_process_remote_availability_delta(index) else {
				continue;
			};
			let children = self.nodes[index]
				.remote_children
				.iter()
				.copied()
				.collect::<Vec<_>>();
			for child in children {
				if !self.merge_process_remote_availability_at(child, &availability) {
					continue;
				}
				if queued.insert(child) {
					queue.push_back(child);
				}
			}
		}
	}

	fn merge_process_remote_availability_at(
		&mut self,
		index: usize,
		availability: &tg::process::Availability,
	) -> bool {
		let Some((_, node)) = self.nodes.get_index_mut(index) else {
			return false;
		};
		let Ok(node) = node.inner.try_unwrap_process_mut() else {
			return false;
		};
		let merged = Self::merge_process_availability(
			node.remote_availability.as_ref(),
			availability.clone(),
		);
		if node.remote_availability.as_ref() == Some(&merged) {
			return false;
		}
		node.remote_availability = Some(merged);
		self.put.actions.available = true;

		true
	}

	fn take_process_remote_availability_delta(
		&mut self,
		index: usize,
	) -> Option<tg::process::Availability> {
		let (_, node) = self.nodes.get_index_mut(index)?;
		let node = node.inner.try_unwrap_process_mut().ok()?;
		let availability = node.remote_availability.as_ref()?;
		let propagated = &mut node.remote_propagated_availability;

		// Compute the fields that have not been propagated.
		let delta = tg::process::Availability {
			node_command_objects: false,
			node_error_objects: false,
			node_log_objects: false,
			node_output_objects: false,
			subtree: availability.subtree && !propagated.subtree,
			subtree_command_objects: availability.subtree_command_objects
				&& !propagated.subtree_command_objects,
			subtree_error_objects: availability.subtree_error_objects
				&& !propagated.subtree_error_objects,
			subtree_log_objects: availability.subtree_log_objects
				&& !propagated.subtree_log_objects,
			subtree_output_objects: availability.subtree_output_objects
				&& !propagated.subtree_output_objects,
		};

		// Record the delta before walking the children so each available field crosses each edge once.
		propagated.subtree |= delta.subtree;
		propagated.subtree_command_objects |= delta.subtree_command_objects;
		propagated.subtree_error_objects |= delta.subtree_error_objects;
		propagated.subtree_log_objects |= delta.subtree_log_objects;
		propagated.subtree_output_objects |= delta.subtree_output_objects;

		// Derive the availability for the children.
		let availability = Self::process_availability_for_child(&delta);

		Self::process_any_available(&availability).then_some(availability)
	}
}

impl Descendants {
	fn request(&mut self, enabled: bool, eager: bool, complete: bool) -> bool {
		let upgrade = enabled && eager && !self.eager;
		let enqueue = enabled && (!self.requested || upgrade) && !complete;
		self.requested |= enabled;
		self.eager |= enabled && eager;

		enqueue
	}
}
