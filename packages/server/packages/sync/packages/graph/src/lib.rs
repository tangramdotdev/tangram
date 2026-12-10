use {
	indexmap::IndexSet,
	num::ToPrimitive as _,
	smallvec::SmallVec,
	std::{
		collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
		time::Instant,
	},
	tangram_client::prelude::*,
};

mod arena;
mod gc;
mod local;
mod state;
#[cfg(test)]
mod tests;

pub use self::{
	arena::{NodeKey, NodeMap},
	gc::Root,
};

/// The graph settles local proofs and derived metadata before each update returns; it publishes derived metadata only after the complete dependency set and the required facts are known.
pub struct Graph {
	changed: Option<tokio::sync::mpsc::WeakUnboundedSender<Vec<tg::Id>>>,
	checkout_contained_blobs: HashSet<tg::blob::Id, tg::id::BuildHasher>,
	checkout_files: BTreeMap<tg::blob::Id, Vec<CheckoutFile>>,
	checkout_graph_offsets: HashMap<tg::graph::Id, (tg::graph::Id, usize), tg::id::BuildHasher>,
	checkout_graph_roots: HashSet<tg::graph::Id, tg::id::BuildHasher>,
	checkout_objects: BTreeMap<tg::object::Id, tg::artifact::Id>,
	checkout_pointers: bool,
	checkout_queued_objects: HashSet<tg::object::Id, tg::id::BuildHasher>,
	checkouts: BTreeMap<tg::artifact::Id, Checkout>,
	get_end_received: bool,
	get_open: bool,
	local_pending_roots: usize,
	local_queue: VecDeque<NodeKey>,
	local_queued: HashSet<NodeKey, fnv::FnvBuildHasher>,
	local_roots: HashSet<tg::Id, fnv::FnvBuildHasher>,
	local_selectors: HashSet<tg::Specifier, fnv::FnvBuildHasher>,
	location_selector_tokens:
		HashMap<tg::Specifier, tg::authorization::Tokens, fnv::FnvBuildHasher>,
	location_tokens: HashMap<tg::Id, tg::authorization::Tokens, fnv::FnvBuildHasher>,
	nodes: NodeMap<Node>,
	process_children: bool,
	process_command_objects: bool,
	process_error_objects: bool,
	process_log_objects: bool,
	process_output_objects: bool,
	remote_pending_roots: usize,
	remote_roots: HashSet<tg::Id, fnv::FnvBuildHasher>,
	remote_selectors: HashMap<tg::Specifier, RemoteSelector, fnv::FnvBuildHasher>,
	roots: BTreeMap<u64, Root>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Checkout {
	pub dependencies: Vec<tg::Id>,
	pub put: [u8; 16],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckoutFile {
	pub dependencies: Vec<tg::Id>,
	pub executable: bool,
	pub id: tg::file::Id,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Parent {
	Node(NodeKey),
	Object(NodeKey),
	Process(NodeKey),
	ProcessObject { key: NodeKey, kind: ObjectKind },
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ObjectKind {
	Command,
	Error,
	Log,
	Output,
}

#[derive(Debug, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref, ref_mut)]
#[unwrap(ref, ref_mut)]
pub enum Node {
	Group(DatabaseNode),
	Object(ObjectNode),
	Organization(DatabaseNode),
	Process(ProcessNode),
	Sandbox(DatabaseNode),
	Secret(DatabaseNode),
	Tag(DatabaseNode),
	User(DatabaseNode),
}

#[derive(Clone, Debug, Default)]
pub struct DatabaseNode {
	children: Option<Vec<NodeKey>>,
	local_end: bool,
	local_message: Option<tg::sync::PutNodeMessage>,
	local_requested: bool,
	local_tokens: tg::authorization::tokens::Entry,
	parents: IndexSet<Parent, fnv::FnvBuildHasher>,
	remote_descendants: Descendants,
	remote_end: bool,
	remote_missing: bool,
	remote_pending_children: Option<usize>,
	remote_requested: bool,
	remote_selectors: BTreeSet<tg::Selector<tg::Id>>,
	remote_sent: bool,
	remote_tokens: tg::authorization::tokens::Entry,
}

#[derive(Clone, Debug, Default)]
pub struct ObjectNode {
	children: Option<Vec<NodeKey>>,
	indexed: bool,
	indexed_at: Option<Instant>,
	local_availability: Option<tg::object::Availability>,
	local_end: bool,
	local_permissions: Option<tg::authorization::permission::Set>,
	local_storage: tg::object::storage::Set,
	local_tokens: tg::authorization::tokens::Entry,
	marked: bool,
	marked_subtree: bool,
	metadata: Option<tg::object::Metadata>,
	parents: IndexSet<Parent, fnv::FnvBuildHasher>,
	put: Option<[u8; 16]>,
	received: bool,
	remote_availability: Option<tg::object::Availability>,
	remote_children: HashSet<NodeKey, fnv::FnvBuildHasher>,
	remote_descendants: Descendants,
	remote_end: bool,
	remote_missing: bool,
	remote_pending_children: Option<usize>,
	remote_requested: bool,
	remote_sent: bool,
	remote_tokens: tg::authorization::tokens::Entry,
	requested: Option<Requested>,
	state: state::Object,
	subject_permissions:
		BTreeMap<tg::authorization::Subject, tg::authorization::permission::object::Set>,
}

#[derive(Clone, Debug, Default)]
pub struct ProcessNode {
	children: Option<Vec<NodeKey>>,
	data: Option<tg::process::Data>,
	indexed: bool,
	indexed_at: Option<Instant>,
	local_availability: Option<tg::process::Availability>,
	local_end: bool,
	local_permissions: Option<tg::authorization::permission::Set>,
	local_storage: tg::process::storage::Set,
	local_tokens: tg::authorization::tokens::Entry,
	marked: bool,
	metadata: Option<tg::process::Metadata>,
	objects: Option<Vec<(NodeKey, tangram_index::process::object::Kind)>>,
	parents: IndexSet<Parent, fnv::FnvBuildHasher>,
	received: bool,
	remote_availability: Option<tg::process::Availability>,
	remote_children: HashSet<NodeKey, fnv::FnvBuildHasher>,
	remote_descendants: Descendants,
	remote_end: bool,
	remote_missing: bool,
	remote_objects: HashSet<(NodeKey, ObjectKind), fnv::FnvBuildHasher>,
	remote_pending_children: Option<usize>,
	remote_pending_command_objects: usize,
	remote_pending_error_objects: usize,
	remote_pending_log_objects: usize,
	remote_pending_output_objects: usize,
	remote_propagated_availability: tg::process::Availability,
	remote_requested: bool,
	remote_sent: bool,
	remote_tokens: tg::authorization::tokens::Entry,
	requested: Option<Requested>,
	state: Box<state::Process>,
	subject_permissions:
		BTreeMap<tg::authorization::Subject, tg::authorization::permission::process::Set>,
}

#[derive(Clone, Debug, Default)]
struct Descendants {
	eager: bool,
	requested: bool,
	sent: bool,
}

#[derive(Clone, Copy)]
enum ProofScope<'a> {
	Local,
	Subject(Option<&'a tg::authorization::Subject>),
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RemoteAction {
	pub descendants: bool,
	pub send: bool,
}

#[derive(Clone, Debug)]
pub struct RemoteSelector {
	pub descendants: bool,
	pub eager: bool,
	pub tokens: tg::authorization::tokens::Entry,
}

#[derive(Clone, Debug, Default)]
pub struct Requested {
	pub eager: bool,
}

pub struct Authorization {
	pub permissions: tg::authorization::permission::Set,
	pub tokens: tg::authorization::tokens::Entry,
}

pub struct UpdateObjectLocalArg<'a> {
	pub data: Option<&'a tg::object::Data>,
	pub id: &'a tg::object::Id,
	pub marked: Option<bool>,
	pub metadata: Option<tg::object::Metadata>,
	pub permissions: Option<tg::authorization::permission::Set>,
	pub put: Option<[u8; 16]>,
	pub requested: Option<Requested>,
	pub storage: Option<tg::object::storage::Set>,
}

pub struct UpdateProcessLocalArg<'a> {
	pub data: Option<&'a tg::process::Data>,
	pub id: &'a tg::process::Id,
	pub marked: Option<bool>,
	pub metadata: Option<tg::process::Metadata>,
	pub permissions: Option<tg::authorization::permission::Set>,
	pub requested: Option<Requested>,
	pub storage: Option<tg::process::storage::Set>,
}

impl Graph {
	#[must_use]
	pub fn new(arg: &tg::sync::Arg, checkout_pointers: bool) -> Self {
		// Create the graph.
		let mut graph = Graph {
			changed: None,
			checkout_contained_blobs: HashSet::default(),
			checkout_files: BTreeMap::new(),
			checkout_graph_offsets: HashMap::default(),
			checkout_graph_roots: HashSet::default(),
			checkout_objects: BTreeMap::new(),
			checkout_pointers,
			checkout_queued_objects: HashSet::default(),
			checkouts: BTreeMap::new(),
			get_end_received: false,
			get_open: false,
			local_pending_roots: 0,
			local_queue: VecDeque::new(),
			local_queued: HashSet::default(),
			local_roots: HashSet::default(),
			local_selectors: arg
				.get
				.iter()
				.filter_map(|node| match &node.node {
					tg::Selector::Id(_) => None,
					tg::Selector::Specifier(specifier) => Some(specifier.clone()),
				})
				.collect(),
			location_selector_tokens: HashMap::default(),
			location_tokens: HashMap::default(),
			nodes: NodeMap::default(),
			process_children: arg.process_children,
			process_command_objects: arg.process_command_objects,
			process_error_objects: arg.process_error_objects,
			process_log_objects: arg.process_log_objects,
			process_output_objects: arg.process_output_objects,
			remote_pending_roots: 0,
			remote_roots: HashSet::default(),
			remote_selectors: HashMap::default(),
			roots: BTreeMap::new(),
		};

		// Add the roots.
		for root in &arg.get {
			let tg::Selector::Id(id) = &root.node else {
				continue;
			};
			graph.insert_local_root(id.clone());
		}
		for root in &arg.put {
			graph.insert_remote_root(root.clone());
		}

		// Add the root tokens.
		for root in &arg.roots {
			graph.insert_location_tokens(&root.node, &root.options.tokens);
		}
		for root in &arg.get {
			let tg::Selector::Id(id) = &root.node else {
				continue;
			};
			let local = arg.root_tokens(&root.node).local_entry();
			let remote = root.options.tokens.local_entry();
			graph.update_root_tokens(id, &local, &remote);
		}
		for root in &arg.put {
			let local = arg
				.root_tokens(&tg::Selector::Id(root.clone()))
				.local_entry();
			graph.update_root_tokens(root, &local, &tg::authorization::tokens::Entry::default());
		}

		graph
	}

	#[must_use]
	pub fn checkout_files(&self) -> &BTreeMap<tg::blob::Id, Vec<CheckoutFile>> {
		&self.checkout_files
	}

	#[must_use]
	pub fn checkout_objects(&self) -> &BTreeMap<tg::object::Id, tg::artifact::Id> {
		&self.checkout_objects
	}

	#[must_use]
	pub fn checkouts(&self) -> &BTreeMap<tg::artifact::Id, Checkout> {
		&self.checkouts
	}

	#[must_use]
	pub fn nodes(&self) -> &NodeMap<Node> {
		&self.nodes
	}

	#[must_use]
	pub fn remote_roots(&self) -> &HashSet<tg::Id, fnv::FnvBuildHasher> {
		&self.remote_roots
	}

	pub fn insert_checkout(&mut self, artifact: tg::artifact::Id, checkout: Checkout) {
		self.checkouts
			.entry(artifact)
			.and_modify(|existing| existing.put = existing.put.max(checkout.put))
			.or_insert(checkout);
	}

	pub fn insert_checkout_object(&mut self, object: tg::object::Id, artifact: tg::artifact::Id) {
		self.checkout_objects.insert(object, artifact);
	}

	pub fn finish_checkout(&mut self) {
		self.checkout_contained_blobs = HashSet::default();
	}

	pub fn finish_checkout_input(&mut self) -> BTreeMap<tg::blob::Id, Vec<CheckoutFile>> {
		self.checkout_queued_objects = HashSet::default();
		std::mem::take(&mut self.checkout_files)
	}

	pub fn queue_checkout_object(&mut self, id: &tg::object::Id) -> bool {
		self.checkout_queued_objects.insert(id.clone())
	}

	pub fn unqueue_checkout_object(&mut self, id: &tg::object::Id) {
		self.checkout_queued_objects.remove(id);
	}

	/// Add this side's tokens for a root, keyed by its locations.
	pub fn insert_location_tokens(
		&mut self,
		selector: &tg::Selector<tg::Id>,
		tokens: &tg::authorization::Tokens,
	) {
		match selector {
			tg::Selector::Id(id) => self.insert_node_location_tokens(id, tokens),
			tg::Selector::Specifier(specifier) => {
				self.location_selector_tokens
					.entry(specifier.clone())
					.or_default()
					.inherit(tokens);
			},
		}
	}

	/// Add this side's tokens for a node, keyed by its locations.
	pub fn insert_node_location_tokens(&mut self, id: &tg::Id, tokens: &tg::authorization::Tokens) {
		if tokens.is_empty() {
			return;
		}
		self.location_tokens
			.entry(id.clone())
			.or_default()
			.inherit(tokens);
	}

	/// Give the node that a specifier resolves to the tokens of the root that the specifier names.
	pub fn resolve_location_tokens(&mut self, specifier: &tg::Specifier, id: &tg::Id) {
		let Some(tokens) = self.location_selector_tokens.remove(specifier) else {
			return;
		};
		self.insert_node_location_tokens(id, &tokens);
	}

	pub fn update_root_tokens(
		&mut self,
		id: &tg::Id,
		local: &tg::authorization::tokens::Entry,
		remote: &tg::authorization::tokens::Entry,
	) {
		match id.kind() {
			tg::id::Kind::Process => {
				self.update_process_tokens(&id.clone().try_into().unwrap(), local, remote);
			},
			tg::id::Kind::Group
			| tg::id::Kind::Organization
			| tg::id::Kind::Sandbox
			| tg::id::Kind::Secret
			| tg::id::Kind::Tag
			| tg::id::Kind::User => self.update_node_tokens(id, local, remote),
			_ if tg::object::Id::try_from(id.clone()).is_ok() => {
				self.update_object_tokens(&id.clone().try_into().unwrap(), local, remote);
			},
			_ => {},
		}
	}

	pub fn set_get_open(&mut self, open: bool) {
		self.get_open = open;
	}

	pub fn mark_get_end_received(&mut self) {
		self.get_end_received = true;
	}

	pub fn insert_local_root(&mut self, id: tg::Id) -> bool {
		if !self.local_roots.insert(id.clone()) {
			return false;
		}
		let node = Node::for_id(&id);
		let (key, _) = self.nodes.get_or_insert_with(id, || node);
		let local_end = self.compute_local_end(key);
		self.nodes
			.get_by_key_mut(key)
			.unwrap()
			.1
			.set_local_end(local_end);
		if !local_end {
			self.local_pending_roots += 1;
		}

		if matches!(
			self.nodes.get_by_key(key).unwrap().1,
			Node::Object(_) | Node::Process(_)
		) {
			self.queue_local(key);
			self.propagate_local();
		}

		true
	}

	pub fn insert_local_selector(&mut self, specifier: tg::Specifier) -> bool {
		self.local_selectors.insert(specifier)
	}

	pub fn insert_remote_root(&mut self, id: tg::Id) {
		let remote_end = self.nodes.get(&id).is_some_and(Node::remote_end);
		if self.remote_roots.insert(id) && !remote_end {
			self.remote_pending_roots += 1;
		}
	}

	pub fn insert_remote_selector(
		&mut self,
		descendants: bool,
		eager: bool,
		specifier: tg::Specifier,
		tokens: tg::authorization::tokens::Entry,
	) -> bool {
		let Some(request) = self.remote_selectors.get_mut(&specifier) else {
			let request = RemoteSelector {
				descendants,
				eager,
				tokens,
			};
			self.remote_selectors.insert(specifier, request);

			return true;
		};
		request.descendants |= descendants;
		request.eager |= eager;
		request.tokens.inherit(&tokens);

		false
	}

	pub fn resolve_local_selector(&mut self, specifier: &tg::Specifier, id: tg::Id) -> bool {
		if !self.local_selectors.remove(specifier) {
			return false;
		}
		self.resolve_location_tokens(specifier, &id);
		self.insert_local_root(id);
		true
	}

	pub fn resolve_local_selector_missing(&mut self, specifier: &tg::Specifier) -> bool {
		self.local_selectors.remove(specifier)
	}

	pub fn resolve_remote_selector(&mut self, specifier: &tg::Specifier) -> Option<RemoteSelector> {
		self.remote_selectors.remove(specifier)
	}

	#[must_use]
	pub fn has_local_node(&self, id: &tg::Id) -> bool {
		self.local_roots.contains(id)
			|| self.nodes.get(id).is_some_and(|node| match node {
				Node::Group(node)
				| Node::Organization(node)
				| Node::Sandbox(node)
				| Node::Secret(node)
				| Node::Tag(node)
				| Node::User(node) => node.local_message.is_some() || node.local_requested,
				Node::Object(_) | Node::Process(_) => false,
			})
	}

	#[must_use]
	pub fn has_local_selector(&self, specifier: &tg::Specifier) -> bool {
		self.local_selectors.contains(specifier)
	}

	#[must_use]
	pub fn local_messages(&self) -> Vec<tg::sync::PutNodeMessage> {
		self.nodes
			.iter()
			.filter_map(|(_, _, node)| match node {
				Node::Group(node)
				| Node::Organization(node)
				| Node::Sandbox(node)
				| Node::Secret(node)
				| Node::Tag(node)
				| Node::User(node) => node.local_message.clone(),
				Node::Object(_) | Node::Process(_) => None,
			})
			.collect()
	}

	pub fn update_node_local_message(
		&mut self,
		message: tg::sync::PutNodeMessage,
	) -> tg::Result<()> {
		let id: tg::Id = match &message {
			tg::sync::PutNodeMessage::Group(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::Object(_) | tg::sync::PutNodeMessage::Process(_) => {
				return Err(tg::error!("invalid sync node kind"));
			},
			tg::sync::PutNodeMessage::Organization(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::Sandbox(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::Secret(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::Tag(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::User(message) => message.id.clone().into(),
		};
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone(), || Node::for_id(&id));
		let node = node.unwrap_database_mut();
		if node.local_message.is_some() {
			return Err(tg::error!("received the node more than once"));
		}
		node.local_message = Some(message);
		self.update_local_end(key);

		Ok(())
	}

	pub fn update_node_local_requested(
		&mut self,
		id: &tg::Id,
		local: &tg::authorization::tokens::Entry,
		remote: &tg::authorization::tokens::Entry,
	) -> bool {
		let (_, node) = self
			.nodes
			.get_or_insert_with(id.clone(), || Node::for_id(id));
		let node = node.unwrap_database_mut();
		node.local_tokens.inherit(local);
		node.remote_tokens.inherit(remote);
		let inserted = !node.local_requested;
		node.local_requested = true;

		inserted
	}

	pub fn update_database_node_remote(
		&mut self,
		descendants: bool,
		id: &tg::Id,
		selector: tg::Selector<tg::Id>,
		tokens: &tg::authorization::tokens::Entry,
	) -> RemoteAction {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone(), || Node::for_id(id));
		let node = node.unwrap_database_mut();
		node.local_tokens.inherit(tokens);
		let enqueue_descendants = node.remote_descendants.request(descendants, false, false);
		let send = !node.remote_requested && (!node.remote_sent || node.remote_missing);
		if !node.remote_sent || node.remote_missing {
			node.remote_selectors.insert(selector);
		}
		if send {
			node.remote_requested = true;
		}
		if send && node.remote_sent {
			node.remote_pending_children = None;
			node.remote_sent = false;
		}
		if enqueue_descendants || send {
			self.update_remote_end(key);
		}

		RemoteAction {
			descendants: enqueue_descendants,
			send,
		}
	}

	pub fn update_node_remote(
		&mut self,
		descendants: bool,
		id: &tg::Id,
		tokens: &tg::authorization::tokens::Entry,
	) -> RemoteAction {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone(), || Node::for_id(id));
		let node = node.unwrap_database_mut();
		node.local_tokens.inherit(tokens);
		let enqueue_descendants = node.remote_descendants.request(descendants, false, false);
		let send = !node.remote_requested && (!node.remote_sent || node.remote_missing);
		if send {
			node.remote_requested = true;
		}
		if send && node.remote_sent {
			node.remote_pending_children = None;
			node.remote_sent = false;
		}
		if enqueue_descendants || send {
			self.update_remote_end(key);
		}

		RemoteAction {
			descendants: enqueue_descendants,
			send,
		}
	}

	pub fn finish_database_node_remote_found(&mut self, id: &tg::Id) {
		self.nodes
			.get_mut(id)
			.unwrap()
			.unwrap_database_mut()
			.remote_selectors
			.clear();
		self.finish_node_remote_found(id);
	}

	pub fn finish_database_node_remote_missing(
		&mut self,
		id: &tg::Id,
	) -> BTreeSet<tg::Selector<tg::Id>> {
		let selectors = {
			let node = self.nodes.get_mut(id).unwrap().unwrap_database_mut();
			std::mem::take(&mut node.remote_selectors)
		};
		self.finish_node_remote_missing(id);

		selectors
	}

	pub fn finish_node_remote_descendants(&mut self, id: &tg::Id, children: &[tg::Id]) {
		let key = self.nodes.get_key(id).unwrap();

		// Collect the children.
		let mut child_keys = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
		let children = children
			.iter()
			.filter_map(|child| {
				let (child_key, child_node) = self
					.nodes
					.get_or_insert_with(child.clone(), || Node::for_id(child));
				let parent = Parent::Node(key);
				child_node.parents_mut().insert(parent);
				if matches!(child_node, Node::Object(_) | Node::Process(_)) {
					self.queue_local(child_key);
				}
				child_keys.insert(child_key).then_some(child_key)
			})
			.collect::<Vec<_>>();

		// Update the node.
		let remote_pending_children = self.count_remote_pending(&children);
		let node = self
			.nodes
			.get_by_key_mut(key)
			.unwrap()
			.1
			.unwrap_database_mut();
		node.children = Some(children);
		node.remote_descendants.finish(false);
		node.remote_pending_children = Some(remote_pending_children);

		// Update the End state.
		self.update_remote_end(key);
		self.propagate_local();
	}

	pub fn finish_node_remote_found(&mut self, id: &tg::Id) {
		let key = self.nodes.get_key(id).unwrap();
		let node = self
			.nodes
			.get_by_key_mut(key)
			.unwrap()
			.1
			.unwrap_database_mut();
		node.remote_missing = false;
		node.remote_requested = false;
		node.remote_sent = true;
		self.update_remote_end(key);
	}

	pub fn finish_node_remote_missing(&mut self, id: &tg::Id) {
		let key = self.nodes.get_key(id).unwrap();
		let node = self
			.nodes
			.get_by_key_mut(key)
			.unwrap()
			.1
			.unwrap_database_mut();
		node.remote_descendants.finish(false);
		node.remote_missing = true;
		node.remote_pending_children = Some(0);
		node.remote_requested = false;
		node.remote_sent = true;
		self.update_remote_end(key);
	}

	pub fn update_node_tokens(
		&mut self,
		id: &tg::Id,
		local: &tg::authorization::tokens::Entry,
		remote: &tg::authorization::tokens::Entry,
	) {
		let (_, node) = self
			.nodes
			.get_or_insert_with(id.clone(), || Node::for_id(id));
		let node = node.unwrap_database_mut();
		node.local_tokens.inherit(local);
		node.remote_tokens.inherit(remote);
	}

	pub fn update_object_local(&mut self, update: UpdateObjectLocalArg) {
		let UpdateObjectLocalArg {
			data,
			id,
			marked,
			metadata,
			permissions,
			put,
			requested,
			storage,
		} = update;
		let (key, _) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Object(ObjectNode::default()));

		// Collect the children.
		let children = if let Some(data) = data {
			let mut children = BTreeSet::new();
			data.children(&mut children);
			let children: Vec<NodeKey> = children
				.into_iter()
				.map(|child| {
					let (child_key, _) = self
						.nodes
						.get_or_insert_with(child.into(), || Node::Object(ObjectNode::default()));
					let parent = Parent::Object(key);
					self.insert_local_edge(parent, child_key);
					child_key
				})
				.collect();
			Some(children)
		} else {
			None
		};

		let remote_pending_children = children
			.as_ref()
			.map(|children| self.count_remote_pending(children));

		// Update the node.
		let node = self
			.nodes
			.get_by_key_mut(key)
			.unwrap()
			.1
			.unwrap_object_mut();

		let children_set = children.is_some();
		if let Some(children) = children {
			node.remote_children.extend(children.iter().copied());
			node.children = Some(children);
			node.remote_pending_children = remote_pending_children;
		}

		if let Some(storage) = storage {
			node.local_storage.insert(storage);
		}

		if let Some(permissions) = permissions {
			Self::merge_local_permissions(&mut node.local_permissions, permissions);
		}

		if let Some(put) = put {
			node.put = Some(node.put.map_or(put, |existing| existing.max(put)));
		}

		if let Some(metadata) = metadata {
			match &mut node.metadata {
				Some(existing) => existing.merge(&metadata),
				None => node.metadata = Some(metadata),
			}
		}

		if let Some(marked) = marked {
			node.marked = marked;
			if marked {
				Self::merge_local_permissions(
					&mut node.local_permissions,
					tg::authorization::permission::Set::Object(
						tg::authorization::permission::object::Set::NODE,
					),
				);
			}
		}

		if let Some(requested) = requested {
			node.requested = Some(requested);
		}

		// Settle the consequences of the new facts and edges.
		if children_set {
			let subjects = self.nodes.get_by_key(key).map_or_default(|(_, node)| {
				node.unwrap_object_ref()
					.subject_permissions
					.keys()
					.cloned()
					.collect::<Vec<_>>()
			});
			for subject in subjects {
				self.propagate_subject_permissions(key, &subject);
			}
		}
		self.queue_local(key);
		self.propagate_local();

		// Update the remote End state.
		self.update_remote_end(key);
	}

	#[must_use]
	pub fn checkout_blob_contained(&self, id: &tg::blob::Id) -> bool {
		self.checkout_contained_blobs.contains(id)
	}

	pub fn update_checkout_object(
		&mut self,
		id: &tg::object::Id,
		data: &tg::object::Data,
	) -> tg::Result<()> {
		if !self.checkout_pointers {
			return Ok(());
		}
		match data {
			tg::object::Data::Blob(tg::blob::Data::Branch(branch)) => {
				self.checkout_contained_blobs
					.extend(branch.children.iter().map(|child| child.blob.clone()));
			},
			tg::object::Data::File(tg::file::Data::Node(file)) => {
				let Some(contents) = &file.contents else {
					return Ok(());
				};
				let Ok(id) = tg::file::Id::try_from(id.clone()) else {
					return Ok(());
				};
				let dependencies = Self::checkout_file_dependencies(file, None);
				self.insert_checkout_file(contents.clone(), dependencies, id, file.executable);
			},
			tg::object::Data::Graph(graph) => {
				let Ok(graph_id) = tg::graph::Id::try_from(id.clone()) else {
					return Ok(());
				};

				// Get the root graph and the offset of this graph's first node within it, recording a graph with no parent branch as a root.
				let (root, offset) =
					if let Some((root, offset)) = self.checkout_graph_offsets.get(&graph_id) {
						(root.clone(), *offset)
					} else {
						self.checkout_graph_roots.insert(graph_id.clone());
						(graph_id, 0)
					};

				match graph {
					// Record the root and offset of each child of a branch, which must not have been received before the branch.
					tg::graph::Data::Branch(branch) => {
						let mut child_offset = offset;
						for child in &branch.children {
							if self.checkout_graph_roots.contains(&child.graph) {
								return Err(tg::error!(
									branch = %id,
									child = %child.graph,
									"received a child of a graph branch before the branch"
								));
							}
							self.checkout_graph_offsets
								.insert(child.graph.clone(), (root.clone(), child_offset));
							child_offset += child.count.to_usize().unwrap();
						}
					},

					// Insert a checkout file for each file node of a leaf.
					tg::graph::Data::Leaf(leaf) => {
						for (local, node) in leaf.nodes.iter().enumerate() {
							let tg::graph::data::Node::File(file) = node else {
								continue;
							};
							let Some(contents) = &file.contents else {
								continue;
							};
							let pointer = tg::graph::data::Pointer {
								graph: root.clone(),
								index: offset + local,
								kind: tg::artifact::Kind::File,
							};
							let data = tg::file::Data::Pointer(pointer);
							let Ok(bytes) = data.serialize() else {
								continue;
							};
							let id = tg::file::Id::new(&bytes);
							let dependencies =
								Self::checkout_file_dependencies(file, Some((&root, leaf, offset)));
							self.insert_checkout_file(
								contents.clone(),
								dependencies,
								id,
								file.executable,
							);
						}
					},
				}
			},
			_ => {},
		}

		Ok(())
	}

	fn checkout_file_dependencies(
		file: &tg::graph::data::File,
		graph: Option<(&tg::graph::Id, &tg::graph::data::Leaf, usize)>,
	) -> Vec<tg::Id> {
		file.dependencies
			.values()
			.flatten()
			.filter_map(|dependency| dependency.node.as_ref())
			.filter_map(|edge| {
				let edge = match (graph, edge) {
					(Some((root, leaf, offset)), tg::graph::data::Edge::Index(index)) => {
						let node = leaf.nodes.get(index.checked_sub(offset)?)?;
						let pointer = tg::graph::data::Pointer {
							graph: root.clone(),
							index: *index,
							kind: node.kind(),
						};
						tg::graph::data::Edge::Pointer(pointer)
					},
					_ => edge.clone(),
				};
				match edge {
					tg::graph::data::Edge::Index(_) => None,
					tg::graph::data::Edge::Object(id) => {
						tg::artifact::Id::try_from(id.clone()).ok().map(Into::into)
					},
					tg::graph::data::Edge::Pointer(pointer) => {
						let pointer = pointer.clone();
						let kind = pointer.kind;
						let bytes = match kind {
							tg::artifact::Kind::Directory => {
								tg::directory::Data::Pointer(pointer).serialize().ok()?
							},
							tg::artifact::Kind::File => {
								tg::file::Data::Pointer(pointer).serialize().ok()?
							},
							tg::artifact::Kind::Symlink => {
								tg::symlink::Data::Pointer(pointer).serialize().ok()?
							},
						};
						Some(tg::Id::from(tg::artifact::Id::new(kind, &bytes)))
					},
				}
			})
			.collect()
	}

	fn insert_checkout_file(
		&mut self,
		contents: tg::blob::Id,
		dependencies: Vec<tg::Id>,
		id: tg::file::Id,
		executable: bool,
	) {
		let files = self.checkout_files.entry(contents).or_default();
		let file = CheckoutFile {
			dependencies,
			executable,
			id,
		};
		if !files.contains(&file) {
			files.push(file);
		}
	}

	pub fn update_process_local(&mut self, update: UpdateProcessLocalArg) {
		let UpdateProcessLocalArg {
			data,
			id,
			marked,
			metadata,
			permissions,
			requested,
			storage,
		} = update;
		let (key, _) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Process(ProcessNode::default()));

		// Collect the children.
		let children = if let Some(data) = data {
			data.children.as_ref().map(|children| {
				let mut child_keys = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
				children
					.iter()
					.filter_map(|child| {
						let child = child.process.node.clone();
						let (child_key, _) = self.nodes.get_or_insert_with(child.into(), || {
							Node::Process(ProcessNode::default())
						});
						let parent = Parent::Process(key);
						self.insert_local_edge(parent, child_key);
						child_keys.insert(child_key).then_some(child_key)
					})
					.collect::<Vec<_>>()
			})
		} else {
			None
		};

		// Collect the objects.
		let objects = if let Some(data) = data {
			let mut objects: Vec<(NodeKey, tangram_index::process::object::Kind)> = Vec::new();

			let command_objects = data
				.command
				.objects()
				.into_iter()
				.map(|command| command.node)
				.collect::<BTreeSet<_>>();
			let mut error_objects = BTreeSet::new();
			if let Some(error) = &data.error {
				match &error.node {
					tg::Either::Left(error) => error.children(&mut error_objects),
					tg::Either::Right(error) => {
						error_objects.insert(error.clone().into());
					},
				}
			}
			let log_objects = data
				.log
				.iter()
				.map(|log| tg::object::Id::from(log.node.clone()))
				.collect::<BTreeSet<_>>();
			let mut output_objects = BTreeSet::new();
			if let Some(output) = &data.output {
				output.node.children(&mut output_objects);
			}

			for (kind, ids) in [
				(
					tangram_index::process::object::Kind::Command,
					command_objects,
				),
				(tangram_index::process::object::Kind::Error, error_objects),
				(tangram_index::process::object::Kind::Log, log_objects),
				(tangram_index::process::object::Kind::Output, output_objects),
			] {
				for id in ids {
					let (object_key, _) = self
						.nodes
						.get_or_insert_with(id.into(), || Node::Object(ObjectNode::default()));
					let parent = Parent::ProcessObject {
						key,
						kind: Self::process_object_remote_kind(kind),
					};
					self.insert_local_edge(parent, object_key);
					objects.push((object_key, kind));
				}
			}

			Some(objects)
		} else {
			None
		};

		let remote_pending_children = children
			.as_ref()
			.map(|children| self.count_remote_pending(children));
		let remote_pending_objects = objects
			.as_ref()
			.map(|objects| self.count_process_remote_pending(objects));

		// Update the node.
		let children_or_objects_set = children.is_some() || objects.is_some();
		let mut inserted_remote_children = Vec::new();
		{
			let node = self
				.nodes
				.get_by_key_mut(key)
				.unwrap()
				.1
				.unwrap_process_mut();

			if let Some(children) = children {
				for &child in &children {
					if node.remote_children.insert(child) {
						inserted_remote_children.push(child);
					}
				}
				node.children = Some(children);
				node.remote_pending_children = remote_pending_children;
			}

			if let Some(data) = data {
				let mut data = data.clone();
				if data.children.is_none() {
					data.children = node.data.as_ref().and_then(|data| data.children.clone());
				}
				node.data = Some(data);
			}

			if let Some(storage) = storage {
				node.local_storage.insert(storage);
			}

			if let Some(permissions) = permissions {
				Self::merge_local_permissions(&mut node.local_permissions, permissions);
			}

			if let Some(metadata) = metadata {
				match &mut node.metadata {
					Some(existing) => existing.merge(&metadata),
					None => node.metadata = Some(metadata),
				}
			}

			if let Some(objects) = objects {
				node.remote_objects.extend(
					objects
						.iter()
						.map(|(key, kind)| (*key, Self::process_object_remote_kind(*kind))),
				);
				node.objects = Some(objects);
				let (
					command_object_count,
					error_object_count,
					log_object_count,
					output_object_count,
				) = remote_pending_objects.unwrap();
				node.remote_pending_command_objects = command_object_count;
				node.remote_pending_error_objects = error_object_count;
				node.remote_pending_log_objects = log_object_count;
				node.remote_pending_output_objects = output_object_count;
			}

			if let Some(marked) = marked {
				node.marked = marked;
			}

			if let Some(requested) = requested {
				node.requested = Some(requested);
			}
		}

		// Settle the consequences of the new facts and edges.
		if children_or_objects_set {
			let subjects = self.nodes.get_by_key(key).map_or_default(|(_, node)| {
				node.unwrap_process_ref()
					.subject_permissions
					.keys()
					.cloned()
					.collect::<Vec<_>>()
			});
			for subject in subjects {
				self.propagate_process_subject_permissions(key, &subject);
			}
		}
		self.queue_local(key);
		self.propagate_local();

		// Propagate the remote availability and update the End state.
		let mut end_keys = self.inherit_process_remote_availability(key, &inserted_remote_children);
		let availability_keys = std::iter::once(key)
			.chain(end_keys.iter().copied())
			.collect::<Vec<_>>();
		end_keys.extend(self.propagate_process_remote_availability(availability_keys));
		end_keys.push(key);
		self.update_remote_ends(end_keys);
	}

	#[must_use]
	pub fn contains_node(&self, id: &tg::Id) -> bool {
		self.nodes.contains_key(id)
	}

	#[must_use]
	pub fn has_local_node_for_service(&self, id: &tg::Id) -> bool {
		if self.local_roots.contains(id) {
			return true;
		}
		match self.nodes.get(id) {
			Some(Node::Object(node)) => {
				!node.parents.is_empty()
					|| node.requested.is_some()
					|| node.marked
					|| node.children.is_some()
					|| !node.local_storage.is_empty()
					|| !node.subject_permissions.is_empty()
					|| node
						.local_permissions
						.is_some_and(|permissions| !permissions.is_empty())
			},
			Some(Node::Process(node)) => {
				!node.parents.is_empty()
					|| node.requested.is_some()
					|| node.marked
					|| node.data.is_some()
					|| !node.local_storage.is_empty()
					|| !node.subject_permissions.is_empty()
					|| node
						.local_permissions
						.is_some_and(|permissions| !permissions.is_empty())
			},
			Some(
				Node::Group(node)
				| Node::Organization(node)
				| Node::Sandbox(node)
				| Node::Secret(node)
				| Node::Tag(node)
				| Node::User(node),
			) => node.local_requested || node.local_message.is_some(),
			None => false,
		}
	}

	#[must_use]
	pub fn node_local_received(&self, id: &tg::Id) -> bool {
		match self.nodes.get(id) {
			Some(Node::Object(node)) => {
				node.marked
					|| node.children.is_some()
					|| node.local_end
					|| node.local_storage.contains(tg::object::storage::Set::NODE)
			},
			Some(Node::Process(node)) => {
				node.marked
					|| node.data.is_some()
					|| node.local_end
					|| node.local_storage.contains(tg::process::storage::Set::NODE)
			},
			Some(
				Node::Group(node)
				| Node::Organization(node)
				| Node::Sandbox(node)
				| Node::Secret(node)
				| Node::Tag(node)
				| Node::User(node),
			) => node.local_message.is_some(),
			None => false,
		}
	}

	#[must_use]
	pub fn object_remote_missing(&self, id: &tg::object::Id) -> bool {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.is_some_and(|node| node.unwrap_object_ref().remote_missing)
	}

	#[must_use]
	pub fn process_remote_missing(&self, id: &tg::process::Id) -> bool {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.is_some_and(|node| node.unwrap_process_ref().remote_missing)
	}

	#[must_use]
	pub fn object_remote_sent(&self, id: &tg::object::Id) -> bool {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.is_some_and(|node| node.unwrap_object_ref().remote_sent)
	}

	#[must_use]
	pub fn process_remote_sent(&self, id: &tg::process::Id) -> bool {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.is_some_and(|node| node.unwrap_process_ref().remote_sent)
	}

	pub fn update_object_remote(
		&mut self,
		descendants: bool,
		id: &tg::object::Id,
		parent: Option<tg::Id>,
		kind: Option<ObjectKind>,
		availability: Option<&tg::object::Availability>,
	) -> (RemoteAction, Option<tg::object::Availability>) {
		self.update_object_remote_with_priority(
			descendants,
			false,
			id,
			parent,
			kind,
			availability,
			tg::sync::Priority::Normal,
		)
	}

	#[allow(clippy::too_many_arguments)]
	pub fn update_object_remote_with_priority(
		&mut self,
		descendants: bool,
		eager: bool,
		id: &tg::object::Id,
		parent: Option<tg::Id>,
		kind: Option<ObjectKind>,
		availability: Option<&tg::object::Availability>,
		priority: tg::sync::Priority,
	) -> (RemoteAction, Option<tg::object::Availability>) {
		// Get or create the node.
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Object(ObjectNode::default()));
		let node = node.unwrap_object_mut();

		// Update the remote state.
		let action = if availability.is_none() {
			let complete = node
				.remote_availability
				.as_ref()
				.is_some_and(|availability| availability.subtree);
			let enqueue_descendants = node
				.remote_descendants
				.request(descendants, eager, complete);
			let send = !complete
				&& !node.remote_missing
				&& !node.remote_sent
				&& (!node.remote_requested || priority.is_high());
			if send {
				node.remote_requested = true;
			}
			RemoteAction {
				descendants: enqueue_descendants,
				send,
			}
		} else {
			RemoteAction::default()
		};
		if !action.descendants && !action.send && parent.is_none() && availability.is_none() {
			let availability = node.remote_availability.clone();
			self.queue_local(key);
			self.propagate_local();
			return (action, availability);
		}

		if let Some(availability) = availability {
			let node = self
				.nodes
				.get_by_key_mut(key)
				.unwrap()
				.1
				.unwrap_object_mut();
			node.remote_availability = Some(availability.clone());
		}

		// Add the parent edge.
		let parent_key = if let Some(parent) = parent {
			let remote_end = self.nodes.get_by_key(key).unwrap().1.remote_end();
			let (parent_key, _, parent_node) = self.nodes.get_full_mut(&parent).unwrap();
			let parent = if parent.kind() == tg::id::Kind::Process {
				Parent::ProcessObject {
					key: parent_key,
					kind: kind.unwrap(),
				}
			} else {
				Parent::Object(parent_key)
			};

			let dependency_inserted = match parent_node {
				Node::Group(_)
				| Node::Organization(_)
				| Node::Sandbox(_)
				| Node::Secret(_)
				| Node::Tag(_)
				| Node::User(_) => false,
				Node::Object(node) => {
					let remote_child_inserted = node.remote_children.insert(key);
					if remote_child_inserted && let Some(children) = node.children.as_mut() {
						children.push(key);
						if !remote_end {
							*node.remote_pending_children.as_mut().unwrap() += 1;
						}
						true
					} else {
						false
					}
				},
				Node::Process(node) => {
					let Parent::ProcessObject { kind, .. } = parent else {
						unreachable!();
					};
					let remote_object_inserted = node.remote_objects.insert((key, kind));
					let dependency_inserted =
						if remote_object_inserted && let Some(objects) = node.objects.as_mut() {
							let kind = Self::process_object_kind(kind);
							objects.push((key, kind));
							true
						} else {
							false
						};
					if dependency_inserted && !remote_end {
						match parent {
							Parent::ProcessObject {
								kind: ObjectKind::Command,
								..
							} => node.remote_pending_command_objects += 1,
							Parent::ProcessObject {
								kind: ObjectKind::Error,
								..
							} => node.remote_pending_error_objects += 1,
							Parent::ProcessObject {
								kind: ObjectKind::Log,
								..
							} => node.remote_pending_log_objects += 1,
							Parent::ProcessObject {
								kind: ObjectKind::Output,
								..
							} => node.remote_pending_output_objects += 1,
							Parent::Node(_) | Parent::Object(_) | Parent::Process(_) => {
								unreachable!()
							},
						}
					}
					dependency_inserted
				},
			};

			self.insert_local_edge(parent, key);

			dependency_inserted.then_some(parent_key)
		} else {
			None
		};

		self.propagate_local();

		// Update the End state.
		let mut end_keys = vec![key];
		end_keys.extend(parent_key);
		self.update_remote_ends(end_keys);

		// Get the remote availability.
		let remote_availability = self
			.nodes
			.get_by_key(key)
			.unwrap()
			.1
			.unwrap_object_ref()
			.remote_availability
			.clone();

		(action, remote_availability)
	}

	pub fn finish_object_remote_descendants(&mut self, id: &tg::object::Id, eager: bool) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Object(ObjectNode::default()));
		let node = node.unwrap_object_mut();
		node.remote_descendants.finish(eager);
		node.remote_pending_children.get_or_insert(0);
		self.update_remote_end(key);
		self.queue_local(key);
		self.propagate_local();
	}

	pub fn update_object_remote_missing(&mut self, id: &tg::object::Id) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Object(ObjectNode::default()));
		let node = node.unwrap_object_mut();
		node.remote_descendants.finish(false);
		node.remote_missing = true;
		node.remote_requested = false;
		self.update_remote_end(key);
		self.queue_local(key);
		self.propagate_local();
	}

	pub fn update_object_remote_sent(&mut self, id: &tg::object::Id) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Object(ObjectNode::default()));
		let node = node.unwrap_object_mut();
		node.remote_missing = false;
		node.remote_requested = false;
		node.remote_sent = true;
		self.update_remote_end(key);
		self.queue_local(key);
		self.propagate_local();
	}

	pub fn update_process_remote(
		&mut self,
		descendants: bool,
		id: &tg::process::Id,
		parent: Option<tg::Id>,
		availability: Option<&tg::process::Availability>,
	) -> (RemoteAction, Option<tg::process::Availability>) {
		self.update_process_remote_with_priority(
			descendants,
			false,
			id,
			parent,
			availability,
			tg::sync::Priority::Normal,
		)
	}

	pub fn update_process_remote_with_priority(
		&mut self,
		descendants: bool,
		eager: bool,
		id: &tg::process::Id,
		parent: Option<tg::Id>,
		availability: Option<&tg::process::Availability>,
		priority: tg::sync::Priority,
	) -> (RemoteAction, Option<tg::process::Availability>) {
		let available = self
			.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(|node| node.unwrap_process_ref().remote_availability.as_ref())
			.is_some_and(|availability| self.process_available(availability));

		// Get or create the node.
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Process(ProcessNode::default()));
		let node = node.unwrap_process_mut();

		// Update the remote state.
		let action = if availability.is_none() {
			let enqueue_descendants =
				node.remote_descendants
					.request(descendants, eager, available);
			let send = !available
				&& !node.remote_missing
				&& !node.remote_sent
				&& (!node.remote_requested || priority.is_high());
			if send {
				node.remote_requested = true;
			}
			RemoteAction {
				descendants: enqueue_descendants,
				send,
			}
		} else {
			RemoteAction::default()
		};
		if !action.descendants && !action.send && parent.is_none() && availability.is_none() {
			let availability = node.remote_availability.clone();
			self.queue_local(key);
			self.propagate_local();
			return (action, availability);
		}

		if let Some(availability) = availability {
			let mut availability = availability.clone();
			Self::normalize_process_remote_availability(&mut availability);
			let node = self
				.nodes
				.get_by_key_mut(key)
				.unwrap()
				.1
				.unwrap_process_mut();
			let availability =
				Self::merge_process_availability(node.remote_availability.as_ref(), availability);
			node.remote_availability = Some(availability);
		}

		// Add the parent edge.
		let parent = if let Some(parent) = parent {
			let parent_key = self.nodes.get_key(&parent).unwrap();
			let (dependency_inserted, remote_child_inserted) =
				self.insert_process_remote_child(parent_key, key);
			let parent = Parent::Process(parent_key);
			self.insert_local_edge(parent, key);

			Some((dependency_inserted, parent_key, remote_child_inserted))
		} else {
			None
		};

		self.propagate_local();

		// Propagate the remote availability and update the End state.
		let mut end_keys = Vec::new();
		let mut availability_keys = vec![key];
		if let Some((dependency_inserted, parent_key, remote_child_inserted)) = parent {
			if dependency_inserted {
				end_keys.push(parent_key);
			}
			if remote_child_inserted {
				let inherited = self.inherit_process_remote_availability(parent_key, &[key]);
				availability_keys.extend(inherited.iter().copied());
				end_keys.extend(inherited);
			}
		}
		end_keys.push(key);
		end_keys.extend(self.propagate_process_remote_availability(availability_keys));
		self.update_remote_ends(end_keys);

		// Get the remote availability.
		let availability = self
			.nodes
			.get_by_key(key)
			.unwrap()
			.1
			.unwrap_process_ref()
			.remote_availability
			.clone();

		(action, availability)
	}

	pub fn finish_process_remote_descendants(&mut self, id: &tg::process::Id, eager: bool) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Process(ProcessNode::default()));
		let node = node.unwrap_process_mut();
		node.remote_descendants.finish(eager);
		self.update_remote_end(key);
		self.queue_local(key);
		self.propagate_local();
	}

	pub fn update_process_remote_missing(&mut self, id: &tg::process::Id) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Process(ProcessNode::default()));
		let node = node.unwrap_process_mut();
		node.remote_descendants.finish(false);
		node.remote_missing = true;
		node.remote_requested = false;
		self.update_remote_end(key);
		self.queue_local(key);
		self.propagate_local();
	}

	pub fn update_process_remote_sent(&mut self, id: &tg::process::Id) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Process(ProcessNode::default()));
		let node = node.unwrap_process_mut();
		node.remote_missing = false;
		node.remote_requested = false;
		node.remote_sent = true;
		node.remote_availability.get_or_insert_default();
		self.update_remote_end(key);
		self.queue_local(key);
		self.propagate_local();
	}

	#[must_use]
	pub fn get_process_local_storage(
		&self,
		id: &tg::process::Id,
	) -> Option<tg::process::storage::Set> {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.map(|node| node.unwrap_process_ref().local_storage)
	}

	#[must_use]
	pub fn get_process_local_availability(
		&self,
		id: &tg::process::Id,
	) -> tg::process::Availability {
		self.nodes
			.get_key(&tg::Id::from(id.clone()))
			.map_or_default(|key| self.process_local_availability(key))
	}

	#[must_use]
	pub fn get_object_local_availability(&self, id: &tg::object::Id) -> tg::object::Availability {
		tg::object::Availability {
			subtree: self
				.nodes
				.get_key(&tg::Id::from(id.clone()))
				.is_some_and(|key| self.object_local_available(key)),
		}
	}

	#[must_use]
	pub fn get_object_local_metadata(&self, id: &tg::object::Id) -> Option<tg::object::Metadata> {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(|node| node.unwrap_object_ref().metadata.clone())
	}

	#[must_use]
	pub fn get_object_local_authorization(
		&self,
		id: &tg::object::Id,
		required: tg::authorization::permission::Set,
	) -> Authorization {
		let Some(key) = self.nodes.get_key(&tg::Id::from(id.clone())) else {
			let permissions = tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::empty(),
			);
			return Authorization {
				permissions,
				tokens: tg::authorization::tokens::Entry::default(),
			};
		};
		self.get_local_authorization(key, required)
	}

	#[must_use]
	pub fn get_process_local_authorization(
		&self,
		id: &tg::process::Id,
		required: tg::authorization::permission::Set,
	) -> Authorization {
		let Some(key) = self.nodes.get_key(&tg::Id::from(id.clone())) else {
			let permissions = tg::authorization::permission::Set::Process(
				tg::authorization::permission::process::Set::empty(),
			);
			return Authorization {
				permissions,
				tokens: tg::authorization::tokens::Entry::default(),
			};
		};
		self.get_local_authorization(key, required)
	}

	pub fn set_changed(&mut self, changed: tokio::sync::mpsc::WeakUnboundedSender<Vec<tg::Id>>) {
		self.changed = Some(changed);
	}

	/// Return whether `root`'s entire object subgraph is explicitly known in this graph for targets of `target_kind`, so a non-descendant can never become a descendant later on this sync.
	#[must_use]
	pub fn is_object_subtree_closed(&self, root: &tg::Id, target_kind: tg::id::Kind) -> bool {
		if !root.kind().is_object() {
			return false;
		}
		let Some(root_key) = self.nodes.get_key(root) else {
			return false;
		};
		let mut visited = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
		let mut stack = vec![root_key];
		while let Some(key) = stack.pop() {
			if !visited.insert(key) {
				continue;
			}
			let Some((id, Node::Object(node))) = self.nodes.get_by_key(key) else {
				return false;
			};
			// A blob can only reference other blobs, so an unexpanded blob cannot contain a non-blob descendant.
			if id.kind() == tg::id::Kind::Blob && target_kind != tg::id::Kind::Blob {
				continue;
			}
			let Some(children) = &node.children else {
				return false;
			};
			stack.extend(children.iter().copied());
		}
		true
	}

	/// Return whether `node` is reachable from `root` through edges authorized by `root_permissions` and proven in this graph.
	#[must_use]
	pub fn is_descendant(
		&self,
		root: &tg::Id,
		node: &tg::Id,
		root_permissions: Option<tg::authorization::permission::Set>,
	) -> bool {
		self.is_descendant_with_scope(root, node, root_permissions, ProofScope::Local)
	}

	fn is_descendant_with_scope(
		&self,
		root: &tg::Id,
		node: &tg::Id,
		root_permissions: Option<tg::authorization::permission::Set>,
		scope: ProofScope<'_>,
	) -> bool {
		let Some(root_key) = self.nodes.get_key(root) else {
			return false;
		};
		if !self.node_key_has_proof(root_key, scope) {
			return false;
		}
		if root == node {
			return true;
		}
		let Some(node_key) = self.nodes.get_key(node) else {
			return false;
		};
		match (root.kind().is_object(), node.kind().is_object()) {
			(true, true) => {
				if let Some(root_permissions) = root_permissions {
					let subtree = tg::authorization::permission::Set::Object(
						tg::authorization::permission::object::Set::SUBTREE,
					);
					if !root_permissions.contains(subtree) {
						return false;
					}
				}
				self.is_object_descendant(root_key, node_key, scope)
			},
			(false, false)
				if root.kind() == tg::id::Kind::Process && node.kind() == tg::id::Kind::Process =>
			{
				if let Some(root_permissions) = root_permissions {
					let tg::authorization::permission::Set::Process(permissions) = root_permissions
					else {
						return false;
					};
					let has_subtree = permissions.iter().any(|permission| {
						matches!(
							permission,
							tg::authorization::permission::process::Permission::Subtree
								| tg::authorization::permission::process::Permission::SubtreeCommandObjects
								| tg::authorization::permission::process::Permission::SubtreeErrorObjects
								| tg::authorization::permission::process::Permission::SubtreeLogObjects
								| tg::authorization::permission::process::Permission::SubtreeOutputObjects
						)
					});
					if !has_subtree {
						return false;
					}
				}
				self.is_process_descendant(root_key, node_key, scope)
			},
			(false, true) if root.kind() == tg::id::Kind::Process => {
				let process_permissions = match root_permissions {
					Some(tg::authorization::permission::Set::Process(permissions)) => {
						Some(permissions)
					},
					Some(_) => return false,
					None => None,
				};
				self.is_process_object_descendant(root_key, node_key, process_permissions, scope)
			},
			_ => false,
		}
	}

	fn node_key_has_proof(&self, key: NodeKey, scope: ProofScope<'_>) -> bool {
		let Some((_, node)) = self.nodes.get_by_key(key) else {
			return false;
		};
		match (node, scope) {
			(Node::Object(node), ProofScope::Local) => {
				node.marked
					|| node
						.local_permissions
						.is_some_and(|permissions| !permissions.is_empty())
			},
			(Node::Process(node), ProofScope::Local) => {
				node.marked
					|| node
						.local_permissions
						.is_some_and(|permissions| !permissions.is_empty())
			},
			(Node::Object(node), ProofScope::Subject(Some(subject))) => node
				.subject_permissions
				.get(subject)
				.is_some_and(|permissions| !permissions.is_empty()),
			(Node::Object(node), ProofScope::Subject(None)) => {
				node.local_storage.contains(tg::object::storage::Set::NODE)
			},
			(Node::Process(node), ProofScope::Subject(Some(subject))) => node
				.subject_permissions
				.get(subject)
				.is_some_and(|permissions| !permissions.is_empty()),
			(Node::Process(node), ProofScope::Subject(None)) => {
				node.local_storage.contains(tg::process::storage::Set::NODE)
			},
			_ => false,
		}
	}

	fn is_object_descendant(
		&self,
		root_key: NodeKey,
		node_key: NodeKey,
		scope: ProofScope<'_>,
	) -> bool {
		let mut visited = HashSet::new();
		let mut stack = vec![node_key];
		while let Some(key) = stack.pop() {
			if !visited.insert(key) {
				continue;
			}
			if key == root_key {
				return true;
			}
			let Some((_, node)) = self.nodes.get_by_key(key) else {
				continue;
			};
			for parent in node.parents() {
				if let Parent::Object(parent_key) = parent
					&& self.node_key_has_proof(*parent_key, scope)
				{
					stack.push(*parent_key);
				}
			}
		}
		false
	}

	fn is_process_descendant(
		&self,
		root_key: NodeKey,
		node_key: NodeKey,
		scope: ProofScope<'_>,
	) -> bool {
		let mut visited = HashSet::new();
		let mut stack = vec![node_key];
		while let Some(key) = stack.pop() {
			if !visited.insert(key) {
				continue;
			}
			if key == root_key {
				return true;
			}
			let Some((_, node)) = self.nodes.get_by_key(key) else {
				continue;
			};
			for parent in node.parents() {
				if let Parent::Process(parent_key) = parent
					&& self.node_key_has_proof(*parent_key, scope)
				{
					stack.push(*parent_key);
				}
			}
		}
		false
	}

	fn is_process_object_descendant(
		&self,
		root_key: NodeKey,
		node_key: NodeKey,
		root_permissions: Option<tg::authorization::permission::process::Set>,
		scope: ProofScope<'_>,
	) -> bool {
		let mut visited = HashSet::new();
		let mut stack = vec![node_key];
		while let Some(key) = stack.pop() {
			if !visited.insert(key) {
				continue;
			}
			let Some((_, node)) = self.nodes.get_by_key(key) else {
				continue;
			};
			for parent in node.parents() {
				match parent {
					Parent::Object(parent_key) => {
						if self.node_key_has_proof(*parent_key, scope) {
							stack.push(*parent_key);
						}
					},
					Parent::ProcessObject {
						key: process_key,
						kind,
					} => {
						if !self.node_key_has_proof(*process_key, scope) {
							continue;
						}
						let (node_flag, subtree_flag) = match kind {
							ObjectKind::Command => (
								tg::authorization::permission::process::Set::NODE_COMMAND_OBJECTS,
								tg::authorization::permission::process::Set::SUBTREE_COMMAND_OBJECTS,
							),
							ObjectKind::Error => (
								tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS,
								tg::authorization::permission::process::Set::SUBTREE_ERROR_OBJECTS,
							),
							ObjectKind::Log => (
								tg::authorization::permission::process::Set::NODE_LOG_OBJECTS,
								tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS,
							),
							ObjectKind::Output => (
								tg::authorization::permission::process::Set::NODE_OUTPUT_OBJECTS,
								tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS,
							),
						};
						if *process_key == root_key {
							let allowed = root_permissions.is_none_or(|permissions| {
								permissions.contains(node_flag)
									|| permissions.contains(subtree_flag)
							});
							if allowed {
								return true;
							}
						} else {
							let allowed = root_permissions
								.is_none_or(|permissions| permissions.contains(subtree_flag));
							if allowed && self.is_process_descendant(root_key, *process_key, scope)
							{
								return true;
							}
						}
					},
					Parent::Node(_) | Parent::Process(_) => {},
				}
			}
		}
		false
	}

	pub fn try_verify_node_local_service_output_for_principal(
		&self,
		arg: &tg::sync::service::VerifyArg,
	) -> tg::Result<Option<tg::sync::service::Output>> {
		use tg::sync::service::{ObjectOutput, Output, ProcessOutput};
		arg.validate()?;
		let Some(principal) = &arg.principal else {
			return Ok(None);
		};
		let subject = Self::principal_subject(principal);
		if let Some(root) = &arg.root
			&& !self.is_descendant_with_scope(
				root,
				&arg.node,
				arg.root_permissions,
				ProofScope::Subject(subject.as_ref()),
			) {
			return Ok(None);
		}
		let Some(node) = self.nodes.get(&arg.node) else {
			return Ok(None);
		};
		let output = match node {
			Node::Object(node) => {
				let (permissions, storage) = if let Some(subject) = &subject {
					let permissions = node
						.subject_permissions
						.get(subject)
						.copied()
						.unwrap_or_else(tg::authorization::permission::object::Set::empty);
					if permissions.is_empty() {
						return Ok(None);
					}
					let mut storage = tg::object::storage::Set::empty();
					if node.local_storage.contains(tg::object::storage::Set::NODE) {
						storage.insert(tg::object::storage::Set::NODE);
					}
					if permissions.contains(tg::authorization::permission::object::Set::SUBTREE)
						&& node
							.local_storage
							.contains(tg::object::storage::Set::SUBTREE)
					{
						storage.insert(tg::object::storage::Set::SUBTREE);
					}
					(permissions, storage)
				} else {
					let mut permissions = tg::authorization::permission::object::Set::empty();
					if node.local_storage.contains(tg::object::storage::Set::NODE) {
						permissions.insert(tg::authorization::permission::object::Set::NODE);
					}
					if node
						.local_storage
						.contains(tg::object::storage::Set::SUBTREE)
					{
						permissions.insert(tg::authorization::permission::object::Set::NODE);
						permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
					}
					(permissions, node.local_storage)
				};
				Output::Object(ObjectOutput {
					permissions,
					storage,
					tokens: Vec::new(),
				})
			},
			Node::Process(node) => {
				let (permissions, storage) = if let Some(subject) = &subject {
					let permissions = node
						.subject_permissions
						.get(subject)
						.copied()
						.unwrap_or_else(tg::authorization::permission::process::Set::empty);
					if permissions.is_empty() {
						return Ok(None);
					}
					let storage =
						Self::mask_process_storage_by_permissions(node.local_storage, permissions);
					(permissions, storage)
				} else {
					let permissions = Self::process_permissions_set_for_storage(node.local_storage);
					(permissions, node.local_storage)
				};
				Output::Process(ProcessOutput {
					permissions,
					storage,
					tokens: Vec::new(),
				})
			},
			_ => return Ok(None),
		};
		Ok(output.satisfies(arg).then_some(output))
	}

	fn mask_process_storage_by_permissions(
		storage: tg::process::storage::Set,
		permissions: tg::authorization::permission::process::Set,
	) -> tg::process::storage::Set {
		use {
			tg::authorization::permission::process::Set as PermissionSet,
			tg::process::storage::Set as StorageSet,
		};
		let mut masked = StorageSet::empty();
		for (storage_flag, permission_flag) in [
			(StorageSet::NODE, PermissionSet::NODE),
			(
				StorageSet::NODE_COMMAND_OBJECTS,
				PermissionSet::NODE_COMMAND_OBJECTS,
			),
			(
				StorageSet::NODE_ERROR_OBJECTS,
				PermissionSet::NODE_ERROR_OBJECTS,
			),
			(
				StorageSet::NODE_LOG_OBJECTS,
				PermissionSet::NODE_LOG_OBJECTS,
			),
			(
				StorageSet::NODE_OUTPUT_OBJECTS,
				PermissionSet::NODE_OUTPUT_OBJECTS,
			),
			(StorageSet::SUBTREE, PermissionSet::SUBTREE),
			(
				StorageSet::SUBTREE_COMMAND_OBJECTS,
				PermissionSet::SUBTREE_COMMAND_OBJECTS,
			),
			(
				StorageSet::SUBTREE_ERROR_OBJECTS,
				PermissionSet::SUBTREE_ERROR_OBJECTS,
			),
			(
				StorageSet::SUBTREE_LOG_OBJECTS,
				PermissionSet::SUBTREE_LOG_OBJECTS,
			),
			(
				StorageSet::SUBTREE_OUTPUT_OBJECTS,
				PermissionSet::SUBTREE_OUTPUT_OBJECTS,
			),
		] {
			if storage.contains(storage_flag) && permissions.contains(permission_flag) {
				masked.insert(storage_flag);
			}
		}
		masked
	}

	#[must_use]
	pub fn process_permissions_set_for_storage(
		storage: tg::process::storage::Set,
	) -> tg::authorization::permission::process::Set {
		use {
			tg::authorization::permission::process::Set as PermissionSet,
			tg::process::storage::Set as StorageSet,
		};
		let mut permissions = PermissionSet::empty();
		for (storage_flag, permission_flag) in [
			(StorageSet::NODE, PermissionSet::NODE),
			(
				StorageSet::NODE_COMMAND_OBJECTS,
				PermissionSet::NODE_COMMAND_OBJECTS,
			),
			(
				StorageSet::NODE_ERROR_OBJECTS,
				PermissionSet::NODE_ERROR_OBJECTS,
			),
			(
				StorageSet::NODE_LOG_OBJECTS,
				PermissionSet::NODE_LOG_OBJECTS,
			),
			(
				StorageSet::NODE_OUTPUT_OBJECTS,
				PermissionSet::NODE_OUTPUT_OBJECTS,
			),
			(StorageSet::SUBTREE, PermissionSet::SUBTREE),
			(
				StorageSet::SUBTREE_COMMAND_OBJECTS,
				PermissionSet::SUBTREE_COMMAND_OBJECTS,
			),
			(
				StorageSet::SUBTREE_ERROR_OBJECTS,
				PermissionSet::SUBTREE_ERROR_OBJECTS,
			),
			(
				StorageSet::SUBTREE_LOG_OBJECTS,
				PermissionSet::SUBTREE_LOG_OBJECTS,
			),
			(
				StorageSet::SUBTREE_OUTPUT_OBJECTS,
				PermissionSet::SUBTREE_OUTPUT_OBJECTS,
			),
		] {
			if storage.contains(storage_flag) {
				permissions.insert(permission_flag);
			}
		}
		permissions
	}

	#[must_use]
	pub fn node_local_received_for_principal(
		&self,
		id: &tg::Id,
		principal: Option<&tg::Principal>,
	) -> bool {
		if !self.node_local_received(id) {
			return false;
		}
		let Some(principal) = principal else {
			return false;
		};
		let Some(subject) = Self::principal_subject(principal) else {
			return true;
		};
		match self.nodes.get(id) {
			Some(Node::Object(node)) => {
				node.subject_permissions
					.get(&subject)
					.is_some_and(|permissions| {
						permissions.contains(tg::authorization::permission::object::Set::NODE)
					})
			},
			Some(Node::Process(node)) => {
				node.subject_permissions
					.get(&subject)
					.is_some_and(|permissions| {
						permissions.contains(tg::authorization::permission::process::Set::NODE)
					})
			},
			_ => false,
		}
	}

	pub fn try_verify_node_local_service_output(
		&self,
		arg: &tg::sync::service::VerifyArg,
	) -> tg::Result<Option<tg::sync::service::Output>> {
		use tg::sync::service::{ObjectOutput, Output, ProcessOutput};
		arg.validate()?;
		if let Some(root) = &arg.root
			&& !self.is_descendant(root, &arg.node, arg.root_permissions)
		{
			return Ok(None);
		}
		let Some(node) = self.nodes.get(&arg.node) else {
			return Ok(None);
		};
		let output = match node {
			Node::Object(node) => {
				let permissions =
					node.local_permissions
						.unwrap_or(tg::authorization::permission::Set::Object(
							tg::authorization::permission::object::Set::empty(),
						));
				let tg::authorization::permission::Set::Object(permissions) = permissions else {
					return Err(tg::error!("expected object permissions"));
				};
				Output::Object(ObjectOutput {
					permissions,
					storage: node.local_storage,
					tokens: Vec::new(),
				})
			},
			Node::Process(node) => {
				let permissions =
					node.local_permissions
						.unwrap_or(tg::authorization::permission::Set::Process(
							tg::authorization::permission::process::Set::empty(),
						));
				let tg::authorization::permission::Set::Process(permissions) = permissions else {
					return Err(tg::error!("expected process permissions"));
				};
				Output::Process(ProcessOutput {
					permissions,
					storage: node.local_storage,
					tokens: Vec::new(),
				})
			},
			_ => return Err(tg::error!("expected an object or process")),
		};
		Ok(output.satisfies(arg).then_some(output))
	}

	pub fn update_node_local_verified(
		&mut self,
		id: &tg::Id,
		permissions: tg::authorization::permission::Set,
		storage: tg::storage::Set,
	) -> tg::Result<()> {
		let output = match (&permissions, &storage) {
			(
				tg::authorization::permission::Set::Object(permissions),
				tg::storage::Set::Object(storage),
			) => tg::sync::service::Output::Object(tg::sync::service::ObjectOutput {
				permissions: *permissions,
				storage: *storage,
				tokens: Vec::new(),
			}),
			(
				tg::authorization::permission::Set::Process(permissions),
				tg::storage::Set::Process(storage),
			) => tg::sync::service::Output::Process(tg::sync::service::ProcessOutput {
				permissions: *permissions,
				storage: *storage,
				tokens: Vec::new(),
			}),
			_ => return Err(tg::error!("expected verified object or process storage")),
		};
		self.update_node_local_service_output(id, &output)?;
		Ok(())
	}

	pub fn update_node_local_service_output(
		&mut self,
		id: &tg::Id,
		output: &tg::sync::service::Output,
	) -> tg::Result<()> {
		match output {
			tg::sync::service::Output::Object(output) => {
				let id = id.clone().try_into()?;
				let arg = UpdateObjectLocalArg {
					data: None,
					id: &id,
					marked: None,
					metadata: None,
					permissions: Some(tg::authorization::permission::Set::Object(
						output.permissions,
					)),
					put: None,
					requested: None,
					storage: Some(output.storage),
				};
				self.update_object_local(arg);
			},
			tg::sync::service::Output::Process(output) => {
				let id = id.clone().try_into()?;
				let arg = UpdateProcessLocalArg {
					data: None,
					id: &id,
					marked: None,
					metadata: None,
					permissions: Some(tg::authorization::permission::Set::Process(
						output.permissions,
					)),
					requested: None,
					storage: Some(output.storage),
				};
				self.update_process_local(arg);
			},
		}
		Ok(())
	}

	#[must_use]
	pub fn get_node_local_tokens(&self, id: &tg::Id) -> tg::authorization::tokens::Entry {
		self.get_node_tokens(id, Node::local_tokens, |_| true)
	}

	#[must_use]
	pub fn get_node_remote_tokens(&self, id: &tg::Id) -> tg::authorization::tokens::Entry {
		self.get_node_tokens(id, Node::remote_tokens, |_| true)
	}

	/// Collect this side's tokens for the node and its ancestors, keyed by its locations.
	#[must_use]
	pub fn get_node_location_tokens(&self, id: &tg::Id) -> tg::authorization::Tokens {
		let mut tokens = self.location_tokens.get(id).cloned().unwrap_or_default();
		let Some(key) = self.nodes.get_key(id) else {
			return tokens;
		};
		let mut queue = VecDeque::from([key]);
		let mut visited = HashSet::new();
		while let Some(key) = queue.pop_front() {
			if !visited.insert(key) {
				continue;
			}
			let (id, node) = self.nodes.get_by_key(key).unwrap();
			if let Some(root) = self.location_tokens.get(id) {
				tokens.inherit(root);
			}
			for parent in node.parents() {
				queue.push_back(parent.key());
			}
		}
		tokens
	}

	/// Collect the tokens attached to the node and its ancestors.
	fn get_node_tokens(
		&self,
		id: &tg::Id,
		tokens: fn(&Node) -> &tg::authorization::tokens::Entry,
		filter: fn(&tg::authorization::Token) -> bool,
	) -> tg::authorization::tokens::Entry {
		let mut entry = tg::authorization::tokens::Entry::default();
		let Some(key) = self.nodes.get_key(id) else {
			return entry;
		};
		let mut queue = VecDeque::from([key]);
		let mut visited = HashSet::new();
		while let Some(key) = queue.pop_front() {
			if !visited.insert(key) {
				continue;
			}
			let (_, node) = self.nodes.get_by_key(key).unwrap();
			entry.authorization.extend(
				tokens(node)
					.authorization
					.iter()
					.filter(|token| filter(token))
					.cloned(),
			);
			for parent in node.parents() {
				queue.push_back(parent.key());
			}
		}
		entry.normalize(None);
		entry
	}

	pub fn update_object_tokens(
		&mut self,
		id: &tg::object::Id,
		local: &tg::authorization::tokens::Entry,
		remote: &tg::authorization::tokens::Entry,
	) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Object(ObjectNode::default()));
		let node = node.unwrap_object_mut();
		node.local_tokens.inherit(local);
		node.remote_tokens.inherit(remote);
		self.queue_local(key);
		self.propagate_local();
	}

	pub fn update_process_tokens(
		&mut self,
		id: &tg::process::Id,
		local: &tg::authorization::tokens::Entry,
		remote: &tg::authorization::tokens::Entry,
	) {
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Process(ProcessNode::default()));
		let node = node.unwrap_process_mut();
		node.local_tokens.inherit(local);
		node.remote_tokens.inherit(remote);
		self.queue_local(key);
		self.propagate_local();
	}

	pub fn update_object_local_permissions(
		&mut self,
		id: &tg::object::Id,
		permissions: tg::authorization::permission::Set,
	) {
		let permissions = Self::normalize_permissions(permissions);
		let update = UpdateObjectLocalArg {
			data: None,
			id,
			marked: None,
			metadata: None,
			permissions: Some(permissions),
			put: None,
			requested: None,
			storage: None,
		};
		self.update_object_local(update);
	}

	pub fn update_process_local_permissions(
		&mut self,
		id: &tg::process::Id,
		permissions: tg::authorization::permission::Set,
	) {
		let permissions = Self::normalize_permissions(permissions);
		let update = UpdateProcessLocalArg {
			data: None,
			id,
			marked: None,
			metadata: None,
			permissions: Some(permissions),
			requested: None,
			storage: None,
		};
		self.update_process_local(update);
	}

	#[must_use]
	pub fn get_object_requested(&self, id: &tg::object::Id) -> Option<Requested> {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(|node| node.unwrap_object_ref().requested.clone())
	}

	#[must_use]
	pub fn get_process_requested(&self, id: &tg::process::Id) -> Option<Requested> {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(|node| node.unwrap_process_ref().requested.clone())
	}

	#[must_use]
	pub fn object_remote_available(&self, id: &tg::object::Id) -> bool {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(|node| node.unwrap_object_ref().remote_availability.as_ref())
			.is_some_and(|availability| availability.subtree)
	}

	#[must_use]
	pub fn process_remote_available(&self, id: &tg::process::Id) -> bool {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(|node| node.unwrap_process_ref().remote_availability.as_ref())
			.is_some_and(|availability| self.process_available(availability))
	}

	#[must_use]
	pub fn end_local(&self) -> bool {
		!self.get_open && self.local_pending_roots == 0 && self.local_selectors.is_empty()
	}

	#[must_use]
	pub fn end_remote(&self) -> bool {
		if !self.get_end_received {
			return false;
		}

		self.remote_pending_roots == 0 && self.remote_selectors.is_empty()
	}

	fn get_local_authorization(
		&self,
		key: NodeKey,
		required: tg::authorization::permission::Set,
	) -> Authorization {
		let (id, node) = self.nodes.get_by_key(key).unwrap();
		let permissions = node
			.local_permissions()
			.map_or_else(|| required.empty_like(), Self::normalize_permissions);
		let mut tokens = if permissions.contains(required) {
			node.local_tokens().clone()
		} else {
			self.local_authorization_tokens(key, required)
		};
		tokens.authorization.extend(
			self.get_node_tokens(id, Node::local_tokens, |token| token.body.sync.is_some())
				.authorization,
		);
		tokens.normalize(Some(id));
		Authorization {
			permissions,
			tokens,
		}
	}

	#[must_use]
	fn local_authorization_tokens(
		&self,
		key: NodeKey,
		required: tg::authorization::permission::Set,
	) -> tg::authorization::tokens::Entry {
		// Seed the walk with the missing permissions.
		let node = &self.nodes.get_by_key(key).unwrap().1;
		let mut tokens = node.local_tokens().clone();
		let permissions = node
			.local_permissions()
			.unwrap_or_else(|| required.empty_like());
		let mut queue = VecDeque::new();
		let mut visited = HashSet::new();
		for permission in required
			.iter()
			.filter(|permission| !permissions.contains(*permission))
		{
			queue.push_back((key, permission));
			visited.insert((key, permission));
		}

		// Collect the tokens along the applicable parent edges.
		while let Some((key, permission)) = queue.pop_front() {
			let node = &self.nodes.get_by_key(key).unwrap().1;
			tokens.inherit(node.local_tokens());
			if node
				.local_permissions()
				.is_some_and(|permissions| permissions.contains(permission))
			{
				continue;
			}
			for &parent in node.parents() {
				let Some(permission) = Self::parent_required_permission(parent, permission) else {
					continue;
				};
				let state = (parent.key(), permission);
				if visited.insert(state) {
					queue.push_back(state);
				}
			}
		}

		tokens
	}

	#[must_use]
	pub fn object_local_permissions(
		&self,
		id: &tg::object::Id,
	) -> tg::authorization::permission::Set {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(Node::local_permissions)
			.unwrap_or(tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::empty(),
			))
	}

	#[must_use]
	pub fn process_local_permissions(
		&self,
		id: &tg::process::Id,
	) -> tg::authorization::permission::Set {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(Node::local_permissions)
			.unwrap_or(tg::authorization::permission::Set::Process(
				tg::authorization::permission::process::Set::empty(),
			))
	}

	fn parent_required_permission(
		parent: Parent,
		permission: tg::authorization::Permission,
	) -> Option<tg::authorization::Permission> {
		match parent {
			Parent::Node(_) | Parent::ProcessObject { .. } => None,
			Parent::Object(_) => match permission {
				tg::authorization::Permission::Object(_) => {
					Some(tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Subtree,
					))
				},
				_ => None,
			},
			Parent::Process(_) => match permission {
				tg::authorization::Permission::Process(permission) => Some(
					tg::authorization::Permission::Process(permission.to_subtree()),
				),
				_ => None,
			},
		}
	}

	fn normalize_permissions(
		mut permissions: tg::authorization::permission::Set,
	) -> tg::authorization::permission::Set {
		if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Parent,
		)) {
			permissions.insert(tg::authorization::permission::Set::Process(
				tg::authorization::permission::process::Set::all(),
			));
		}
		let implied = permissions
			.iter()
			.filter_map(|permission| match permission {
				tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				) => Some(tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Node,
				)),
				tg::authorization::Permission::Process(permission) => match permission {
					tg::authorization::permission::process::Permission::Subtree => {
						Some(tg::authorization::Permission::Process(
							tg::authorization::permission::process::Permission::Node,
						))
					},
					tg::authorization::permission::process::Permission::SubtreeCommandObjects => {
						Some(tg::authorization::Permission::Process(
							tg::authorization::permission::process::Permission::NodeCommandObjects,
						))
					},
					tg::authorization::permission::process::Permission::SubtreeErrorObjects => {
						Some(tg::authorization::Permission::Process(
							tg::authorization::permission::process::Permission::NodeErrorObjects,
						))
					},
					tg::authorization::permission::process::Permission::SubtreeLogObjects => {
						Some(tg::authorization::Permission::Process(
							tg::authorization::permission::process::Permission::NodeLogObjects,
						))
					},
					tg::authorization::permission::process::Permission::SubtreeOutputObjects => {
						Some(tg::authorization::Permission::Process(
							tg::authorization::permission::process::Permission::NodeOutputObjects,
						))
					},
					_ => None,
				},
				_ => None,
			})
			.collect::<Vec<_>>();
		for permission in implied {
			permissions.insert(tg::authorization::permission::Set::from_permission(
				permission,
			));
		}
		permissions
	}

	fn process_object_kind(kind: ObjectKind) -> tangram_index::process::object::Kind {
		match kind {
			ObjectKind::Command => tangram_index::process::object::Kind::Command,
			ObjectKind::Error => tangram_index::process::object::Kind::Error,
			ObjectKind::Log => tangram_index::process::object::Kind::Log,
			ObjectKind::Output => tangram_index::process::object::Kind::Output,
		}
	}

	#[must_use]
	fn process_object_remote_kind(kind: tangram_index::process::object::Kind) -> ObjectKind {
		match kind {
			tangram_index::process::object::Kind::Command => ObjectKind::Command,
			tangram_index::process::object::Kind::Error => ObjectKind::Error,
			tangram_index::process::object::Kind::Log => ObjectKind::Log,
			tangram_index::process::object::Kind::Output => ObjectKind::Output,
		}
	}

	fn object_local_available(&self, key: NodeKey) -> bool {
		self.nodes
			.get_by_key(key)
			.and_then(|(_, node)| {
				node.try_unwrap_object_ref()
					.ok()?
					.local_availability
					.as_ref()
			})
			.is_some_and(|availability| availability.subtree)
	}

	fn process_local_availability(&self, key: NodeKey) -> tg::process::Availability {
		self.nodes
			.get_by_key(key)
			.and_then(|(_, node)| {
				node.try_unwrap_process_ref()
					.ok()?
					.local_availability
					.clone()
			})
			.unwrap_or_default()
	}

	fn compute_object_availability(
		storage: tg::object::storage::Set,
		permissions: Option<tg::authorization::permission::Set>,
	) -> bool {
		storage.contains(tg::object::storage::Set::SUBTREE)
			&& permissions.is_some_and(|permissions| {
				permissions.contains(tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				))
			})
	}

	fn compute_process_availability_from_permissions(
		storage: tg::process::storage::Set,
		permissions: Option<tg::authorization::permission::Set>,
	) -> tg::process::Availability {
		tg::process::Availability {
			node_command_objects: storage.contains(tg::process::storage::Set::NODE_COMMAND_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::NodeCommandObjects,
				),
			node_error_objects: storage.contains(tg::process::storage::Set::NODE_ERROR_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::NodeErrorObjects,
				),
			node_log_objects: storage.contains(tg::process::storage::Set::NODE_LOG_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::NodeLogObjects,
				),
			node_output_objects: storage.contains(tg::process::storage::Set::NODE_OUTPUT_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::NodeOutputObjects,
				),
			subtree: storage.contains(tg::process::storage::Set::SUBTREE)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::Subtree,
				),
			subtree_command_objects: storage
				.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::SubtreeCommandObjects,
				),
			subtree_error_objects: storage
				.contains(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::SubtreeErrorObjects,
				),
			subtree_log_objects: storage.contains(tg::process::storage::Set::SUBTREE_LOG_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::SubtreeLogObjects,
				),
			subtree_output_objects: storage
				.contains(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS)
				&& Self::contains_process_permission(
					permissions,
					tg::authorization::permission::process::Permission::SubtreeOutputObjects,
				),
		}
	}

	fn contains_process_permission(
		permissions: Option<tg::authorization::permission::Set>,
		permission: tg::authorization::permission::process::Permission,
	) -> bool {
		permissions.is_some_and(|permissions| {
			permissions.contains(tg::authorization::Permission::Process(permission))
		})
	}

	#[must_use]
	pub fn object_permissions_for_storage(
		storage: tg::object::storage::Set,
	) -> Option<tg::authorization::permission::Set> {
		storage
			.contains(tg::object::storage::Set::SUBTREE)
			.then(|| {
				tg::authorization::permission::Set::from_permission(
					tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Subtree,
					),
				)
			})
	}

	#[must_use]
	pub fn object_permissions(subtree: bool) -> tg::authorization::permission::object::Set {
		let permission = if subtree {
			tg::authorization::permission::object::Permission::Subtree
		} else {
			tg::authorization::permission::object::Permission::Node
		};
		tg::authorization::permission::object::Set::from_permission(permission)
	}

	#[must_use]
	pub fn process_permissions_for_storage(
		storage: tg::process::storage::Set,
	) -> Option<tg::authorization::permission::Set> {
		let mut permissions = tg::authorization::permission::Set::Process(
			tg::authorization::permission::process::Set::empty(),
		);
		let mut insert = |permission| {
			permissions.insert(tg::authorization::permission::Set::from_permission(
				tg::authorization::Permission::Process(permission),
			));
		};
		if storage.contains(tg::process::storage::Set::NODE_COMMAND_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::NodeCommandObjects);
		}
		if storage.contains(tg::process::storage::Set::NODE_ERROR_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::NodeErrorObjects);
		}
		if storage.contains(tg::process::storage::Set::NODE_LOG_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::NodeLogObjects);
		}
		if storage.contains(tg::process::storage::Set::NODE_OUTPUT_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::NodeOutputObjects);
		}
		if storage.contains(tg::process::storage::Set::SUBTREE) {
			insert(tg::authorization::permission::process::Permission::Subtree);
		}
		if storage.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::SubtreeCommandObjects);
		}
		if storage.contains(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::SubtreeErrorObjects);
		}
		if storage.contains(tg::process::storage::Set::SUBTREE_LOG_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::SubtreeLogObjects);
		}
		if storage.contains(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS) {
			insert(tg::authorization::permission::process::Permission::SubtreeOutputObjects);
		}
		(!permissions.is_empty()).then_some(permissions)
	}

	#[must_use]
	pub fn process_available(&self, availability: &tg::process::Availability) -> bool {
		if self.process_children {
			availability.subtree
				&& (!self.process_command_objects || availability.subtree_command_objects)
				&& (!self.process_error_objects || availability.subtree_error_objects)
				&& (!self.process_log_objects || availability.subtree_log_objects)
				&& (!self.process_output_objects || availability.subtree_output_objects)
		} else {
			(!self.process_command_objects || availability.node_command_objects)
				&& (!self.process_error_objects || availability.node_error_objects)
				&& (!self.process_log_objects || availability.node_log_objects)
				&& (!self.process_output_objects || availability.node_output_objects)
		}
	}

	#[must_use]
	pub fn process_any_available(availability: &tg::process::Availability) -> bool {
		availability.node_command_objects
			|| availability.node_error_objects
			|| availability.node_log_objects
			|| availability.node_output_objects
			|| availability.subtree
			|| availability.subtree_command_objects
			|| availability.subtree_error_objects
			|| availability.subtree_log_objects
			|| availability.subtree_output_objects
	}

	fn insert_process_remote_child(&mut self, parent: NodeKey, child: NodeKey) -> (bool, bool) {
		let remote_end = self.nodes.get_by_key(child).unwrap().1.remote_end();
		let node = self
			.nodes
			.get_by_key_mut(parent)
			.unwrap()
			.1
			.unwrap_process_mut();
		let remote_child_inserted = node.remote_children.insert(child);
		if !remote_child_inserted {
			return (false, false);
		}
		let Some(children) = node.children.as_mut() else {
			return (false, true);
		};
		children.push(child);
		if !remote_end {
			*node.remote_pending_children.as_mut().unwrap() += 1;
		}

		(true, true)
	}

	#[must_use]
	fn count_remote_pending(&self, children: &[NodeKey]) -> usize {
		children
			.iter()
			.filter(|key| !self.nodes.get_by_key(**key).unwrap().1.remote_end())
			.count()
	}

	#[must_use]
	fn count_process_remote_pending(
		&self,
		objects: &[(NodeKey, tangram_index::process::object::Kind)],
	) -> (usize, usize, usize, usize) {
		let mut pending = (0, 0, 0, 0);
		for &(key, kind) in objects {
			if self.nodes.get_by_key(key).unwrap().1.remote_end() {
				continue;
			}
			match kind {
				tangram_index::process::object::Kind::Command => pending.0 += 1,
				tangram_index::process::object::Kind::Error => pending.1 += 1,
				tangram_index::process::object::Kind::Log => pending.2 += 1,
				tangram_index::process::object::Kind::Output => pending.3 += 1,
			}
		}

		pending
	}

	fn update_local_end(&mut self, key: NodeKey) {
		let (id, node) = self.nodes.get_by_key(key).unwrap();
		if !self.local_roots.contains(id) {
			return;
		}
		let old_local_end = node.local_end();
		let local_end = self.compute_local_end(key);
		if old_local_end == local_end {
			return;
		}
		self.nodes
			.get_by_key_mut(key)
			.unwrap()
			.1
			.set_local_end(local_end);
		Self::apply_root_end_transition(&mut self.local_pending_roots, local_end);
	}

	#[must_use]
	fn compute_local_end(&self, key: NodeKey) -> bool {
		let (_, node) = self.nodes.get_by_key(key).unwrap();
		match node {
			Node::Group(node)
			| Node::Organization(node)
			| Node::Sandbox(node)
			| Node::Secret(node)
			| Node::Tag(node)
			| Node::User(node) => node.local_message.is_some(),
			Node::Object(_) => self.object_local_available(key),
			Node::Process(node) => {
				if node.marked {
					self.process_stored(node.local_storage)
				} else {
					self.process_available(&self.process_local_availability(key))
				}
			},
		}
	}

	fn process_stored(&self, storage: tg::process::storage::Set) -> bool {
		use tg::process::storage::Set;
		let mut required = if self.process_children {
			Set::SUBTREE
		} else {
			Set::NODE
		};
		for (requested, node, subtree) in [
			(
				self.process_command_objects,
				Set::NODE_COMMAND_OBJECTS,
				Set::SUBTREE_COMMAND_OBJECTS,
			),
			(
				self.process_error_objects,
				Set::NODE_ERROR_OBJECTS,
				Set::SUBTREE_ERROR_OBJECTS,
			),
			(
				self.process_log_objects,
				Set::NODE_LOG_OBJECTS,
				Set::SUBTREE_LOG_OBJECTS,
			),
			(
				self.process_output_objects,
				Set::NODE_OUTPUT_OBJECTS,
				Set::SUBTREE_OUTPUT_OBJECTS,
			),
		] {
			if requested {
				required.insert(if self.process_children { subtree } else { node });
			}
		}
		storage.contains(required)
	}

	fn update_remote_end(&mut self, key: NodeKey) {
		self.update_remote_ends([key]);
	}

	fn update_remote_ends(&mut self, keys: impl IntoIterator<Item = NodeKey>) {
		// Seed the queue.
		let mut queue = VecDeque::new();
		let mut queued = HashSet::new();
		for key in keys {
			if queued.insert(key) {
				queue.push_back(key);
			}
		}

		// Propagate the End transitions.
		while let Some(key) = queue.pop_front() {
			queued.remove(&key);
			let remote_end = self.compute_remote_end(key);
			let (id, node) = self.nodes.get_by_key(key).unwrap();
			if node.remote_end() == remote_end {
				continue;
			}
			let remote_root = self.remote_roots.contains(id);
			let parents = node
				.parents()
				.iter()
				.copied()
				.collect::<SmallVec<[Parent; 1]>>();
			self.nodes
				.get_by_key_mut(key)
				.unwrap()
				.1
				.set_remote_end(remote_end);
			if remote_root {
				Self::apply_root_end_transition(&mut self.remote_pending_roots, remote_end);
			}

			// Update each parent from this edge alone, without rescanning its other children.
			for parent in parents {
				if self.update_remote_pending(parent, remote_end) {
					let parent = parent.key();
					if queued.insert(parent) {
						queue.push_back(parent);
					}
				}
			}
		}
	}

	fn apply_root_end_transition(pending: &mut usize, end: bool) {
		if end {
			*pending = pending.checked_sub(1).unwrap();
		} else {
			*pending += 1;
		}
	}

	#[must_use]
	fn compute_remote_end(&self, key: NodeKey) -> bool {
		// Get the node.
		let (_, node) = self.nodes.get_by_key(key).unwrap();

		// Compute the End state.
		match node {
			Node::Group(node)
			| Node::Organization(node)
			| Node::Sandbox(node)
			| Node::Secret(node)
			| Node::Tag(node)
			| Node::User(node) => {
				!node.remote_requested
					&& node.remote_sent
					&& (node.remote_missing
						|| !node.remote_descendants.requested
						|| (node.remote_descendants.sent
							&& node.remote_pending_children == Some(0)))
			},
			Node::Object(node) => {
				node.remote_missing
					|| node
						.remote_availability
						.as_ref()
						.is_some_and(|availability| availability.subtree)
					|| (node.remote_sent
						&& (!node.remote_descendants.requested
							|| !node.remote_descendants.eager
							|| (node.remote_descendants.sent
								&& node.remote_pending_children == Some(0))))
			},
			Node::Process(node) => {
				if node.remote_missing {
					return true;
				}
				let Some(availability) = node.remote_availability.as_ref() else {
					return false;
				};
				if self.process_available(availability) {
					return true;
				}
				if !node.remote_descendants.requested
					|| (!node.remote_descendants.eager && node.remote_sent)
				{
					return node.remote_sent;
				}
				if !node.remote_descendants.sent {
					return false;
				}
				let children_end = !self.process_children
					|| availability.subtree
					|| node.remote_pending_children == Some(0);
				let command_available = if self.process_children {
					availability.subtree_command_objects
				} else {
					availability.node_command_objects
				};
				let command_end = !self.process_command_objects
					|| command_available
					|| node.remote_pending_command_objects == 0;
				let error_available = if self.process_children {
					availability.subtree_error_objects
				} else {
					availability.node_error_objects
				};
				let error_end = !self.process_error_objects
					|| error_available
					|| node.remote_pending_error_objects == 0;
				let log_available = if self.process_children {
					availability.subtree_log_objects
				} else {
					availability.node_log_objects
				};
				let log_end = !self.process_log_objects
					|| log_available
					|| node.remote_pending_log_objects == 0;
				let output_available = if self.process_children {
					availability.subtree_output_objects
				} else {
					availability.node_output_objects
				};
				let output_end = !self.process_output_objects
					|| output_available
					|| node.remote_pending_output_objects == 0;

				children_end && command_end && error_end && log_end && output_end
			},
		}
	}

	fn update_remote_pending(&mut self, parent: Parent, child_remote_end: bool) -> bool {
		// Get the pending count.
		let (_, node) = self.nodes.get_by_key_mut(parent.key()).unwrap();
		let pending = match (parent, node) {
			(
				Parent::Node(_),
				Node::Group(node)
				| Node::Organization(node)
				| Node::Sandbox(node)
				| Node::Secret(node)
				| Node::Tag(node)
				| Node::User(node),
			) => node.remote_pending_children.as_mut(),
			(Parent::Object(_), Node::Object(node)) => node.remote_pending_children.as_mut(),
			(Parent::Process(_), Node::Process(node)) => node.remote_pending_children.as_mut(),
			(
				Parent::ProcessObject {
					kind: ObjectKind::Command,
					..
				},
				Node::Process(node),
			) if node.objects.is_some() => Some(&mut node.remote_pending_command_objects),
			(
				Parent::ProcessObject {
					kind: ObjectKind::Error,
					..
				},
				Node::Process(node),
			) if node.objects.is_some() => Some(&mut node.remote_pending_error_objects),
			(
				Parent::ProcessObject {
					kind: ObjectKind::Log,
					..
				},
				Node::Process(node),
			) if node.objects.is_some() => Some(&mut node.remote_pending_log_objects),
			(
				Parent::ProcessObject {
					kind: ObjectKind::Output,
					..
				},
				Node::Process(node),
			) if node.objects.is_some() => Some(&mut node.remote_pending_output_objects),
			(
				Parent::Node(_)
				| Parent::Object(_)
				| Parent::Process(_)
				| Parent::ProcessObject { .. },
				Node::Group(_)
				| Node::Object(_)
				| Node::Organization(_)
				| Node::Process(_)
				| Node::Sandbox(_)
				| Node::Secret(_)
				| Node::Tag(_)
				| Node::User(_),
			) => None,
		};

		// Apply the End transition.
		let Some(pending) = pending else {
			return false;
		};
		if child_remote_end {
			*pending = pending.checked_sub(1).unwrap();
		} else {
			*pending += 1;
		}

		true
	}

	fn merge_local_permissions(
		existing: &mut Option<tg::authorization::permission::Set>,
		permissions: tg::authorization::permission::Set,
	) {
		let permissions = Self::normalize_permissions(permissions);
		if permissions.is_empty() {
			return;
		}
		match existing {
			Some(existing) if existing.same_kind(permissions) => existing.insert(permissions),
			Some(_) | None => *existing = Some(permissions),
		}
	}

	fn inherit_process_remote_availability(
		&mut self,
		parent: NodeKey,
		children: &[NodeKey],
	) -> Vec<NodeKey> {
		let Some(availability) = self.nodes.get_by_key(parent).and_then(|(_, node)| {
			let node = node.try_unwrap_process_ref().ok()?;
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

	fn propagate_process_remote_availability(
		&mut self,
		keys: impl IntoIterator<Item = NodeKey>,
	) -> Vec<NodeKey> {
		// Seed the queue.
		let mut changed_children = Vec::new();
		let mut queue = VecDeque::new();
		let mut queued = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
		for key in keys {
			if queued.insert(key) {
				queue.push_back(key);
			}
		}

		// Propagate each newly available field.
		while let Some(key) = queue.pop_front() {
			queued.remove(&key);
			let Some(availability) = self.take_process_remote_availability_delta(key) else {
				continue;
			};
			let children = self
				.nodes
				.get_by_key(key)
				.unwrap()
				.1
				.unwrap_process_ref()
				.remote_children
				.iter()
				.copied()
				.collect::<Vec<_>>();
			for child in children {
				if !self.merge_process_remote_availability_at(child, &availability) {
					continue;
				}
				changed_children.push(child);
				if queued.insert(child) {
					queue.push_back(child);
				}
			}
		}

		changed_children
	}

	fn merge_process_remote_availability_at(
		&mut self,
		key: NodeKey,
		availability: &tg::process::Availability,
	) -> bool {
		let Some((_, node)) = self.nodes.get_by_key_mut(key) else {
			return false;
		};
		let Ok(node) = node.try_unwrap_process_mut() else {
			return false;
		};
		let merged = Self::merge_process_availability(
			node.remote_availability.as_ref(),
			availability.clone(),
		);
		if !Self::should_propagate_process_availability(
			node.remote_availability.as_ref(),
			Some(&merged),
		) {
			return false;
		}
		node.remote_availability = Some(merged);

		true
	}

	fn take_process_remote_availability_delta(
		&mut self,
		key: NodeKey,
	) -> Option<tg::process::Availability> {
		let (_, node) = self.nodes.get_by_key_mut(key)?;
		let node = node.try_unwrap_process_mut().ok()?;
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

	#[must_use]
	fn process_availability_for_child(
		availability: &tg::process::Availability,
	) -> tg::process::Availability {
		tg::process::Availability {
			node_command_objects: availability.subtree_command_objects,
			node_error_objects: availability.subtree_error_objects,
			node_log_objects: availability.subtree_log_objects,
			node_output_objects: availability.subtree_output_objects,
			subtree: availability.subtree,
			subtree_command_objects: availability.subtree_command_objects,
			subtree_error_objects: availability.subtree_error_objects,
			subtree_log_objects: availability.subtree_log_objects,
			subtree_output_objects: availability.subtree_output_objects,
		}
	}

	fn normalize_process_remote_availability(availability: &mut tg::process::Availability) {
		availability.node_command_objects |= availability.subtree_command_objects;
		availability.node_error_objects |= availability.subtree_error_objects;
		availability.node_log_objects |= availability.subtree_log_objects;
		availability.node_output_objects |= availability.subtree_output_objects;
	}

	fn should_propagate_process_availability(
		old: Option<&tg::process::Availability>,
		new: Option<&tg::process::Availability>,
	) -> bool {
		let Some(old) = old else {
			return new.is_some();
		};
		let Some(new) = new else {
			return false;
		};
		(!old.node_command_objects && new.node_command_objects)
			|| (!old.node_error_objects && new.node_error_objects)
			|| (!old.node_log_objects && new.node_log_objects)
			|| (!old.node_output_objects && new.node_output_objects)
			|| (!old.subtree && new.subtree)
			|| (!old.subtree_command_objects && new.subtree_command_objects)
			|| (!old.subtree_error_objects && new.subtree_error_objects)
			|| (!old.subtree_log_objects && new.subtree_log_objects)
			|| (!old.subtree_output_objects && new.subtree_output_objects)
	}

	fn merge_process_availability(
		old: Option<&tg::process::Availability>,
		mut availability: tg::process::Availability,
	) -> tg::process::Availability {
		if let Some(old) = old {
			availability.merge(old);
		}

		availability
	}
}

impl Parent {
	#[must_use]
	pub fn key(&self) -> NodeKey {
		match self {
			Self::Node(key)
			| Self::Object(key)
			| Self::Process(key)
			| Self::ProcessObject { key, .. } => *key,
		}
	}
}

impl Node {
	fn for_id(id: &tg::Id) -> Self {
		match id.kind() {
			tg::id::Kind::Group => Self::Group(DatabaseNode::default()),
			tg::id::Kind::Organization => Self::Organization(DatabaseNode::default()),
			tg::id::Kind::Process => Self::Process(ProcessNode::default()),
			tg::id::Kind::Sandbox => Self::Sandbox(DatabaseNode::default()),
			tg::id::Kind::Secret => Self::Secret(DatabaseNode::default()),
			tg::id::Kind::Tag => Self::Tag(DatabaseNode::default()),
			tg::id::Kind::User => Self::User(DatabaseNode::default()),
			_ if tg::object::Id::try_from(id.clone()).is_ok() => {
				Self::Object(ObjectNode::default())
			},
			_ => unreachable!(),
		}
	}

	#[must_use]
	fn local_end(&self) -> bool {
		match self {
			Self::Group(node)
			| Self::Organization(node)
			| Self::Sandbox(node)
			| Self::Secret(node)
			| Self::Tag(node)
			| Self::User(node) => node.local_end,
			Self::Object(node) => node.local_end,
			Self::Process(node) => node.local_end,
		}
	}

	fn set_local_end(&mut self, local_end: bool) {
		match self {
			Self::Group(node)
			| Self::Organization(node)
			| Self::Sandbox(node)
			| Self::Secret(node)
			| Self::Tag(node)
			| Self::User(node) => node.local_end = local_end,
			Self::Object(node) => node.local_end = local_end,
			Self::Process(node) => node.local_end = local_end,
		}
	}

	fn local_permissions(&self) -> Option<tg::authorization::permission::Set> {
		match self {
			Self::Group(_)
			| Self::Organization(_)
			| Self::Sandbox(_)
			| Self::Secret(_)
			| Self::Tag(_)
			| Self::User(_) => None,
			Self::Object(node) => node.local_permissions,
			Self::Process(node) => node.local_permissions,
		}
	}

	#[must_use]
	fn remote_end(&self) -> bool {
		match self {
			Self::Group(node)
			| Self::Organization(node)
			| Self::Sandbox(node)
			| Self::Secret(node)
			| Self::Tag(node)
			| Self::User(node) => node.remote_end,
			Self::Object(node) => node.remote_end,
			Self::Process(node) => node.remote_end,
		}
	}

	fn set_remote_end(&mut self, remote_end: bool) {
		match self {
			Self::Group(node)
			| Self::Organization(node)
			| Self::Sandbox(node)
			| Self::Secret(node)
			| Self::Tag(node)
			| Self::User(node) => node.remote_end = remote_end,
			Self::Object(node) => node.remote_end = remote_end,
			Self::Process(node) => node.remote_end = remote_end,
		}
	}

	pub fn local_tokens(&self) -> &tg::authorization::tokens::Entry {
		match self {
			Self::Group(node)
			| Self::Organization(node)
			| Self::Sandbox(node)
			| Self::Secret(node)
			| Self::Tag(node)
			| Self::User(node) => &node.local_tokens,
			Self::Object(node) => &node.local_tokens,
			Self::Process(node) => &node.local_tokens,
		}
	}

	pub fn remote_tokens(&self) -> &tg::authorization::tokens::Entry {
		match self {
			Self::Group(node)
			| Self::Organization(node)
			| Self::Sandbox(node)
			| Self::Secret(node)
			| Self::Tag(node)
			| Self::User(node) => &node.remote_tokens,
			Self::Object(node) => &node.remote_tokens,
			Self::Process(node) => &node.remote_tokens,
		}
	}

	fn unwrap_database_mut(&mut self) -> &mut DatabaseNode {
		match self {
			Self::Group(node)
			| Self::Organization(node)
			| Self::Sandbox(node)
			| Self::Secret(node)
			| Self::Tag(node)
			| Self::User(node) => node,
			Self::Object(_) | Self::Process(_) => unreachable!(),
		}
	}

	#[must_use]
	pub fn parents(&self) -> &IndexSet<Parent, fnv::FnvBuildHasher> {
		match self {
			Node::Group(node)
			| Node::Organization(node)
			| Node::Sandbox(node)
			| Node::Secret(node)
			| Node::Tag(node)
			| Node::User(node) => &node.parents,
			Node::Object(node) => &node.parents,
			Node::Process(node) => &node.parents,
		}
	}

	#[must_use]
	fn parents_mut(&mut self) -> &mut IndexSet<Parent, fnv::FnvBuildHasher> {
		match self {
			Node::Group(node)
			| Node::Organization(node)
			| Node::Sandbox(node)
			| Node::Secret(node)
			| Node::Tag(node)
			| Node::User(node) => &mut node.parents,
			Node::Object(node) => &mut node.parents,
			Node::Process(node) => &mut node.parents,
		}
	}

	pub fn children(&self) -> Option<&Vec<NodeKey>> {
		match self {
			Node::Group(node)
			| Node::Organization(node)
			| Node::Sandbox(node)
			| Node::Secret(node)
			| Node::Tag(node)
			| Node::User(node) => node.children.as_ref(),
			Node::Object(node) => node.children.as_ref(),
			Node::Process(node) => node.children.as_ref(),
		}
	}

	pub fn marked(&self) -> bool {
		match self {
			Node::Group(_)
			| Node::Organization(_)
			| Node::Sandbox(_)
			| Node::Secret(_)
			| Node::Tag(_)
			| Node::User(_) => false,
			Node::Object(node) => node.marked,
			Node::Process(node) => node.marked,
		}
	}
}

impl DatabaseNode {
	#[must_use]
	pub fn children(&self) -> Option<&Vec<NodeKey>> {
		self.children.as_ref()
	}
}

impl ObjectNode {
	#[must_use]
	pub fn children(&self) -> Option<&Vec<NodeKey>> {
		self.children.as_ref()
	}

	#[must_use]
	pub fn indexed(&self) -> bool {
		self.indexed
	}

	#[must_use]
	pub fn indexed_at(&self) -> Option<Instant> {
		self.indexed_at
	}

	#[must_use]
	pub fn local_availability(&self) -> Option<&tg::object::Availability> {
		self.local_availability.as_ref()
	}

	#[must_use]
	pub fn local_storage(&self) -> tg::object::storage::Set {
		self.local_storage
	}

	#[must_use]
	pub fn marked(&self) -> bool {
		self.marked
	}

	#[must_use]
	pub fn marked_subtree(&self) -> bool {
		self.marked_subtree
	}

	#[must_use]
	pub fn metadata(&self) -> Option<&tg::object::Metadata> {
		self.metadata.as_ref()
	}

	#[must_use]
	pub fn put(&self) -> Option<[u8; 16]> {
		self.put
	}

	#[must_use]
	pub fn subject_permissions(
		&self,
	) -> &BTreeMap<tg::authorization::Subject, tg::authorization::permission::object::Set> {
		&self.subject_permissions
	}
}

impl ProcessNode {
	#[must_use]
	pub fn children(&self) -> Option<&Vec<NodeKey>> {
		self.children.as_ref()
	}

	#[must_use]
	pub fn data(&self) -> Option<&tg::process::Data> {
		self.data.as_ref()
	}

	#[must_use]
	pub fn indexed(&self) -> bool {
		self.indexed
	}

	#[must_use]
	pub fn indexed_at(&self) -> Option<Instant> {
		self.indexed_at
	}

	#[must_use]
	pub fn local_availability(&self) -> Option<&tg::process::Availability> {
		self.local_availability.as_ref()
	}

	#[must_use]
	pub fn local_storage(&self) -> tg::process::storage::Set {
		self.local_storage
	}

	#[must_use]
	pub fn marked(&self) -> bool {
		self.marked
	}

	#[must_use]
	pub fn metadata(&self) -> Option<&tg::process::Metadata> {
		self.metadata.as_ref()
	}

	#[must_use]
	pub fn objects(&self) -> Option<&Vec<(NodeKey, tangram_index::process::object::Kind)>> {
		self.objects.as_ref()
	}

	#[must_use]
	pub fn subject_permissions(
		&self,
	) -> &BTreeMap<tg::authorization::Subject, tg::authorization::permission::process::Set> {
		&self.subject_permissions
	}
}

impl Descendants {
	fn request(&mut self, enabled: bool, eager: bool, complete: bool) -> bool {
		let upgrade = enabled && eager && !self.eager;
		let enqueue = enabled && (!self.requested || upgrade) && !complete;
		self.requested |= enabled;
		self.eager |= enabled && eager;
		if enqueue {
			self.sent = false;
		}

		enqueue
	}

	fn finish(&mut self, eager: bool) {
		self.eager |= eager;
		self.sent = true;
	}
}
