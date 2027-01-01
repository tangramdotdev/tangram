use {
	indexmap::IndexSet,
	num::ToPrimitive as _,
	petgraph::visit::IntoNeighbors as _,
	std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
	tangram_client::prelude::*,
	tangram_util::iter::Ext as _,
	tg::process::data::CommandExt as _,
};

mod goals;
mod local;
mod nodes;
mod scope;
mod state;
mod subjects;
#[cfg(test)]
mod tests;

pub use {
	nodes::Nodes,
	subjects::{Child, Finished},
	tangram_index::process::object::Kind as ObjectKind,
};

/// The graph settles local proofs and derived metadata before each update returns; it publishes derived metadata only after the complete dependency set and the required facts are known.
pub struct Graph {
	ancestors: BTreeMap<tg::Id, Vec<tg::Id>>,
	changed: Option<tokio::sync::mpsc::WeakUnboundedSender<Vec<tg::Id>>>,
	checkout_contained_blobs: HashSet<tg::blob::Id, tg::id::BuildHasher>,
	checkout_files: BTreeMap<tg::blob::Id, Vec<CheckoutFile>>,
	checkout_graph_offsets: HashMap<tg::graph::Id, (tg::graph::Id, usize), tg::id::BuildHasher>,
	checkout_graph_roots: HashSet<tg::graph::Id, tg::id::BuildHasher>,
	checkout_objects: BTreeMap<tg::object::Id, tg::artifact::Id>,
	checkout_pointers: bool,
	checkout_queued_objects: HashSet<tg::object::Id, tg::id::BuildHasher>,
	checkouts: BTreeMap<tg::artifact::Id, Checkout>,
	cleaner: subjects::Cleaner,
	get_end_received: bool,
	local_process_goals: HashMap<tg::Id, goals::Goals, fnv::FnvBuildHasher>,
	local_queue: VecDeque<usize>,
	local_queued: HashSet<usize, fnv::FnvBuildHasher>,
	local_selectors: HashSet<tg::Specifier, fnv::FnvBuildHasher>,
	local_specifiers: HashSet<tg::Specifier, fnv::FnvBuildHasher>,
	nodes: Nodes,
	principal: tg::authorization::Subject,
	remote_process_goals: HashMap<tg::Id, goals::Goals, fnv::FnvBuildHasher>,
	remote_roots: HashSet<tg::Id, fnv::FnvBuildHasher>,
	remote_selectors: HashMap<tg::Specifier, RemoteSelector, fnv::FnvBuildHasher>,
	runner: bool,
	selector_ancestors: BTreeMap<tg::Specifier, Vec<tg::Id>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Checkout {
	pub dependencies: Vec<tg::Id>,
	pub pointer: Option<tg::graph::data::Pointer>,
	pub put: [u8; 16],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckoutFile {
	pub dependencies: Vec<tg::Id>,
	pub executable: bool,
	pub id: tg::file::Id,
	pub pointer: Option<tg::graph::data::Pointer>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Parent {
	Node(usize),
	Object(usize),
	Process(usize),
	ProcessObject { index: usize, kind: ObjectKind },
}

/// A node of any kind. The fields other than `inner` track the sync in the same way for every kind.
#[derive(Debug)]
pub struct Node {
	children: Option<Vec<usize>>,
	inner: Inner,
	local_permissions: Option<tg::authorization::permission::Set>,
	marked: bool,
	parents: IndexSet<Parent, fnv::FnvBuildHasher>,
	propagated_permissions: Option<tg::authorization::permission::Set>,
	remote_children: HashSet<usize, fnv::FnvBuildHasher>,
	remote_descendants: Descendants,
	remote_missing: bool,
	remote_requested: bool,
	remote_sent: bool,
	subjects: Option<Box<subjects::Subjects>>,
	transferred: bool,
}

/// The fields that depend on the kind of the node. Groups, organizations, sandboxes, secrets, tags and users are database nodes.
#[derive(Debug, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref, ref_mut)]
#[unwrap(ref, ref_mut)]
pub enum Inner {
	Database(DatabaseNode),
	Object(ObjectNode),
	Process(ProcessNode),
}

#[derive(Clone, Debug, Default)]
pub struct DatabaseNode {
	message: Option<tg::sync::PutNodeMessage>,
	remote_selectors: BTreeSet<tg::Selector<tg::Id>>,
}

#[derive(Clone, Debug, Default)]
pub struct ObjectNode {
	local_availability: Option<tg::object::Availability>,
	local_storage: tg::object::storage::Set,
	metadata: Option<tg::object::Metadata>,
	put: Option<[u8; 16]>,
	remote_availability: Option<tg::object::Availability>,
	state: state::Object,
	subtree_enqueued: bool,
}

#[derive(Clone, Debug, Default)]
pub struct ProcessNode {
	child_data: Option<Vec<tg::process::data::Child>>,
	data: Option<tg::process::Data>,
	local_availability: Option<tg::process::Availability>,
	local_storage: tg::process::storage::Set,
	metadata: Option<tg::process::Metadata>,
	objects: Option<Vec<(usize, ObjectKind)>>,
	remote_availability: Option<tg::process::Availability>,
	remote_objects: HashSet<(usize, ObjectKind), fnv::FnvBuildHasher>,
	remote_propagated_availability: tg::process::Availability,
	state: Box<state::Process>,
}

#[derive(Clone, Debug, Default)]
struct Descendants {
	eager: bool,
	requested: bool,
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
	pub process: tg::process::Availability,
}

#[derive(Default)]
pub struct UpdateObjectLocalArg<'a> {
	pub data: Option<&'a tg::object::Data>,

	/// Whether to index the node.
	pub marked: bool,

	pub metadata: Option<tg::object::Metadata>,
	pub permissions: Option<tg::authorization::permission::Set>,
	pub put: Option<[u8; 16]>,
	pub storage: Option<tg::object::storage::Set>,

	/// Whether the peer sent the node.
	pub transferred: bool,
}

#[derive(Default)]
pub struct UpdateProcessLocalArg<'a> {
	pub children: Option<&'a [tg::process::data::Child]>,
	pub data: Option<&'a tg::process::Data>,

	/// Whether to index the node.
	pub marked: bool,

	pub metadata: Option<tg::process::Metadata>,
	pub permissions: Option<tg::authorization::permission::Set>,
	pub storage: Option<tg::process::storage::Set>,

	/// Whether the peer sent the node.
	pub transferred: bool,
}

/// A request for a node to be sent to the other side.
#[derive(Default)]
pub struct UpdateNodeRemoteArg {
	pub descendants: bool,
	pub eager: bool,
	pub kind: Option<ObjectKind>,
	pub parent: Option<tg::Id>,
	pub selector: Option<tg::Selector<tg::Id>>,
}

impl Graph {
	#[must_use]
	pub fn new(
		arg: &tg::sync::Arg,
		checkout_pointers: bool,
		principal: tg::authorization::Subject,
	) -> Self {
		// Create the graph.
		let mut graph = Self {
			ancestors: BTreeMap::new(),
			changed: None,
			checkout_contained_blobs: HashSet::default(),
			checkout_files: BTreeMap::new(),
			checkout_graph_offsets: HashMap::default(),
			checkout_graph_roots: HashSet::default(),
			checkout_objects: BTreeMap::new(),
			checkout_pointers,
			checkout_queued_objects: HashSet::default(),
			checkouts: BTreeMap::new(),
			cleaner: subjects::Cleaner::default(),
			get_end_received: false,
			local_process_goals: HashMap::default(),
			local_queue: VecDeque::new(),
			local_queued: HashSet::default(),
			local_selectors: HashSet::default(),
			local_specifiers: HashSet::default(),
			nodes: Nodes::default(),
			principal,
			remote_process_goals: HashMap::default(),
			remote_roots: HashSet::default(),
			remote_selectors: HashMap::default(),
			runner: arg.runner.is_some(),
			selector_ancestors: BTreeMap::new(),
		};

		// Retain verification paths independently of the graph's proven edges.
		for root in arg.get.iter().map(|root| &root.node).chain(&arg.roots) {
			if root.ancestors.is_empty() {
				continue;
			}
			match &root.node {
				tg::Selector::Id(id) => {
					graph.ancestors.insert(id.clone(), root.ancestors.clone());
				},
				tg::Selector::Specifier(specifier) => {
					graph
						.selector_ancestors
						.insert(specifier.clone(), root.ancestors.clone());
				},
			}
		}

		// Combine duplicate roots before either side starts the traversal.
		for root in &arg.get {
			if let (tg::Selector::Id(id), tg::Availability::Process(goal)) =
				(&root.node.node, &root.availability)
			{
				let subject = root
					.principal
					.as_ref()
					.map_or_else(|| graph.principal.clone(), tg::Principal::to_subject);
				graph.require_local_process(id, &subject, goal);
			}
		}
		for root in &arg.put {
			if !root.node.ancestors.is_empty() {
				graph
					.ancestors
					.insert(root.node.node.clone(), root.node.ancestors.clone());
			}
		}

		graph
	}

	/// Get the subject of the caller.
	#[must_use]
	pub fn principal(&self) -> &tg::authorization::Subject {
		&self.principal
	}

	#[must_use]
	pub fn resource<T: Clone + Into<tg::Id>>(&self, node: T) -> tg::node::Arg<T> {
		let ancestors = self.ancestors(&node.clone().into()).to_vec();
		tg::node::Arg::new(node, ancestors)
	}

	#[must_use]
	pub fn ancestors(&self, id: &tg::Id) -> &[tg::Id] {
		self.ancestors.get(id).map_or(&[], Vec::as_slice)
	}

	#[must_use]
	pub fn checkout_pointers(&self) -> bool {
		self.checkout_pointers
	}

	#[must_use]
	pub fn checkout_files(&self) -> &BTreeMap<tg::blob::Id, Vec<CheckoutFile>> {
		&self.checkout_files
	}

	#[must_use]
	pub fn checkouts(&self) -> &BTreeMap<tg::artifact::Id, Checkout> {
		&self.checkouts
	}

	#[must_use]
	pub fn nodes(&self) -> &Nodes {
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

	#[must_use]
	pub fn checkout_object(&self, object: &tg::object::Id) -> Option<&tg::artifact::Id> {
		self.checkout_objects.get(object)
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

	pub fn mark_get_end_received(&mut self) {
		self.get_end_received = true;
	}

	/// Record a specifier to get, and return whether the peer must be asked for it.
	pub fn insert_local_selector(&mut self, specifier: tg::Specifier) -> bool {
		!self.local_specifiers.contains(&specifier) && self.local_selectors.insert(specifier)
	}

	pub fn insert_remote_root(&mut self, id: tg::Id) {
		self.remote_roots.insert(id);
	}

	/// Forget that the other side had the node or that this side could not send it, because another subject asked for it.
	pub fn reset_node_remote(&mut self, id: &tg::Id) {
		let Some(node) = self.nodes.get_mut(id) else {
			return;
		};
		node.remote_descendants = Descendants::default();
		node.remote_missing = false;
		match &mut node.inner {
			Inner::Database(_) => (),
			Inner::Object(inner) => inner.remote_availability = None,
			Inner::Process(inner) => inner.remote_availability = None,
		}
	}

	pub fn insert_remote_selector(
		&mut self,
		descendants: bool,
		eager: bool,
		process: tg::process::Availability,
		specifier: tg::Specifier,
	) -> bool {
		let Some(request) = self.remote_selectors.get_mut(&specifier) else {
			let request = RemoteSelector {
				descendants,
				eager,
				process,
			};
			self.remote_selectors.insert(specifier, request);

			return true;
		};
		request.descendants |= descendants;
		request.eager |= eager;
		request.process.merge(&process);

		false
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
		if let Some(id) = id {
			self.retain_selector_ancestors(specifier, id);
		}

		true
	}

	pub fn resolve_remote_selector(
		&mut self,
		specifier: &tg::Specifier,
		id: Option<&tg::Id>,
	) -> Option<RemoteSelector> {
		let request = self.remote_selectors.remove(specifier)?;
		if let Some(id) = id {
			self.retain_selector_ancestors(specifier, id);
		}
		Some(request)
	}

	fn retain_selector_ancestors(&mut self, specifier: &tg::Specifier, id: &tg::Id) {
		if let Some(ancestors) = self.selector_ancestors.get(specifier) {
			self.ancestors
				.entry(id.clone())
				.or_insert_with(|| ancestors.clone());
		}
	}

	/// Get whether the sync needs or received the node.
	#[must_use]
	pub fn has_local_node(&self, id: &tg::Id) -> bool {
		self.retained(id) || self.stored(id)
	}

	#[must_use]
	pub fn has_local_selectors(&self) -> bool {
		!self.local_selectors.is_empty()
	}

	#[must_use]
	pub fn has_local_selector(&self, specifier: &tg::Specifier) -> bool {
		self.local_selectors.contains(specifier)
	}

	#[must_use]
	pub fn local_messages(&self) -> Vec<tg::sync::PutNodeMessage> {
		self.nodes
			.values()
			.filter_map(|node| match &node.inner {
				Inner::Database(inner) => inner.message.clone(),
				Inner::Object(_) | Inner::Process(_) => None,
			})
			.collect()
	}

	/// Record a received group, organization, sandbox, secret, tag or user, and the children to get with it.
	pub fn update_node_local_message(
		&mut self,
		message: tg::sync::PutNodeMessage,
		children: &[tg::Id],
	) -> tg::Result<()> {
		let (id, specifier): (tg::Id, _) = match &message {
			tg::sync::PutNodeMessage::Group(message) => {
				(message.id.clone().into(), Some(&message.specifier))
			},
			tg::sync::PutNodeMessage::Object(_) | tg::sync::PutNodeMessage::Process(_) => {
				return Err(tg::error!("invalid sync node kind"));
			},
			tg::sync::PutNodeMessage::Organization(message) => {
				(message.id.clone().into(), Some(&message.specifier))
			},
			tg::sync::PutNodeMessage::Sandbox(message) => (message.id.clone().into(), None),
			tg::sync::PutNodeMessage::Secret(message) => {
				(message.id.clone().into(), Some(&message.specifier))
			},
			tg::sync::PutNodeMessage::Tag(message) => {
				(message.id.clone().into(), Some(&message.specifier))
			},
			tg::sync::PutNodeMessage::User(message) => {
				(message.id.clone().into(), Some(&message.specifier))
			},
		};
		let index = self.nodes.ensure(id);
		if self.nodes[index].transferred {
			return Err(tg::error!("received the node more than once"));
		}
		self.local_specifiers.extend(specifier.cloned());
		let mut indices = Vec::with_capacity(children.len());
		let mut seen = HashSet::<usize, fnv::FnvBuildHasher>::default();
		for child in children {
			let child = self.nodes.ensure(child.clone());
			if seen.insert(child) {
				self.insert_local_edge(Parent::Node(index), child);
				indices.push(child);
			}
		}
		let node = &mut self.nodes[index];
		node.children = Some(indices);
		node.transferred = true;
		node.inner.unwrap_database_mut().message = Some(message);
		self.propagate_local();

		Ok(())
	}

	/// Record a request from the other side for the node, and get what this side must do for it.
	pub fn update_node_remote(&mut self, id: &tg::Id, arg: UpdateNodeRemoteArg) -> RemoteAction {
		let UpdateNodeRemoteArg {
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
		let action = RemoteAction { descendants, send };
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

	/// Record what the other side already has.
	pub fn update_node_remote_available(&mut self, id: &tg::Id, availability: &tg::Availability) {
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
		self.propagate_local();
		self.propagate_process_remote_availability([index]);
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

	#[must_use]
	pub fn node_remote_missing(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| node.remote_missing)
	}

	#[must_use]
	pub fn node_remote_sent(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| node.remote_sent)
	}

	pub fn update_node_remote_sent(&mut self, id: &tg::Id) {
		let index = self.nodes.ensure(id.clone());
		let node = &mut self.nodes[index];
		node.remote_missing = false;
		node.remote_requested = false;
		node.remote_sent = true;
		match &mut node.inner {
			Inner::Database(inner) => inner.remote_selectors.clear(),
			Inner::Object(_) => (),
			Inner::Process(inner) => {
				inner.remote_availability.get_or_insert_default();
			},
		}
	}

	/// Record that this side cannot send the node, and get the selectors that requested it.
	pub fn update_node_remote_missing(&mut self, id: &tg::Id) -> BTreeSet<tg::Selector<tg::Id>> {
		let index = self.nodes.ensure(id.clone());
		let node = &mut self.nodes[index];
		node.remote_missing = true;
		node.remote_requested = false;
		let mut selectors = match &mut node.inner {
			Inner::Database(inner) => std::mem::take(&mut inner.remote_selectors),
			Inner::Object(_) | Inner::Process(_) => BTreeSet::new(),
		};
		if selectors.is_empty() {
			selectors.insert(tg::Selector::Id(id.clone()));
		}

		selectors
	}

	pub fn update_object_local(&mut self, id: &tg::object::Id, arg: UpdateObjectLocalArg) {
		let UpdateObjectLocalArg {
			data,
			marked,
			metadata,
			permissions,
			put,
			storage,
			transferred,
		} = arg;
		let index = self.nodes.ensure(id.clone().into());

		// Collect the children.
		// Input and storage both publish the same immutable edges.
		let children = if let Some(data) = data
			&& self.nodes[index].children.is_none()
		{
			let mut children = BTreeSet::new();
			data.children(&mut children);
			let children: Vec<usize> = children
				.into_iter()
				.map(|child| {
					let child_index = self.nodes.ensure(child.into());
					let parent = Parent::Object(index);
					self.insert_local_edge(parent, child_index);
					child_index
				})
				.collect();
			Some(children)
		} else {
			None
		};

		// Update the node.
		let node = &mut self.nodes[index];
		let inner = node.inner.unwrap_object_mut();

		if let Some(children) = children {
			node.remote_children.extend(children.iter().copied());
			node.children = Some(children);
		}

		if let Some(storage) = storage {
			inner.local_storage.insert(storage);
		}

		if let Some(permissions) = permissions {
			Self::merge_local_permissions(&mut node.local_permissions, permissions);
		}

		if let Some(put) = put {
			inner.put = Some(inner.put.map_or(put, |existing| existing.max(put)));
		}

		if let Some(metadata) = metadata {
			match &mut inner.metadata {
				Some(existing) => existing.merge(&metadata),
				None => inner.metadata = Some(metadata),
			}
		}

		node.marked |= marked;
		node.transferred |= transferred;

		// A runner sends the nodes of its processes, which does not give the runner permission on them.
		if transferred && !self.runner {
			Self::merge_local_permissions(
				&mut node.local_permissions,
				tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::NODE,
				),
			);
		}

		// Settle the consequences of the new facts and edges.
		self.queue_local(index);
		self.propagate_local();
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
				self.insert_checkout_file(
					contents.clone(),
					dependencies,
					id,
					file.executable,
					None,
				);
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
							let data = tg::file::Data::Pointer(pointer.clone());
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
								Some(pointer),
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
		pointer: Option<tg::graph::data::Pointer>,
	) {
		let files = self.checkout_files.entry(contents).or_default();
		let file = CheckoutFile {
			dependencies,
			executable,
			id,
			pointer,
		};
		if !files.contains(&file) {
			files.push(file);
		}
	}

	pub fn update_process_local(&mut self, id: &tg::process::Id, arg: UpdateProcessLocalArg) {
		let UpdateProcessLocalArg {
			children: child_data,
			data,
			marked,
			metadata,
			permissions,
			storage,
			transferred,
		} = arg;
		let index = self.nodes.ensure(id.clone().into());

		// Collect the children.
		let children = child_data.map(|children| {
			let mut child_indices = HashSet::<usize, fnv::FnvBuildHasher>::default();
			children
				.iter()
				.filter_map(|child| {
					let child = child.process.node.clone();
					let child_index = self.nodes.ensure(child.into());
					let parent = Parent::Process(index);
					self.insert_local_edge(parent, child_index);
					child_indices.insert(child_index).then_some(child_index)
				})
				.collect::<Vec<_>>()
		});

		// Collect the objects.
		let objects = if let Some(data) = data {
			let mut objects: Vec<(usize, ObjectKind)> = Vec::new();

			let command_objects = data.command.objects().into_iter().collect::<BTreeSet<_>>();
			let mut error_objects = BTreeSet::new();
			if let Some(error) = &data.error {
				match error {
					tg::Either::Left(error) => error.children(&mut error_objects),
					tg::Either::Right(error) => {
						error_objects.insert(error.clone().into());
					},
				}
			}
			let log_objects = data
				.log
				.iter()
				.map(|log| tg::object::Id::from(log.clone()))
				.collect::<BTreeSet<_>>();
			let mut output_objects = BTreeSet::new();
			if let Some(output) = &data.output {
				output.children(&mut output_objects);
			}

			for (kind, ids) in [
				(ObjectKind::Command, command_objects),
				(ObjectKind::Error, error_objects),
				(ObjectKind::Log, log_objects),
				(ObjectKind::Output, output_objects),
			] {
				for id in ids {
					let object_index = self.nodes.ensure(id.into());
					let parent = Parent::ProcessObject { index, kind };
					self.insert_local_edge(parent, object_index);
					objects.push((object_index, kind));
				}
			}

			Some(objects)
		} else {
			None
		};

		// Update the node.
		let mut inserted_remote_children = Vec::new();
		{
			let node = &mut self.nodes[index];
			let inner = node.inner.unwrap_process_mut();

			if let Some(children) = children {
				for &child in &children {
					if node.remote_children.insert(child) {
						inserted_remote_children.push(child);
					}
				}
				inner.child_data = child_data.map(<[_]>::to_vec);
				node.children = Some(children);
			}

			if let Some(data) = data {
				inner.data = Some(data.clone());
			}

			if let Some(storage) = storage {
				inner.local_storage.insert(storage);
			}

			if let Some(permissions) = permissions {
				Self::merge_local_permissions(&mut node.local_permissions, permissions);
			}

			if let Some(metadata) = metadata {
				match &mut inner.metadata {
					Some(existing) => existing.merge(&metadata),
					None => inner.metadata = Some(metadata),
				}
			}

			if let Some(objects) = objects {
				inner
					.remote_objects
					.extend(objects.iter().map(|(index, kind)| (*index, *kind)));
				inner.objects = Some(objects);
			}

			node.marked |= marked;
			node.transferred |= transferred;
		}

		// Settle the consequences of the new facts and edges.
		self.queue_local(index);
		self.propagate_local();

		// Propagate the remote availability.
		let mut available =
			self.inherit_process_remote_availability(index, &inserted_remote_children);
		available.push(index);
		self.propagate_process_remote_availability(available);
	}

	#[must_use]
	pub fn contains_node(&self, id: &tg::Id) -> bool {
		self.nodes.contains_key(id)
	}

	/// Reopen a missing object with the same goal and a new verification path.
	pub fn retry_object(&mut self, arg: tg::node::Arg<tg::object::Id>) -> tg::Result<(bool, bool)> {
		let id = tg::Id::from(arg.node);
		let Some(node) = self.nodes.get_mut(&id) else {
			return Err(tg::error!(%id, "unexpected object retry"));
		};
		if !node.remote_missing {
			return Err(tg::error!(%id, "the object is not missing"));
		}
		let goal = std::mem::take(&mut node.remote_descendants);
		node.remote_missing = false;
		self.ancestors.insert(id, arg.ancestors);

		Ok((goal.requested, goal.eager))
	}

	#[must_use]
	pub fn get_process_local_availability(
		&self,
		id: &tg::process::Id,
	) -> tg::process::Availability {
		self.nodes
			.get_index_of(&tg::Id::from(id.clone()))
			.map_or_default(|index| self.process_local_availability(index))
	}

	#[must_use]
	pub fn get_object_local_availability(&self, id: &tg::object::Id) -> tg::object::Availability {
		tg::object::Availability {
			subtree: self
				.nodes
				.get_index_of(&tg::Id::from(id.clone()))
				.is_some_and(|index| self.object_local_available(index)),
		}
	}

	#[must_use]
	pub fn get_object_local_metadata(&self, id: &tg::object::Id) -> Option<tg::object::Metadata> {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.and_then(|node| node.inner.unwrap_object_ref().metadata.clone())
	}

	pub fn set_changed(&mut self, changed: tokio::sync::mpsc::WeakUnboundedSender<Vec<tg::Id>>) {
		self.changed = Some(changed);
	}

	/// Return whether `node` is reachable from `root` through edges authorized by `root_permissions` and proven in this graph.
	#[must_use]
	pub fn is_descendant(
		&self,
		root: &tg::Id,
		node: &tg::Id,
		root_permissions: Option<tg::authorization::permission::Set>,
	) -> bool {
		use tg::authorization::permission::{Set, object, process::Permission};
		let (Some(start), Some(end)) =
			(self.nodes.get_index_of(node), self.nodes.get_index_of(root))
		else {
			return false;
		};
		if !self.nodes[end].has_local_proof() {
			return false;
		}
		if start == end {
			return true;
		}

		// Check the permissions that limit the path before walking the parents.
		let process = match root_permissions {
			None => None,
			Some(Set::Object(set))
				if root.kind().is_object() && set.contains(object::Set::SUBTREE) =>
			{
				None
			},
			Some(Set::Process(set)) if root.kind() == tg::id::Kind::Process => {
				if !node.kind().is_object()
					&& !set
						.iter()
						.any(|p| p != Permission::Parent && p == p.to_subtree())
				{
					return false;
				}
				Some(set)
			},
			_ => return false,
		};

		// Cross from an object to a process only through a field covered by the permission.
		let mut visited = HashSet::new();
		let mut stack = vec![start];
		while let Some(index) = stack.pop() {
			if !visited.insert(index) {
				continue;
			}
			let Some((_, entry)) = self.nodes.get_index(index) else {
				continue;
			};
			for edge in &entry.parents {
				let parent = match edge {
					Parent::Node(_) => continue,
					Parent::Object(index) | Parent::Process(index) => *index,
					Parent::ProcessObject { index, kind } => {
						if root.kind() != tg::id::Kind::Process {
							continue;
						}
						let field = match kind {
							ObjectKind::Command => Permission::NodeCommandObjects,
							ObjectKind::Error => Permission::NodeErrorObjects,
							ObjectKind::Log => Permission::NodeLogObjects,
							ObjectKind::Output => Permission::NodeOutputObjects,
						};
						let needed = if *index == end {
							field
						} else {
							field.to_subtree()
						};
						if process.is_some_and(|set| !set.iter().any(|p| p.implies(needed))) {
							continue;
						}
						*index
					},
				};
				if parent == end {
					return true;
				}
				if self.nodes[parent].has_local_proof() {
					stack.push(parent);
				}
			}
		}
		false
	}

	/// Get the nodes whose changes can affect the result of `verify`.
	#[must_use]
	pub fn verify_nodes(
		&self,
		arg: &tangram_server_core::sync::service::VerifyArg,
	) -> BTreeSet<tg::Id> {
		let mut nodes = std::iter::once(&arg.node)
			.chain(&arg.root)
			.cloned()
			.collect::<BTreeSet<_>>();
		let (Some(root), Some(_)) = (&arg.root, arg.root_permissions) else {
			return nodes;
		};

		// The path from the root can grow from any ancestor that is already known.
		let mut visited = HashSet::<usize, fnv::FnvBuildHasher>::default();
		let mut stack = Vec::from_iter(self.nodes.get_index_of(&arg.node));
		while let Some(index) = stack.pop() {
			if !visited.insert(index) {
				continue;
			}
			let (id, node) = self.nodes.get_index(index).unwrap();
			nodes.insert(id.clone());
			if id != root {
				let parents = node
					.parents
					.iter()
					.filter(|parent| !matches!(parent, Parent::Node(_)));
				stack.extend(parents.map(Parent::index));
			}
		}

		nodes
	}

	/// Get the permissions and storage that a subject has on a node, or `None` if they do not satisfy the request yet.
	pub fn verify(
		&self,
		arg: &tangram_server_core::sync::service::VerifyArg,
		now: i64,
	) -> tg::Result<Option<tangram_server_core::sync::service::Output>> {
		use tg::authorization::permission::Set;
		arg.validate()?;
		let subject = arg
			.principal
			.as_ref()
			.map_or_else(|| self.principal.clone(), tg::Principal::to_subject);
		let mut permissions = self.permissions(&arg.node, &subject, now);

		// The permissions on the root can also cover the node.
		if let Some(root) = &arg.root
			&& !permissions.contains(arg.permissions)
		{
			let scope = arg
				.root_permissions
				.unwrap_or_else(|| Self::goal_permissions(root, true));
			let covered = self.permissions(root, &subject, now).contains(scope)
				&& (arg.root_permissions.is_none()
					|| self.is_descendant(root, &arg.node, arg.root_permissions));
			if covered && *root == arg.node {
				permissions.insert(scope);
			} else if covered && let Set::Process(_) = permissions {
				for permission in scope.iter() {
					if let tg::authorization::Permission::Process(permission) = permission
						&& permission == permission.to_subtree()
					{
						permissions.insert(Set::from_permission(
							tg::authorization::Permission::Process(permission),
						));
					}
				}
				permissions = Self::normalize_permissions(permissions);
			} else if covered {
				permissions.insert(Self::goal_permissions(&arg.node, true));
			}
		}

		// An empty request still waits for the node to enter the graph.
		if arg.root.is_none() && !self.contains_node(&arg.node) {
			return Ok(None);
		}
		let output = Self::verified_output(permissions, self.storage(&arg.node))?;

		Ok(output.satisfies(arg).then_some(output))
	}

	fn verified_output(
		permissions: tg::authorization::permission::Set,
		storage: tg::storage::Set,
	) -> tg::Result<tangram_server_core::sync::service::Output> {
		use {
			tangram_server_core::sync::service::{ObjectOutput, Output, ProcessOutput},
			tg::authorization::permission::Set,
		};
		let output = match (permissions, storage) {
			(Set::Object(permissions), tg::storage::Set::Object(storage)) => {
				Output::Object(ObjectOutput {
					entries: Vec::new(),
					permissions,
					storage,
				})
			},
			(Set::Process(permissions), tg::storage::Set::Process(storage)) => {
				Output::Process(ProcessOutput {
					entries: Vec::new(),
					permissions,
					storage,
				})
			},
			_ => return Err(tg::error!("expected an object or process")),
		};

		Ok(output)
	}

	/// Record permissions and storage that were proven outside of this sync.
	pub fn update_verified(
		&mut self,
		id: &tg::Id,
		subject: &tg::authorization::Subject,
		permissions: tg::authorization::permission::Set,
		storage: tg::storage::Set,
		expires: i64,
	) {
		let caller = *subject == self.principal;
		let local = caller.then_some(permissions);
		match storage {
			tg::storage::Set::Object(storage) => {
				let arg = UpdateObjectLocalArg {
					permissions: local,
					storage: Some(storage),
					..Default::default()
				};
				self.update_object_local(&id.clone().try_into().unwrap(), arg);
			},
			tg::storage::Set::Process(storage) => {
				let arg = UpdateProcessLocalArg {
					permissions: local,
					storage: Some(storage),
					..Default::default()
				};
				self.update_process_local(&id.clone().try_into().unwrap(), arg);
			},
		}
		if !caller {
			self.update_permissions(id, subject, permissions, expires);
		}
	}

	pub fn set_subtree_enqueued(&mut self, id: &tg::Id) {
		self.nodes
			.get_mut(id)
			.unwrap()
			.inner
			.unwrap_object_mut()
			.subtree_enqueued = true;
	}

	pub fn update_local_permissions(
		&mut self,
		id: &tg::Id,
		permissions: tg::authorization::permission::Set,
	) {
		let index = self.nodes.ensure(id.clone());
		Self::merge_local_permissions(&mut self.nodes[index].local_permissions, permissions);
		self.queue_local(index);
		self.propagate_local();
	}

	/// Whether the other side can ask for anything else.
	#[must_use]
	pub fn end_remote(&self) -> bool {
		self.get_end_received && self.remote_selectors.is_empty()
	}

	/// Get the permissions that the caller has been proven to have on the node.
	#[must_use]
	pub fn local_permissions(&self, id: &tg::Id) -> tg::authorization::permission::Set {
		self.nodes
			.get(id)
			.and_then(|node| node.local_permissions)
			.unwrap_or_else(|| match id.kind() {
				tg::id::Kind::Process => tg::authorization::permission::Set::Process(
					tg::authorization::permission::process::Set::empty(),
				),
				_ => tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::empty(),
				),
			})
	}

	/// Add the permissions that the others imply.
	#[must_use]
	pub fn normalize_permissions(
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

	fn object_local_available(&self, index: usize) -> bool {
		self.nodes
			.get_index(index)
			.and_then(|(_, node)| {
				node.inner
					.try_unwrap_object_ref()
					.ok()?
					.local_availability
					.as_ref()
			})
			.is_some_and(|availability| availability.subtree)
	}

	fn process_local_availability(&self, index: usize) -> tg::process::Availability {
		self.nodes
			.get_index(index)
			.and_then(|(_, node)| {
				node.inner
					.try_unwrap_process_ref()
					.ok()?
					.local_availability
					.clone()
			})
			.unwrap_or_default()
	}

	#[must_use]
	pub fn compute_object_availability(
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

	fn propagate_process_remote_availability(&mut self, indices: impl IntoIterator<Item = usize>) {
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

	#[must_use]
	pub fn process_availability_for_child(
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

	fn normalize_process_availability(availability: &mut tg::process::Availability) {
		availability.node_command_objects |= availability.subtree_command_objects;
		availability.node_error_objects |= availability.subtree_error_objects;
		availability.node_log_objects |= availability.subtree_log_objects;
		availability.node_output_objects |= availability.subtree_output_objects;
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
	pub fn index(&self) -> usize {
		match self {
			Self::Node(index)
			| Self::Object(index)
			| Self::Process(index)
			| Self::ProcessObject { index, .. } => *index,
		}
	}
}

impl Node {
	fn for_id(id: &tg::Id) -> Self {
		let inner = match id.kind() {
			tg::id::Kind::Group
			| tg::id::Kind::Organization
			| tg::id::Kind::Sandbox
			| tg::id::Kind::Secret
			| tg::id::Kind::Tag
			| tg::id::Kind::User => Inner::Database(DatabaseNode::default()),
			tg::id::Kind::Process => Inner::Process(ProcessNode::default()),
			kind if kind.is_object() => Inner::Object(ObjectNode::default()),
			_ => unreachable!(),
		};

		Self {
			children: None,
			inner,
			local_permissions: None,
			marked: false,
			parents: IndexSet::default(),
			propagated_permissions: None,
			remote_children: HashSet::default(),
			remote_descendants: Descendants::default(),
			remote_missing: false,
			remote_requested: false,
			remote_sent: false,
			subjects: None,
			transferred: false,
		}
	}

	#[must_use]
	pub fn children(&self) -> Option<&Vec<usize>> {
		self.children.as_ref()
	}

	#[must_use]
	pub fn inner(&self) -> &Inner {
		&self.inner
	}

	#[must_use]
	pub fn marked(&self) -> bool {
		self.marked
	}

	#[must_use]
	pub fn parents(&self) -> &IndexSet<Parent, fnv::FnvBuildHasher> {
		&self.parents
	}

	fn has_local_proof(&self) -> bool {
		self.transferred
			|| self
				.local_permissions
				.is_some_and(|permissions| !permissions.is_empty())
	}
}

impl ObjectNode {
	#[must_use]
	pub fn subtree_enqueued(&self) -> bool {
		self.subtree_enqueued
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
	pub fn metadata(&self) -> Option<&tg::object::Metadata> {
		self.metadata.as_ref()
	}

	#[must_use]
	pub fn put(&self) -> Option<[u8; 16]> {
		self.put
	}
}

impl ProcessNode {
	#[must_use]
	pub fn child_data(&self) -> Option<&[tg::process::data::Child]> {
		self.child_data.as_deref()
	}

	#[must_use]
	pub fn data(&self) -> Option<&tg::process::Data> {
		self.data.as_ref()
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
	pub fn metadata(&self) -> Option<&tg::process::Metadata> {
		self.metadata.as_ref()
	}

	#[must_use]
	pub fn objects(&self) -> Option<&Vec<(usize, ObjectKind)>> {
		self.objects.as_ref()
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

impl petgraph::visit::GraphBase for Graph {
	type EdgeId = (usize, usize);

	type NodeId = usize;
}

impl<'a> petgraph::visit::IntoNodeIdentifiers for &'a Graph {
	type NodeIdentifiers = Box<dyn Iterator<Item = usize> + 'a>;

	fn node_identifiers(self) -> Self::NodeIdentifiers {
		(0..self.nodes.bound())
			.filter(|index| {
				self.nodes.get_index(*index).is_some() && Some(*index) != self.cleaner.retiring
			})
			.boxed()
	}
}

impl petgraph::visit::NodeIndexable for Graph {
	fn node_bound(&self) -> usize {
		self.nodes.bound()
	}

	fn to_index(&self, id: Self::NodeId) -> usize {
		id
	}

	fn from_index(&self, index: usize) -> Self::NodeId {
		index
	}
}

impl<'a> petgraph::visit::IntoNeighbors for &'a Graph {
	type Neighbors = Box<dyn Iterator<Item = usize> + 'a>;

	fn neighbors(self, id: Self::NodeId) -> Self::Neighbors {
		let node = &self.nodes[id];
		let objects = match &node.inner {
			Inner::Process(inner) => inner.objects.as_deref().unwrap_or_default(),
			Inner::Database(_) | Inner::Object(_) => &[],
		};
		node.children
			.iter()
			.flatten()
			.chain(objects.iter().map(|(index, _)| index))
			.copied()
			.boxed()
	}
}

impl<'a> petgraph::visit::IntoNeighborsDirected for &'a Graph {
	type NeighborsDirected = Box<dyn Iterator<Item = usize> + 'a>;

	fn neighbors_directed(
		self,
		id: Self::NodeId,
		direction: petgraph::Direction,
	) -> Self::NeighborsDirected {
		match direction {
			petgraph::Direction::Outgoing => self.neighbors(id),
			petgraph::Direction::Incoming => {
				self.nodes[id].parents.iter().map(Parent::index).boxed()
			},
		}
	}
}

impl petgraph::visit::Visitable for Graph {
	type Map = HashSet<Self::NodeId>;

	fn visit_map(&self) -> Self::Map {
		HashSet::with_capacity(self.nodes.len())
	}

	fn reset_map(&self, map: &mut Self::Map) {
		map.clear();
		map.reserve(self.nodes.len());
	}
}
