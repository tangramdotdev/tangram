use {
	super::{Graph, Inner, ObjectKind, Parent, get, scope},
	std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
	tangram_client::{
		self as tg,
		authorization::{
			Subject,
			permission::{Set, object, process},
		},
	},
};

/// The nodes that the graph no longer needs, and when the rest expire.
#[derive(Default)]
pub(super) struct Cleaner {
	expirations: BTreeSet<(i64, usize, Subject)>,
	generation: u64,
	linger: VecDeque<(i64, tg::Id)>,
	released: VecDeque<(usize, u64)>,
	pub(super) retiring: Option<usize>,
	pub(super) scopes: Vec<scope::Release>,
}

/// The state of a node for each subject that needs it.
#[derive(Clone, Debug, Default)]
pub(super) struct Subjects {
	dirty: bool,
	finished: BTreeMap<Subject, tg::process::Availability>,
	generation: u64,

	/// What the subjects that do not have the node yet need from it.
	pub(super) gets: BTreeMap<Subject, get::Get>,

	pending_children: BTreeMap<Subject, BTreeSet<usize>>,
	pending_parents: BTreeMap<Subject, BTreeSet<usize>>,
	permissions: BTreeMap<Subject, (Set, i64)>,
	reads: usize,
	pub(super) references: usize,

	/// What the peer still has to answer. Only the messages of a runner name a subject.
	pub(super) requested: BTreeMap<Option<Subject>, get::Requested>,

	pub(super) scopes: BTreeMap<Subject, scope::Scope>,

	/// The subject that is transferring the node, and the ones that wait for it.
	pub(super) transfer: Option<get::Transfer>,
}

/// A child that a subject still needs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Child {
	pub id: tg::Id,
	pub increased: bool,

	/// The permissions that the subject has on the child through this parent.
	pub permissions: Set,
}

/// The nodes to revisit after a subject finished with a node.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Finished {
	/// The children that the subject no longer needs through any parent.
	pub orphans: Vec<tg::Id>,

	/// The parents that were only waiting for this node, or every parent if the node failed.
	pub parents: Vec<tg::Id>,
}

impl Graph {
	pub(super) fn retain(&mut self, id: &tg::Id) {
		let index = self.nodes.ensure(id.clone());
		let subjects = self.nodes[index].subjects.get_or_insert_default();
		if subjects.references == 0 {
			self.cleaner.generation += 1;
			subjects.generation = self.cleaner.generation;
		}
		subjects.references += 1;
	}

	pub(super) fn release(&mut self, id: &tg::Id) {
		let index = self.nodes.get_index_of(id).unwrap();
		self.subjects_mut(index).references -= 1;
		self.release_if_unused(index);
	}

	fn release_if_unused(&mut self, index: usize) {
		let node = &mut self.nodes[index];
		let subjects = node.subjects.get_or_insert_default();
		if subjects.references == 0 && node.parents.is_empty() {
			self.cleaner
				.released
				.push_back((index, subjects.generation));
		}
	}

	/// Retain a node that a read waits for.
	pub fn retain_read(&mut self, id: &tg::Id) {
		self.retain(id);
		let index = self.nodes.get_index_of(id).unwrap();
		self.subjects_mut(index).reads += 1;
	}

	pub fn release_read(&mut self, id: &tg::Id) {
		let index = self.nodes.get_index_of(id).unwrap();
		self.subjects_mut(index).reads -= 1;
		self.release(id);
	}

	/// Whether a read waits for the node.
	pub(super) fn has_reads(&self, id: &tg::Id) -> bool {
		self.subjects(id).is_some_and(|subjects| subjects.reads > 0)
	}

	/// Whether a subject needs the node or a root names it.
	#[must_use]
	pub fn retained(&self, id: &tg::Id) -> bool {
		self.nodes
			.get(id)
			.and_then(|node| node.subjects.as_ref())
			.is_some_and(|subjects| subjects.references > 0)
	}

	pub(super) fn linger(&mut self, id: tg::Id, until: i64) {
		self.cleaner.linger.push_back((until, id));
	}

	// Count each edge, subject and queued release separately, including for wide directories.
	pub fn clean(&mut self, now: i64, capacity: usize, budget: usize) -> bool {
		for _ in 0..budget {
			if self.release_scope_child() {
				continue;
			}
			if let Some(index) = self.cleaner.retiring {
				if let Some((parent, child)) = self.nodes[index].pop_child(index) {
					// An object can have several fields of one process as its parent.
					self.nodes[child].parents.swap_remove(&parent);
					self.release_if_unused(child);
				} else if let Some((subject, (_, expires))) =
					self.subjects_mut(index).permissions.pop_first()
				{
					self.cleaner.expirations.remove(&(expires, index, subject));
				} else {
					self.nodes.recycle(index);
					self.cleaner.retiring = None;
				}
			} else if let Some((index, generation)) = self.cleaner.released.pop_front() {
				if let Some((id, node)) = self.nodes.get_index(index)
					&& node.parents.is_empty()
					&& !node.remote_descendants.requested
					&& !node.remote_sent
					&& !node.remote_root
					&& node.subjects.as_ref().is_some_and(|subjects| {
						subjects.generation == generation
							&& subjects.references == 0
							&& subjects.requested.is_empty()
					}) {
					let id = id.clone();
					self.local_process_goals.remove(&id);
					self.remote_process_goals.remove(&id);
					self.cleaner.retiring = self.nodes.detach(&id);
				}
			} else if self
				.cleaner
				.expirations
				.first()
				.is_some_and(|(end, _, _)| now >= *end)
			{
				let (_, index, subject) = self.cleaner.expirations.pop_first().unwrap();
				self.subjects_mut(index).permissions.remove(&subject);
			} else if self
				.cleaner
				.linger
				.front()
				.is_some_and(|(until, _)| *until <= now || self.cleaner.linger.len() > capacity)
			{
				let (_, id) = self.cleaner.linger.pop_front().unwrap();
				self.release(&id);
			} else {
				return false;
			}
		}
		true
	}

	/// Record the children that the subject still needs, and return them. A permitted subject can read everything below the node, so it does not need the descendants that were already transferred.
	pub(super) fn require_children(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		permitted: bool,
		now: i64,
	) -> Vec<Child> {
		let index = self.nodes.get_index_of(id).unwrap();
		let (children, goal) = self.needed_children(index, subject, now);

		// Visit the children when this node is indexed, because a skipped child may still need its write.
		if !children.is_empty() {
			self.subjects_mut(index).dirty = true;
		}

		let mut output = Vec::new();
		let mut seen = HashSet::<usize, fnv::FnvBuildHasher>::default();
		for child in children {
			if !seen.insert(child) {
				continue;
			}
			let id = self.nodes.get_index(child).unwrap().0.clone();
			let increased = self.require_local_process(&id, subject, &goal);
			if self.available(&id, subject, true, now)
				|| (permitted && self.descendants_transferred(&id))
			{
				continue;
			}
			self.subjects_mut(child)
				.pending_parents
				.entry(subject.clone())
				.or_default()
				.insert(index);
			self.subjects_mut(index)
				.pending_children
				.entry(subject.clone())
				.or_default()
				.insert(child);
			let permissions = if permitted {
				Self::permissions_for_goal(&id, &goal)
			} else {
				Self::empty_permissions(&id)
			};
			output.push(Child {
				id,
				increased,
				permissions,
			});
		}

		output
	}

	/// Get the children that the node's goal covers and the subject does not have, and the goal for the processes among them.
	fn needed_children(
		&self,
		index: usize,
		subject: &Subject,
		now: i64,
	) -> (Vec<usize>, tg::process::Availability) {
		let (id, node) = self.nodes.get_index(index).unwrap();
		let children = node.children.clone().unwrap_or_default();
		let goal = self.subject_process_goal(id, subject);
		let Inner::Process(inner) = &node.inner else {
			return (children, goal);
		};
		let permissions = self.permissions(id, subject, now);
		let available = Self::compute_process_availability_from_permissions(
			inner.local_storage,
			Some(permissions),
		);

		// Only the subtree requirements apply to the children.
		let child_goal = Self::process_availability_for_child(&goal);
		let mut needed = if Self::process_available(&available, &child_goal) {
			Vec::new()
		} else {
			children
		};
		let objects = inner.objects.iter().flatten();
		needed.extend(objects.filter_map(|(child, kind)| {
			let needed = match kind {
				ObjectKind::Command => goal.node_command_objects && !available.node_command_objects,
				ObjectKind::Error => goal.node_error_objects && !available.node_error_objects,
				ObjectKind::Log => goal.node_log_objects && !available.node_log_objects,
				ObjectKind::Output => goal.node_output_objects && !available.node_output_objects,
			};
			needed.then_some(*child)
		}));

		(needed, child_goal)
	}

	pub(super) fn subjects_mut(&mut self, index: usize) -> &mut Subjects {
		self.nodes[index].subjects.get_or_insert_default()
	}

	pub(super) fn pending_children(&self, id: &tg::Id, subject: &Subject) -> Vec<tg::Id> {
		let children = self
			.subjects(id)
			.and_then(|subjects| subjects.pending_children.get(subject));
		self.ids(children)
	}

	pub(super) fn has_pending_children(&self, id: &tg::Id, subject: &Subject) -> bool {
		self.subjects(id)
			.is_some_and(|subjects| subjects.pending_children.contains_key(subject))
	}

	pub(super) fn pending_parents(&self, id: &tg::Id, subject: &Subject) -> Vec<tg::Id> {
		let parents = self
			.subjects(id)
			.and_then(|subjects| subjects.pending_parents.get(subject));
		self.ids(parents)
	}

	pub(super) fn subjects(&self, id: &tg::Id) -> Option<&Subjects> {
		self.nodes.get(id)?.subjects.as_deref()
	}

	fn ids(&self, indices: Option<&BTreeSet<usize>>) -> Vec<tg::Id> {
		indices
			.into_iter()
			.flatten()
			.map(|&index| self.nodes.get_index(index).unwrap().0.clone())
			.collect()
	}

	/// Remove the edges to the children and the parents through which a subject waits, and get the nodes to revisit. Only visit parents that wait for this subject, even when many subjects share the node.
	pub(super) fn finish_children(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		success: bool,
	) -> Finished {
		let index = self.nodes.get_index_of(id).unwrap();
		let mut output = Finished::default();

		// A node can finish before its children, because it became available another way or because one of them failed.
		if let Some(children) = self.subjects_mut(index).pending_children.remove(subject) {
			for child in children {
				let pending = &mut self.subjects_mut(child).pending_parents;
				let parents = pending.get_mut(subject).unwrap();
				parents.remove(&index);
				if parents.is_empty() {
					pending.remove(subject);
					output
						.orphans
						.push(self.nodes.get_index(child).unwrap().0.clone());
				}
			}
		}
		if let Some(parents) = self.subjects_mut(index).pending_parents.remove(subject) {
			for parent in parents {
				let pending = &mut self.subjects_mut(parent).pending_children;
				let children = pending.get_mut(subject).unwrap();
				children.remove(&index);
				let empty = children.is_empty();
				if empty {
					pending.remove(subject);
				}
				if !success || empty {
					output
						.parents
						.push(self.nodes.get_index(parent).unwrap().0.clone());
				}
			}
		}
		if let Some(goals) = self.local_process_goals.get_mut(id) {
			goals.remove(subject);
		}
		self.release(id);

		output
	}

	/// Whether this connection transferred the node.
	#[must_use]
	pub fn transferred(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| node.transferred)
	}

	/// Whether this connection transferred the node and everything below it. This does not give any subject permission on it.
	pub(super) fn descendants_transferred(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| match &node.inner {
			Inner::Object(inner) => inner.state.descendants_transferred,
			Inner::Database(_) | Inner::Process(_) => false,
		})
	}

	/// Record the permissions that a subject has on the node. The permissions of the caller last as long as the sync.
	pub fn update_permissions(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		permissions: Set,
		expires: i64,
	) {
		if *subject == self.principal {
			self.update_local_permissions(id, permissions);
			return;
		}
		let index = self.nodes.ensure(id.clone());
		let subjects = self.nodes[index].subjects.get_or_insert_default();
		let mut permissions = Self::normalize_permissions(permissions);
		if let Some((previous, until)) = subjects.permissions.get(subject) {
			if previous.contains(permissions) && *until >= expires {
				return;
			}
			permissions.insert(*previous);
			self.cleaner
				.expirations
				.remove(&(*until, index, subject.clone()));
		}
		self.cleaner
			.expirations
			.insert((expires, index, subject.clone()));
		subjects
			.permissions
			.insert(subject.clone(), (permissions, expires));
		self.queue_local(index);
		self.propagate_local();
	}

	/// Get the permissions that a subject has been proven to have on the node.
	#[must_use]
	pub fn permissions(&self, id: &tg::Id, subject: &Subject, now: i64) -> Set {
		if *subject == self.principal {
			return self.local_permissions(id);
		}
		self.subjects(id)
			.and_then(|subjects| subjects.permissions.get(subject))
			.filter(|(_, until)| now < *until)
			.map_or_else(|| Self::empty_permissions(id), |(set, _)| *set)
	}

	/// Whether the condition of an entry holds, so that the subject has what it needs from the node.
	pub(super) fn delegated(
		&self,
		id: &tg::Id,
		subject: &Subject,
		descendants: bool,
		entry: &tangram_cache::permission::Entry,
		now: i64,
	) -> bool {
		let Some(condition) = &entry.condition else {
			return false;
		};
		let required = self.required_permissions(id, subject, descendants);
		if now >= entry.expires_at
			|| !required
				.iter()
				.all(|permission| entry.authorizes(permission))
		{
			return false;
		}

		// A root contains the node, so the node is stored if the whole root is.
		if let Some(root) = &condition.root
			&& self.available(&root.clone().into(), &condition.subject, true, now)
		{
			return true;
		}

		self.stored_for(id, subject, descendants)
			&& self
				.permissions(id, &condition.subject, now)
				.contains(required)
	}

	#[must_use]
	pub fn empty_permissions(id: &tg::Id) -> Set {
		match id.kind() {
			tg::id::Kind::Process => Set::Process(process::Set::empty()),
			_ => Set::Object(object::Set::empty()),
		}
	}

	/// Get the permissions that an object needs, or that a process needs without a goal.
	#[must_use]
	pub fn goal_permissions(id: &tg::Id, descendants: bool) -> Set {
		if id.kind() == tg::id::Kind::Process {
			return Set::Process(process::Set::NODE);
		}
		let mut set = object::Set::NODE;
		if descendants {
			set.insert(object::Set::SUBTREE);
		}
		Set::Object(set)
	}

	/// Get the permissions that cover a node and the parts of it that the goal needs.
	#[must_use]
	pub fn permissions_for_goal(id: &tg::Id, goal: &tg::process::Availability) -> Set {
		if id.kind() == tg::id::Kind::Process {
			return Self::process_goal_permissions(goal);
		}
		Self::goal_permissions(id, true)
	}

	/// Get the permissions that a subject needs for the node to be available.
	#[must_use]
	pub fn required_permissions(&self, id: &tg::Id, subject: &Subject, descendants: bool) -> Set {
		if descendants {
			return Self::permissions_for_goal(id, &self.subject_process_goal(id, subject));
		}
		Self::goal_permissions(id, false)
	}

	/// Get the storage that a subject needs for the node to be available.
	#[must_use]
	pub fn required_storage(
		&self,
		id: &tg::Id,
		subject: &Subject,
		descendants: bool,
	) -> tg::storage::Set {
		if id.kind() == tg::id::Kind::Process {
			let goal = if descendants {
				self.subject_process_goal(id, subject)
			} else {
				tg::process::Availability::default()
			};
			return tg::storage::Set::Process(Self::process_goal_storage(&goal));
		}
		let mut storage = tg::object::storage::Set::NODE;
		if descendants {
			storage.insert(tg::object::storage::Set::SUBTREE);
		}
		tg::storage::Set::Object(storage)
	}

	/// Get the storage of an object or a process.
	#[must_use]
	pub fn storage(&self, id: &tg::Id) -> tg::storage::Set {
		match self.nodes.get(id).map(|node| &node.inner) {
			Some(Inner::Object(inner)) => tg::storage::Set::Object(inner.local_storage),
			Some(Inner::Process(inner)) => tg::storage::Set::Process(inner.local_storage),
			Some(Inner::Database(_)) | None if id.kind() == tg::id::Kind::Process => {
				tg::storage::Set::Process(tg::process::storage::Set::empty())
			},
			Some(Inner::Database(_)) | None => {
				tg::storage::Set::Object(tg::object::storage::Set::empty())
			},
		}
	}

	/// Whether the node is stored and the subject can read it, along with its descendants if they are needed.
	#[must_use]
	pub fn available(&self, id: &tg::Id, subject: &Subject, descendants: bool, now: i64) -> bool {
		if !self.stored(id) {
			return false;
		}
		if matches!(self.nodes[id].inner, Inner::Database(_)) {
			let goal = self.subject_process_goal(id, subject);
			return !descendants
				|| self
					.subjects(id)
					.and_then(|subjects| subjects.finished.get(subject))
					.is_some_and(|finished| Self::process_available(finished, &goal));
		}
		self.stored_for(id, subject, descendants)
			&& self
				.permissions(id, subject, now)
				.contains(self.required_permissions(id, subject, descendants))
	}

	/// Whether everything that the subject needs from the node is stored, without regard to its permissions.
	fn stored_for(&self, id: &tg::Id, subject: &Subject, descendants: bool) -> bool {
		let required = self.required_storage(id, subject, descendants);
		match (self.storage(id), required) {
			(tg::storage::Set::Object(storage), tg::storage::Set::Object(required)) => {
				storage.contains(required)
			},
			(tg::storage::Set::Process(storage), tg::storage::Set::Process(required)) => {
				storage.contains(required)
			},
			_ => false,
		}
	}

	/// Get the parts of the node that are stored and that the subject can read, or `None` for a node that is not an object or a process.
	#[must_use]
	pub fn availability(
		&self,
		id: &tg::Id,
		subject: &Subject,
		now: i64,
	) -> Option<tg::Availability> {
		let permissions = self.permissions(id, subject, now);
		match &self.nodes.get(id)?.inner {
			Inner::Database(_) => None,
			Inner::Object(_) => Some(tg::Availability::Object(tg::object::Availability {
				subtree: self.available(id, subject, true, now),
			})),
			Inner::Process(inner) => {
				let availability = Self::compute_process_availability_from_permissions(
					inner.local_storage,
					Some(permissions),
				);
				Some(tg::Availability::Process(availability))
			},
		}
	}

	/// Whether the node is stored, without regard to any subject.
	#[must_use]
	pub fn stored(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| match &node.inner {
			Inner::Database(inner) => inner.message.is_some(),
			Inner::Object(inner) => inner.local_storage.contains(tg::object::storage::Set::NODE),
			Inner::Process(inner) => inner
				.local_storage
				.contains(tg::process::storage::Set::NODE),
		})
	}

	/// Whether the children of the node are known.
	#[must_use]
	pub fn has_children(&self, id: &tg::Id) -> bool {
		self.nodes.get(id).is_some_and(|node| match &node.inner {
			Inner::Database(inner) => inner.message.is_some(),
			Inner::Object(_) => node.children.is_some(),
			Inner::Process(inner) => inner.data.is_some(),
		})
	}

	/// Record that the subject has the node, along with its descendants if it needs them.
	pub(super) fn complete(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		descendants: bool,
		expires: i64,
	) {
		if !id.kind().is_object() && id.kind() != tg::id::Kind::Process {
			if descendants {
				let goal = self.subject_process_goal(id, subject);
				let index = self.nodes.ensure(id.clone());
				let subjects = self.subjects_mut(index);
				subjects.finished.insert(subject.clone(), goal);
			}
			return;
		}
		let permissions = self.required_permissions(id, subject, descendants);
		let storage = self.required_storage(id, subject, descendants);
		self.update_verified(id, subject, permissions, storage, expires);
	}

	/// Take the received nodes to index for a root, and clear them so that they are only written once.
	pub fn take_marked(&mut self, id: &tg::Id, descendants: bool) -> Vec<tg::Id> {
		let mut stack = vec![id.clone()];
		let mut marked = Vec::new();
		while let Some(id) = stack.pop() {
			let Some(node) = self.nodes.get_mut(&id) else {
				continue;
			};

			// A node that was not transferred can lead to descendants that were.
			let take = std::mem::take(&mut node.marked);
			if descendants {
				let dirty = node
					.subjects
					.as_mut()
					.is_some_and(|subjects| std::mem::take(&mut subjects.dirty));
				if !take && !dirty {
					continue;
				}
				stack.extend(self.children(&id));
			}
			if take {
				marked.push(id);
			}
		}

		marked
	}

	/// Get the children of the node, including the objects of a process.
	#[must_use]
	pub fn children(&self, id: &tg::Id) -> Vec<tg::Id> {
		let node = &self.nodes[id];
		let objects = match &node.inner {
			Inner::Process(inner) => inner.objects.as_deref().unwrap_or_default(),
			Inner::Database(_) | Inner::Object(_) => &[],
		};
		node.children
			.iter()
			.flatten()
			.chain(objects.iter().map(|(index, _)| index))
			.map(|index| self.nodes.get_index(*index).unwrap().0.clone())
			.collect()
	}
}

impl super::Node {
	/// Remove one edge to a child, or return `None` once there are none left.
	fn pop_child(&mut self, index: usize) -> Option<(Parent, usize)> {
		let parent = match self.inner {
			Inner::Database(_) => Parent::Node(index),
			Inner::Object(_) => Parent::Object(index),
			Inner::Process(_) => Parent::Process(index),
		};
		if let Some(child) = self.children.as_mut().and_then(Vec::pop) {
			self.remote_children.remove(&child);
			return Some((parent, child));
		}
		let Inner::Process(inner) = &mut self.inner else {
			return None;
		};
		let (child, kind) = inner.objects.as_mut().and_then(Vec::pop)?;
		inner.remote_objects.remove(&(child, kind));

		Some((Parent::ProcessObject { index, kind }, child))
	}
}

impl Default for Graph {
	fn default() -> Self {
		Self::new(&tg::sync::Arg::default(), false, Subject::Root)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	fn directory(children: &[tg::Id]) -> tg::object::Data {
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

	fn id() -> tg::Id {
		tg::Id::new_uuidv7(tg::id::Kind::Directory)
	}

	fn store(graph: &mut Graph, id: &tg::Id, children: &[tg::Id]) {
		let data = directory(children);
		let update = crate::UpdateObjectLocalArg {
			data: Some(&data),
			marked: true,
			put: Some([1; 16]),
			storage: Some(tg::object::storage::Set::NODE),
			transferred: true,
			..Default::default()
		};
		graph.update_object_local(&id.clone().try_into().unwrap(), update);
	}

	#[test]
	fn linger_expires_or_evicts_the_oldest_reference() {
		let mut graph = Graph::default();
		let ids = [id(), id(), id()];
		for id in &ids {
			graph.retain(id);
			graph.linger(id.clone(), 60);
		}
		assert!(!graph.clean(6, 2, 32));
		assert!(!graph.contains_node(&ids[0]));
		assert!(graph.contains_node(&ids[1]));
		graph.retain(&ids[2]);
		assert!(!graph.clean(60, 2, 32));
		assert!(!graph.contains_node(&ids[1]));
		assert!(graph.contains_node(&ids[2]));
		graph.release(&ids[2]);
		assert!(!graph.clean(60, 2, 32));
		assert!(graph.nodes.is_empty());
	}

	#[test]
	fn cleaning_resumes_and_ignores_old_releases() {
		let mut graph = Graph::default();
		let root = id();
		graph.retain(&root);
		let shared = id();
		graph.retain(&shared);
		let children = std::iter::once(shared.clone())
			.chain((0..100).map(|_| id()))
			.collect::<Vec<_>>();
		let data = directory(&children);
		let update = crate::UpdateObjectLocalArg {
			data: Some(&data),
			..Default::default()
		};
		graph.update_object_local(&root.clone().try_into().unwrap(), update);
		graph.release(&root);
		graph.retain(&root);
		assert!(!graph.clean(0, 0, 2));
		graph.linger(root, 10);
		assert!(!graph.clean(9, 10, 1));
		assert!(graph.clean(10, 10, 5));
		assert_eq!(graph.nodes.len(), 101);
		while graph.clean(10, 10, 8) {}
		assert_eq!(graph.nodes.len(), 1);
		assert!(graph.retained(&shared));
	}

	#[test]
	fn stored_objects_and_indexed_permissions_are_not_transfers() {
		let mut graph = Graph::default();
		let file = id();
		let blob = id();
		graph.retain(&file);
		graph.retain(&blob);
		store(&mut graph, &file, std::slice::from_ref(&blob));
		let blob_id = blob.clone().try_into().unwrap();
		let arg = crate::UpdateObjectLocalArg {
			storage: Some(tg::object::storage::Set::SUBTREE),
			..Default::default()
		};
		graph.update_object_local(&blob_id, arg);
		let subject = Subject::Process(tg::process::Id::new());
		let permissions = Set::Object(object::Set::SUBTREE);
		graph.update_permissions(&blob, &subject, permissions, 10);
		assert!(!graph.descendants_transferred(&file));
		store(&mut graph, &blob, &[]);
		assert!(graph.descendants_transferred(&file));
		for (now, expected) in [(9, true), (10, false), (11, false)] {
			let actual = graph.permissions(&blob, &subject, now);
			assert_eq!(actual.contains(permissions), expected);
		}
	}

	#[test]
	fn a_runner_does_not_gain_the_permissions_of_its_processes() {
		for runner in [None, Some(tg::runner::Id::new())] {
			let expected = runner.is_none();
			let arg = tg::sync::Arg {
				runner,
				..Default::default()
			};
			let mut graph = Graph::new(&arg, false, Subject::Root);
			let id = id();
			store(&mut graph, &id, &[]);
			let permissions = graph.permissions(&id, &Subject::Root, 0);
			assert_eq!(
				permissions.contains(Set::Object(object::Set::NODE)),
				expected
			);
			assert!(graph.transferred(&id));
		}
	}

	#[test]
	fn storing_a_cached_object_again_does_not_count_as_a_transfer() {
		let mut graph = Graph::default();
		let id = id();

		// A checkout stores a cached blob again as a pointer.
		let arg = crate::UpdateObjectLocalArg {
			marked: true,
			storage: Some(tg::object::storage::Set::NODE),
			..Default::default()
		};
		let object = id.clone().try_into().unwrap();
		graph.update_object_local(&object, arg);
		let permissions = graph.permissions(&id, &Subject::Root, 0);
		assert!(!permissions.contains(Set::Object(object::Set::NODE)));
		assert!(!graph.transferred(&id));
		assert!(graph.nodes()[&id].marked());
	}

	#[test]
	fn a_failed_child_fails_every_parent_and_keeps_its_siblings() {
		let mut graph = Graph::default();
		let [left, right, first, second] = [(); 4].map(|()| id());
		let children = [first.clone(), second.clone()];
		for parent in [&left, &right] {
			graph.retain(parent);
			store(&mut graph, parent, &children);
			graph.require_children(parent, &Subject::Root, false, 0);
		}
		graph.retain(&first);
		graph.retain(&second);
		let finished = graph.finish_children(&first, &Subject::Root, false);
		assert_eq!(finished.parents.len(), 2);

		// A sibling has no parents left only after both of them finish.
		let finished = graph.finish_children(&left, &Subject::Root, false);
		assert_eq!(finished.orphans, []);
		let finished = graph.finish_children(&right, &Subject::Root, false);
		assert_eq!(finished.orphans, [second]);
	}
}
