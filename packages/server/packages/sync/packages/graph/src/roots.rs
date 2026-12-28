use {
	super::{Graph, Node, ObjectNode, Parent, push},
	std::{
		collections::{BTreeMap, BTreeSet, VecDeque},
		time::Duration,
	},
	tangram_client::{
		self as tg,
		authorization::{Subject, permission::object::Set},
		object::Id,
	},
};

#[derive(Default)]
pub(super) struct Roots {
	pub(super) available: Option<tokio::sync::mpsc::UnboundedSender<Id>>,
	expirations: BTreeSet<(i64, usize, Subject)>,
	generation: u64,
	linger: VecDeque<(i64, Id)>,
	pub(super) pushes: push::Releases,
	released: VecDeque<(usize, u64)>,
	pub(super) retiring: Option<usize>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Subjects {
	dirty: bool,
	generation: u64,
	independent: Set,
	pending: BTreeMap<Subject, BTreeSet<usize>>,
	permissions: BTreeMap<Subject, (Set, i64)>,
	pub(super) pushes: BTreeMap<Subject, push::Scope>,
	references: usize,
}

impl Graph {
	pub fn set_available(&mut self, sender: tokio::sync::mpsc::UnboundedSender<Id>) {
		self.roots.available = Some(sender);
	}

	pub fn retain(&mut self, id: &Id) {
		let index = self.nodes.ensure(id.clone().into());
		let node = self
			.nodes
			.get_index_mut(index)
			.unwrap()
			.1
			.unwrap_object_mut();
		let subjects = node.subjects.get_or_insert_default();
		if subjects.references == 0 {
			self.roots.generation += 1;
			subjects.generation = self.roots.generation;
		}
		subjects.references += 1;
	}

	pub fn release(&mut self, id: &Id) {
		let index = self.nodes.get_index_of(&id.clone().into()).unwrap();
		let node = self
			.nodes
			.get_index_mut(index)
			.unwrap()
			.1
			.unwrap_object_mut();
		node.subjects.as_mut().unwrap().references -= 1;
		self.release_if_unused(index);
	}

	fn release_if_unused(&mut self, index: usize) {
		let node = self
			.nodes
			.get_index_mut(index)
			.unwrap()
			.1
			.unwrap_object_mut();
		let subjects = node.subjects.get_or_insert_default();
		if subjects.references == 0 && node.parents.is_empty() {
			self.roots.released.push_back((index, subjects.generation));
		}
	}

	pub fn linger(&mut self, id: Id, until: i64) {
		self.roots.linger.push_back((until, id));
	}

	// Count each edge, subject and queued release separately, including for wide directories.
	pub fn clean(&mut self, now: i64, capacity: usize, budget: usize) -> bool {
		for _ in 0..budget {
			if self.release_push_child() {
				continue;
			}
			if let Some(index) = self.roots.retiring {
				let node = self
					.nodes
					.get_index_mut(index)
					.unwrap()
					.1
					.unwrap_object_mut();
				if let Some(child) = node.children.as_mut().and_then(Vec::pop) {
					node.remote_children.remove(&child);
					let child_node = self
						.nodes
						.get_index_mut(child)
						.unwrap()
						.1
						.unwrap_object_mut();
					child_node.parents.swap_remove(&Parent::Object(index));
					self.release_if_unused(child);
				} else if let Some((subject, (_, expires))) =
					node.subjects.as_mut().unwrap().permissions.pop_first()
				{
					self.roots.expirations.remove(&(expires, index, subject));
				} else {
					self.nodes.recycle(index);
					self.roots.retiring = None;
				}
			} else if let Some((index, generation)) = self.roots.released.pop_front() {
				if let Some((id, Node::Object(node))) = self.nodes.get_index(index)
					&& node.parents.is_empty()
					&& node
						.subjects
						.as_ref()
						.is_some_and(|s| s.references == 0 && s.generation == generation)
				{
					let id = id.clone();
					self.roots.retiring = self.nodes.detach(&id);
				}
			} else if self
				.roots
				.expirations
				.first()
				.is_some_and(|(end, _, _)| now >= *end)
			{
				let (_, index, subject) = self.roots.expirations.pop_first().unwrap();
				let node = self
					.nodes
					.get_index_mut(index)
					.unwrap()
					.1
					.unwrap_object_mut();
				node.subjects.as_mut().unwrap().permissions.remove(&subject);
			} else if self
				.roots
				.linger
				.front()
				.is_some_and(|(until, _)| *until <= now || self.roots.linger.len() > capacity)
			{
				let (_, id) = self.roots.linger.pop_front().unwrap();
				self.release(&id);
			} else {
				return false;
			}
		}
		true
	}

	// Record only the dependencies this subject still needs on the existing object edges.
	pub fn request_children(&mut self, id: &Id, subject: &Subject, now: i64) -> Vec<Id> {
		let index = self.nodes.get_index_of(&id.clone().into()).unwrap();
		let node = self.nodes.get_index(index).unwrap().1.unwrap_object_ref();
		let mut pending = BTreeSet::new();
		let mut ids = Vec::new();
		for &child in node.children.iter().flatten() {
			let (id, node) = self.nodes.get_index(child).unwrap();
			let node = node.unwrap_object_ref();
			if node
				.local_storage
				.contains(tg::object::storage::Set::SUBTREE)
				&& node
					.subjects
					.as_ref()
					.and_then(|s| s.permissions.get(subject))
					.is_some_and(|(permissions, expires)| {
						now < *expires && permissions.contains(Set::SUBTREE)
					}) {
				continue;
			}
			pending.insert(child);
			ids.push(id.clone().try_into().unwrap());
		}
		if !pending.is_empty() {
			self.nodes
				.get_index_mut(index)
				.unwrap()
				.1
				.unwrap_object_mut()
				.subjects
				.as_mut()
				.unwrap()
				.dirty = true;
			self.nodes
				.get_index_mut(index)
				.unwrap()
				.1
				.unwrap_object_mut()
				.subjects
				.as_mut()
				.unwrap()
				.pending
				.insert(subject.clone(), pending);
		}
		ids
	}

	// Propagate completion through the graph's reverse edges for this subject.
	pub fn finish_request(&mut self, id: &Id, subject: &Subject, success: bool) -> Vec<Id> {
		let index = self.nodes.get_index_of(&id.clone().into()).unwrap();
		let node = self
			.nodes
			.get_index_mut(index)
			.unwrap()
			.1
			.unwrap_object_mut();
		node.subjects.as_mut().unwrap().pending.remove(subject);
		let parents = node
			.parents
			.iter()
			.filter_map(|parent| match parent {
				Parent::Object(index) => Some(*index),
				_ => None,
			})
			.collect::<Vec<_>>();
		let mut ready = Vec::new();
		for parent in parents {
			let (id, node) = self.nodes.get_index_mut(parent).unwrap();
			let Some(subjects) = node.unwrap_object_mut().subjects.as_mut() else {
				continue;
			};
			if let Some(pending) = subjects.pending.get_mut(subject)
				&& pending.remove(&index)
				&& (!success || pending.is_empty())
			{
				subjects.pending.remove(subject);
				ready.push(id.clone().try_into().unwrap());
			}
		}
		self.release(id);
		ready
	}

	fn object(&self, id: &Id) -> Option<&ObjectNode> {
		self.nodes
			.get(&id.clone().into())
			.map(Node::unwrap_object_ref)
	}

	#[must_use]
	pub fn children(&self, id: &Id) -> Vec<Id> {
		self.object(id)
			.unwrap()
			.children
			.iter()
			.flatten()
			.map(|i| {
				self.nodes
					.get_index(*i)
					.unwrap()
					.0
					.clone()
					.try_into()
					.unwrap()
			})
			.collect()
	}

	// Only bytes validated on this connection can establish the runner's independent proof.
	pub fn prove(&mut self, id: &Id) {
		let Some(node) = self.object(id) else {
			return;
		};
		if node.put.is_none() {
			return;
		}
		let complete = node.children.as_ref().is_some_and(|children| {
			children.iter().all(|index| {
				self.nodes
					.get_index(*index)
					.unwrap()
					.1
					.unwrap_object_ref()
					.subjects
					.as_ref()
					.is_some_and(|s| s.independent.contains(Set::SUBTREE))
			})
		});
		let node = self
			.nodes
			.get_mut(&id.clone().into())
			.unwrap()
			.unwrap_object_mut();
		let subjects = node.subjects.get_or_insert_default();
		subjects.independent.insert(Set::NODE);
		if complete {
			subjects.independent.insert(Set::SUBTREE);
		}
	}

	#[must_use]
	pub fn attested(&self, id: &Id, permissions: Set) -> Set {
		let mut result = Set::empty();
		if let Some(subjects) = self.object(id).and_then(|node| node.subjects.as_ref()) {
			for p in subjects.independent.iter() {
				if permissions.iter().any(|permission| permission.implies(p)) {
					result.insert(Set::from_permission(p));
				}
			}
		}
		result
	}

	pub fn record(&mut self, id: &Id, subject: Subject, permissions: Set, expires: i64) {
		let index = self.nodes.get_index_of(&id.clone().into()).unwrap();
		let subjects = self
			.nodes
			.get_index_mut(index)
			.unwrap()
			.1
			.unwrap_object_mut()
			.subjects
			.get_or_insert_default();
		if let Some((previous, until)) = subjects.permissions.get(&subject) {
			if previous.contains(permissions) && *until >= expires {
				return;
			}
			self.roots
				.expirations
				.remove(&(*until, index, subject.clone()));
		}
		self.roots
			.expirations
			.insert((expires, index, subject.clone()));
		subjects.permissions.insert(subject, (permissions, expires));
	}

	#[must_use]
	pub fn permissions(&self, id: &Id, subject: &Subject, now: i64) -> Set {
		self.object(id)
			.and_then(|n| n.subjects.as_ref()?.permissions.get(subject))
			.filter(|(_, until)| now < *until)
			.map_or(Set::empty(), |(set, _)| *set)
	}

	#[must_use]
	pub fn delegated(&self, id: &Id, entry: &tangram_cache::permission::Entry, now: i64) -> Set {
		let Some(condition) = &entry.condition else {
			return Set::empty();
		};
		let subject = &condition.subject;
		if now >= entry.expires_at {
			return Set::empty();
		}
		let mut source = self.permissions(id, subject, now);
		if condition
			.root
			.as_ref()
			.is_some_and(|root| self.permissions(root, subject, now).contains(Set::SUBTREE))
		{
			source.insert(Set::SUBTREE);
			source.insert(Set::NODE);
		}
		let mut permissions = Set::empty();
		for permission in source.iter() {
			if entry.authorizes(tg::authorization::Permission::Object(permission)) {
				permissions.insert(Set::from_permission(permission));
			}
		}
		permissions
	}

	#[must_use]
	pub fn stored(&self, id: &Id) -> tg::object::storage::Set {
		self.object(id)
			.map_or(tg::object::storage::Set::empty(), |node| node.local_storage)
	}

	pub fn store_node(&mut self, id: &Id) {
		let node = self
			.nodes
			.get_mut(&id.clone().into())
			.unwrap()
			.unwrap_object_mut();
		node.local_storage.insert(tg::object::storage::Set::NODE);
	}

	pub fn store_subtree(&mut self, id: &Id) {
		let node = self
			.nodes
			.get_mut(&id.clone().into())
			.unwrap()
			.unwrap_object_mut();
		node.local_storage.insert(tg::object::storage::Set::NODE);
		node.local_storage.insert(tg::object::storage::Set::SUBTREE);
	}

	pub fn object_write(
		&self,
		id: Id,
		now: i64,
		time_to_touch: Duration,
	) -> tg::Result<tangram_index::object::put::Arg> {
		let node = self.object(&id).unwrap();
		let put = node
			.put
			.ok_or_else(|| tg::error!(%id,"the stored object was missing its put"))?;
		let arg = tangram_index::object::put::Arg {
			account: None,
			cached: true,
			checkout: self.checkout_objects.get(&id).cloned(),
			children: self.children(&id).into_iter().collect(),
			id,
			metadata: node.metadata.clone().unwrap(),
			permissions: Vec::new(),
			put,
			storage: node.local_storage,
			time_to_touch,
			touched_at: now,
		};
		Ok(arg)
	}

	pub fn take_writes(
		&mut self,
		id: &Id,
		subtree: bool,
		now: i64,
		time_to_touch: Duration,
	) -> tg::Result<Vec<tangram_index::object::put::Arg>> {
		let mut stack = vec![id.clone()];
		let mut writes = Vec::new();
		while let Some(id) = stack.pop() {
			let node = self
				.nodes
				.get_mut(&id.clone().into())
				.unwrap()
				.unwrap_object_mut();
			// A cached node can lead to newly stored descendants.
			let marked = node.marked;
			if subtree {
				let dirty = node
					.subjects
					.as_mut()
					.is_some_and(|s| std::mem::take(&mut s.dirty));
				if !marked && !dirty {
					continue;
				}
				node.marked = false;
				if !marked {
					stack.extend(self.children(&id));
				}
			}
			if marked {
				let arg = self.object_write(id, now, time_to_touch)?;
				if subtree {
					stack.extend(arg.children.iter().cloned());
				}
				writes.push(arg);
			}
		}
		Ok(writes)
	}
}

impl Default for Graph {
	fn default() -> Self {
		Self::new(&tg::sync::Arg::default(), false)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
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

	fn id() -> Id {
		tg::Id::new_uuidv7(tg::id::Kind::Directory)
			.try_into()
			.unwrap()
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
			id: &root,
			marked: None,
			metadata: None,
			permissions: None,
			put: None,
			requested: None,
			storage: None,
		};
		graph.update_object_local(update);
		graph.release(&root);
		graph.retain(&root);
		assert!(!graph.clean(0, 0, 2));
		graph.linger(root, 10);
		assert!(!graph.clean(9, 10, 1));
		assert!(graph.clean(10, 10, 5));
		assert_eq!(graph.nodes.len(), 101);
		while graph.clean(10, 10, 8) {}
		assert_eq!(graph.nodes.len(), 1);
		assert_eq!(
			graph
				.object(&shared)
				.unwrap()
				.subjects
				.as_ref()
				.unwrap()
				.references,
			1
		);
	}

	#[test]
	fn stored_objects_and_indexed_permissions_do_not_establish_sync_permissions() {
		let mut graph = Graph::default();
		let file = id();
		let blob = id();
		graph.retain(&file);
		graph.retain(&blob);
		let data = directory(std::slice::from_ref(&blob));
		let update = crate::UpdateObjectLocalArg {
			data: Some(&data),
			id: &file,
			marked: Some(true),
			metadata: None,
			permissions: None,
			put: Some([1; 16]),
			requested: None,
			storage: Some(tg::object::storage::Set::NODE),
		};
		graph.update_object_local(update);
		graph.store_subtree(&blob);
		graph.record(&blob, Subject::Root, Set::SUBTREE, 10);
		graph.prove(&file);
		assert_eq!(graph.attested(&file, Set::SUBTREE), Set::NODE);
		let data = directory(&[]);
		let update = crate::UpdateObjectLocalArg {
			data: Some(&data),
			id: &blob,
			marked: Some(true),
			metadata: None,
			permissions: None,
			put: Some([1; 16]),
			requested: None,
			storage: Some(tg::object::storage::Set::NODE),
		};
		graph.update_object_local(update);
		graph.prove(&blob);
		graph.prove(&file);
		assert!(graph.attested(&file, Set::SUBTREE).contains(Set::SUBTREE));
		assert_eq!(graph.attested(&file, Set::NODE), Set::NODE);
		assert_eq!(graph.permissions(&blob, &Subject::Root, 9), Set::SUBTREE);
		assert!(graph.permissions(&blob, &Subject::Root, 10).is_empty());
		assert!(graph.permissions(&blob, &Subject::Root, 11).is_empty());
	}
}
