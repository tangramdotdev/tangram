use {
	std::collections::{BTreeMap, BTreeSet, VecDeque},
	tangram_client as tg,
	tangram_client::{
		authorization::{Subject, permission::object::Set},
		object::Id,
	},
};

/// The object graph of an open sync. Its event loop owns all mutations.
#[derive(Default)]
pub struct Graph {
	expirations: BTreeSet<(i64, Id, Subject)>,
	generation: u64,
	linger: VecDeque<(i64, Id)>,
	nodes: BTreeMap<Id, Node>,
	released: VecDeque<(Id, u64)>,
	retiring: Option<(Id, Node)>,
}

#[derive(Default)]
struct Node {
	children: BTreeSet<Id>,
	generation: u64,
	independent: Set,
	permissions: BTreeMap<Subject, (Set, i64)>,
	references: usize,
	stored: tg::object::storage::Set,
	write: Option<tangram_index::object::put::Arg>,
}

impl Graph {
	pub fn retain(&mut self, id: &Id) {
		let node = self.nodes.entry(id.clone()).or_default();
		if node.references == 0 {
			self.generation += 1;
			node.generation = self.generation;
		}
		node.references += 1;
	}

	pub fn release(&mut self, id: &Id) {
		let node = self.nodes.get_mut(id).unwrap();
		node.references -= 1;
		if node.references == 0 {
			self.released.push_back((id.clone(), node.generation));
		}
	}

	pub fn linger(&mut self, id: Id, until: i64) {
		self.linger.push_back((until, id));
	}

	/// Charge each queued reference, edge and subject separately, even for a wide directory.
	pub fn clean(&mut self, now: i64, capacity: usize, budget: usize) -> bool {
		for _ in 0..budget {
			if let Some((id, node)) = self.retiring.as_mut() {
				if let Some(child) = node.children.pop_first() {
					self.release(&child);
				} else if let Some((subject, (_, expires))) = node.permissions.pop_first() {
					if self
						.nodes
						.get(id)
						.and_then(|n| n.permissions.get(&subject))
						.is_none_or(|(_, until)| *until != expires)
					{
						self.expirations.remove(&(expires, id.clone(), subject));
					}
				} else if node
					.write
					.as_mut()
					.is_none_or(|write| write.children.pop_first().is_none())
				{
					self.retiring = None;
				}
			} else if let Some((id, generation)) = self.released.pop_front() {
				if self
					.nodes
					.get(&id)
					.is_some_and(|node| node.generation == generation && node.references == 0)
				{
					self.retiring = self.nodes.remove(&id).map(|node| (id, node));
				}
			} else if self
				.expirations
				.first()
				.is_some_and(|(expires, _, _)| *expires < now)
			{
				let (_, id, subject) = self.expirations.pop_first().unwrap();
				if let Some(node) = self.nodes.get_mut(&id) {
					node.permissions.remove(&subject);
				}
			} else if self
				.linger
				.front()
				.is_some_and(|(until, _)| *until <= now || self.linger.len() > capacity)
			{
				let (_, id) = self.linger.pop_front().unwrap();
				self.release(&id);
			} else {
				return false;
			}
		}
		true
	}

	#[must_use]
	pub fn children(&self, id: &Id) -> &BTreeSet<Id> {
		&self.nodes[id].children
	}

	/// Record the permissions proven by a validated transfer through this sync.
	pub fn receive(&mut self, write: tangram_index::object::put::Arg) {
		let id = write.id.clone();
		if self.nodes[&id].independent.contains(Set::NODE) {
			return;
		}
		for child in &write.children {
			self.retain(child);
		}
		let node = self.nodes.get_mut(&id).unwrap();
		node.children.clone_from(&write.children);
		node.independent = Set::NODE;
		node.stored.insert(tg::object::storage::Set::NODE);
		node.write = Some(write);
		self.prove(&id);
	}

	#[must_use]
	pub fn is_descendant(&self, root: &Id, target: &Id) -> bool {
		let mut stack = vec![root];
		let mut seen = BTreeSet::new();
		while let Some(id) = stack.pop() {
			if id == target {
				return true;
			}
			if seen.insert(id)
				&& let Some(node) = self.nodes.get(id)
			{
				stack.extend(&node.children);
			}
		}
		false
	}

	pub fn prove(&mut self, id: &Id) {
		let node = &self.nodes[id];
		if node.independent == Set::NODE
			&& node
				.children
				.iter()
				.all(|child| self.nodes[child].independent.contains(Set::SUBTREE))
		{
			let node = self.nodes.get_mut(id).unwrap();
			node.independent.insert(Set::SUBTREE);
			node.stored.insert(tg::object::storage::Set::SUBTREE);
		}
	}

	#[must_use]
	pub fn attested(&self, id: &Id, permissions: Set) -> Set {
		let mut result = Set::empty();
		if let Some(node) = self.nodes.get(id) {
			for permission in node.independent.iter() {
				if permissions.iter().any(|p| p.implies(permission)) {
					result.insert(Set::from_permission(permission));
				}
			}
		}
		result
	}

	pub fn record(&mut self, id: &Id, subject: Subject, permissions: Set, expires: i64) {
		let node = self.nodes.get_mut(id).unwrap();

		if let Some((previous, until)) = node.permissions.get(&subject) {
			if previous.contains(permissions) && *until >= expires {
				return;
			}
			self.expirations
				.remove(&(*until, id.clone(), subject.clone()));
		}
		self.expirations
			.insert((expires, id.clone(), subject.clone()));
		node.permissions.insert(subject, (permissions, expires));
	}

	#[must_use]
	pub fn permissions(&self, id: &Id, subject: &Subject, now: i64) -> Set {
		self.nodes
			.get(id)
			.and_then(|n| n.permissions.get(subject))
			.filter(|(_, expires)| *expires >= now)
			.map_or(Set::empty(), |(set, _)| *set)
	}

	#[must_use]
	pub fn delegated(&self, id: &Id, token: &tg::authorization::Body, now: i64) -> Set {
		let Some(subject) = &token.subject else {
			return Set::empty();
		};
		if token.resource != tg::Id::from(id.clone()) || token.expires_at < now {
			return Set::empty();
		}
		let mut source = self.permissions(id, subject, now);
		if token
			.root
			.as_ref()
			.is_some_and(|root| self.permissions(root, subject, now).contains(Set::SUBTREE))
		{
			source.insert(Set::SUBTREE);
			source.insert(Set::NODE);
		}
		let mut permissions = Set::empty();
		for permission in source.iter() {
			if token.authorizes(tg::authorization::Permission::Object(permission)) {
				permissions.insert(Set::from_permission(permission));
			}
		}
		permissions
	}

	#[must_use]
	pub fn stored(&self, id: &Id) -> tg::object::storage::Set {
		self.nodes
			.get(id)
			.map_or(tg::object::storage::Set::empty(), |n| n.stored)
	}

	pub fn store_subtree(&mut self, id: &Id) {
		let node = self.nodes.get_mut(id).unwrap();
		node.stored.insert(tg::object::storage::Set::NODE);
		node.stored.insert(tg::object::storage::Set::SUBTREE);
	}

	/// The caller serializes enqueue operations. A previously queued subtree needs no second walk.
	pub fn take_writes(&mut self, id: &Id, subtree: bool) -> Vec<tangram_index::Write> {
		let mut stack = vec![id.clone()];
		let mut writes = Vec::new();
		while let Some(id) = stack.pop() {
			let node = self.nodes.get_mut(&id).unwrap();
			let write = if subtree {
				node.write.take()
			} else {
				node.write.clone()
			};
			if let Some(mut write) = write {
				if subtree {
					stack.extend(node.children.iter().cloned());
					write.storage.insert(tg::object::storage::Set::SUBTREE);
				}
				writes.push(tangram_index::Write::PutObject(Box::new(write)));
			}
		}
		writes
	}
}

#[cfg(test)]
mod tests {
	use super::*;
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
		for child in std::iter::once(shared.clone()).chain((0..100).map(|_| id())) {
			graph.retain(&child);
			graph.nodes.get_mut(&root).unwrap().children.insert(child);
		}
		graph.release(&root);
		graph.retain(&root);
		assert!(!graph.clean(0, 0, 2));
		graph.linger(root, 10);
		assert!(!graph.clean(9, 10, 1));
		assert!(graph.clean(10, 10, 5));
		assert_eq!(graph.nodes.len(), 101);
		while graph.clean(10, 10, 8) {}
		assert_eq!(graph.nodes.len(), 1);
		assert_eq!(graph.nodes[&shared].references, 1);
	}

	#[test]
	fn stored_objects_and_indexed_permissions_do_not_establish_sync_permissions() {
		let mut graph = Graph::default();
		let file = id();
		let blob = id();
		graph.retain(&file);
		graph.retain(&blob);
		let node = graph.nodes.get_mut(&file).unwrap();
		node.children.insert(blob.clone());
		node.independent = Set::NODE;
		graph.record(&blob, Subject::Root, Set::SUBTREE, 10);
		graph.prove(&file);
		assert_eq!(graph.attested(&file, Set::SUBTREE), Set::NODE);
		graph.nodes.get_mut(&blob).unwrap().independent = Set::SUBTREE;
		graph.prove(&file);
		assert!(graph.attested(&file, Set::SUBTREE).contains(Set::SUBTREE));
		assert_eq!(graph.attested(&file, Set::NODE), Set::NODE);
		assert!(graph.permissions(&blob, &Subject::Root, 11).is_empty());
	}
}
