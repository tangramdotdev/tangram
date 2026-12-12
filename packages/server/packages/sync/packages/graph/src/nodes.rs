use {super::Node, std::collections::HashMap, tangram_client as tg};

/// Edges keep their indices when an unrelated node is removed.
#[derive(Default)]
pub struct Nodes {
	free: Vec<usize>,
	indices: HashMap<tg::Id, usize, fnv::FnvBuildHasher>,
	slots: Vec<Option<(tg::Id, Node)>>,
}

impl Nodes {
	pub(super) fn bound(&self) -> usize {
		self.slots.len()
	}

	#[cfg(test)]
	pub(super) fn insert(&mut self, id: tg::Id, node: Node) {
		let index = self.ensure(id);
		*self.get_index_mut(index).unwrap().1 = node;
	}

	pub(super) fn ensure(&mut self, id: tg::Id) -> usize {
		if let Some(index) = self.get_index_of(&id) {
			return index;
		}
		let index = self.free.pop().unwrap_or_else(|| {
			self.slots.push(None);
			self.slots.len() - 1
		});
		let node = Node::for_id(&id);
		self.indices.insert(id.clone(), index);
		self.slots[index] = Some((id, node));
		index
	}

	pub(super) fn detach(&mut self, id: &tg::Id) -> Option<usize> {
		self.indices.remove(id)
	}

	pub(super) fn recycle(&mut self, index: usize) {
		self.slots[index] = None;
		self.free.push(index);
	}

	pub(super) fn values(&self) -> impl Iterator<Item = &Node> {
		self.iter().map(|(_, node)| node)
	}

	#[must_use]
	pub fn len(&self) -> usize {
		self.indices.len()
	}

	#[must_use]
	pub fn is_empty(&self) -> bool {
		self.indices.is_empty()
	}

	#[must_use]
	pub fn contains_key(&self, id: &tg::Id) -> bool {
		self.indices.contains_key(id)
	}

	#[must_use]
	pub fn get_index_of(&self, id: &tg::Id) -> Option<usize> {
		self.indices.get(id).copied()
	}

	#[must_use]
	pub fn get(&self, id: &tg::Id) -> Option<&Node> {
		self.get_index(self.get_index_of(id)?).map(|(_, node)| node)
	}

	pub(super) fn get_mut(&mut self, id: &tg::Id) -> Option<&mut Node> {
		self.get_index_mut(self.get_index_of(id)?)
			.map(|(_, node)| node)
	}

	pub(super) fn get_full_mut(&mut self, id: &tg::Id) -> Option<(usize, &tg::Id, &mut Node)> {
		let index = self.get_index_of(id)?;
		let (id, node) = self.get_index_mut(index)?;
		Some((index, id, node))
	}

	#[must_use]
	pub fn get_index(&self, index: usize) -> Option<(&tg::Id, &Node)> {
		let (id, node) = self.slots.get(index)?.as_ref()?;
		Some((id, node))
	}

	pub(super) fn get_index_mut(&mut self, index: usize) -> Option<(&tg::Id, &mut Node)> {
		let (id, node) = self.slots.get_mut(index)?.as_mut()?;
		Some((id, node))
	}

	pub fn iter(&self) -> impl Iterator<Item = (&tg::Id, &Node)> {
		self.slots.iter().flatten().map(|(id, node)| (id, node))
	}
}

impl std::ops::Index<&tg::Id> for Nodes {
	type Output = Node;
	fn index(&self, id: &tg::Id) -> &Node {
		self.get(id).unwrap()
	}
}
