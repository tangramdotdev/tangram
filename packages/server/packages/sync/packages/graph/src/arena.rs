use {std::collections::HashMap, tangram_client::prelude::*};

/// A generational key into a `NodeMap`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NodeKey {
	generation: u32,
	index: u32,
}

#[derive(Debug)]
enum Slot<T> {
	Occupied { generation: u32, value: T },
	Vacant { generation: u32 },
}

/// An in-place generational arena of nodes indexed by both `tg::Id` and `NodeKey`.
#[derive(Debug)]
pub struct NodeMap<T> {
	keys: HashMap<tg::Id, NodeKey, fnv::FnvBuildHasher>,
	len: usize,
	slots: Vec<Slot<(tg::Id, T)>>,
	vacant: Vec<u32>,
}

impl<T> Default for NodeMap<T> {
	fn default() -> Self {
		Self {
			keys: HashMap::default(),
			len: 0,
			slots: Vec::new(),
			vacant: Vec::new(),
		}
	}
}

impl<T> NodeMap<T> {
	#[must_use]
	pub fn len(&self) -> usize {
		self.len
	}

	#[must_use]
	pub fn is_empty(&self) -> bool {
		self.len == 0
	}

	#[must_use]
	pub fn contains_key(&self, id: &tg::Id) -> bool {
		self.keys.contains_key(id)
	}

	#[must_use]
	pub fn get_key(&self, id: &tg::Id) -> Option<NodeKey> {
		self.keys.get(id).copied()
	}

	#[must_use]
	pub fn get(&self, id: &tg::Id) -> Option<&T> {
		let key = self.get_key(id)?;
		self.get_by_key(key).map(|(_, value)| value)
	}

	#[must_use]
	pub fn get_mut(&mut self, id: &tg::Id) -> Option<&mut T> {
		let key = self.get_key(id)?;
		self.get_by_key_mut(key).map(|(_, value)| value)
	}

	#[must_use]
	pub fn get_by_key(&self, key: NodeKey) -> Option<&(tg::Id, T)> {
		match self.slots.get(key.index as usize)? {
			Slot::Occupied { generation, value } if *generation == key.generation => Some(value),
			_ => None,
		}
	}

	#[must_use]
	pub fn get_by_key_mut(&mut self, key: NodeKey) -> Option<&mut (tg::Id, T)> {
		match self.slots.get_mut(key.index as usize)? {
			Slot::Occupied { generation, value } if *generation == key.generation => Some(value),
			_ => None,
		}
	}

	#[must_use]
	pub fn get_full(&self, id: &tg::Id) -> Option<(NodeKey, &tg::Id, &T)> {
		let key = self.get_key(id)?;
		let (id, value) = self.get_by_key(key)?;
		Some((key, id, value))
	}

	#[must_use]
	pub fn get_full_mut(&mut self, id: &tg::Id) -> Option<(NodeKey, &tg::Id, &mut T)> {
		let key = self.get_key(id)?;
		let (id, value) = self.get_by_key_mut(key)?;
		Some((key, id, value))
	}

	pub fn insert(&mut self, id: tg::Id, value: T) -> NodeKey {
		if let Some(key) = self.keys.get(&id).copied() {
			let entry = self.get_by_key_mut(key).unwrap();
			entry.1 = value;
			return key;
		}
		let key = if let Some(index) = self.vacant.pop() {
			let slot = &mut self.slots[index as usize];
			let generation = match slot {
				Slot::Vacant { generation } => *generation,
				Slot::Occupied { .. } => unreachable!(),
			};
			*slot = Slot::Occupied {
				generation,
				value: (id.clone(), value),
			};
			NodeKey { generation, index }
		} else {
			let index =
				u32::try_from(self.slots.len()).expect("sync graph exceeded u32::MAX nodes");
			self.slots.push(Slot::Occupied {
				generation: 0,
				value: (id.clone(), value),
			});
			NodeKey {
				generation: 0,
				index,
			}
		};
		self.keys.insert(id, key);
		self.len += 1;
		key
	}

	pub fn get_or_insert_with(&mut self, id: tg::Id, f: impl FnOnce() -> T) -> (NodeKey, &mut T) {
		let key = if let Some(key) = self.keys.get(&id).copied() {
			key
		} else {
			self.insert(id, f())
		};
		let value = &mut self.get_by_key_mut(key).unwrap().1;
		(key, value)
	}

	pub fn remove_by_key(&mut self, key: NodeKey) -> Option<(tg::Id, T)> {
		let slot = self.slots.get_mut(key.index as usize)?;
		match slot {
			Slot::Occupied { generation, .. } if *generation == key.generation => {
				let next_generation = generation.wrapping_add(1);
				let Slot::Occupied { value, .. } = std::mem::replace(
					slot,
					Slot::Vacant {
						generation: next_generation,
					},
				) else {
					unreachable!()
				};
				self.keys.remove(&value.0);
				self.vacant.push(key.index);
				self.len -= 1;
				Some(value)
			},
			_ => None,
		}
	}

	pub fn iter(&self) -> impl Iterator<Item = (NodeKey, &tg::Id, &T)> {
		self.slots.iter().enumerate().filter_map(|(index, slot)| {
			let Slot::Occupied {
				generation,
				value: (id, value),
			} = slot
			else {
				return None;
			};
			let key = NodeKey {
				generation: *generation,
				index: u32::try_from(index).unwrap(),
			};
			Some((key, id, value))
		})
	}

	pub fn keys(&self) -> impl Iterator<Item = NodeKey> + '_ {
		self.iter().map(|(key, _, _)| key)
	}
}

impl<T> std::ops::Index<&tg::Id> for NodeMap<T> {
	type Output = T;

	fn index(&self, id: &tg::Id) -> &Self::Output {
		self.get(id).expect("missing node")
	}
}

impl<T> std::ops::Index<NodeKey> for NodeMap<T> {
	type Output = (tg::Id, T);

	fn index(&self, key: NodeKey) -> &Self::Output {
		self.get_by_key(key).expect("missing node key")
	}
}
