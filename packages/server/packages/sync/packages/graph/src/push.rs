use {
	super::{Graph, Parent, UpdateObjectLocalArg},
	tangram_client::{
		self as tg,
		authorization::{Subject, permission::object::Set},
		object::Id,
	},
};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, Default)]
pub(super) struct Scope {
	ancestors: Box<[tg::Id]>,
	inherited: bool,
	nodes: usize,
	read: bool,
	read_subtree: bool,
	subtrees: usize,
}

#[derive(Default)]
pub(super) struct Releases {
	finished: Vec<tg::Id>,
	stack: Vec<(usize, Subject, usize)>,
}

#[derive(Clone, Copy)]
enum Change<'a> {
	Inherit,
	Read(bool),
	Retain {
		ancestors: &'a [tg::Id],
		inherited: bool,
		subtree: bool,
	},
}

impl Graph {
	pub fn retain_push(
		&mut self,
		root: &tg::sync::PutRootMessage,
		subject: &Subject,
		ancestors: &[tg::Id],
	) {
		self.retain(&root.id);
		let index = self.nodes.get_index_of(&root.id.clone().into()).unwrap();
		let change = Change::Retain {
			ancestors,
			inherited: false,
			subtree: root.availability.subtree,
		};
		self.update_push(index, subject, change);
	}

	#[must_use]
	pub fn push_ancestors(&self, id: &Id, subject: &Subject) -> &[tg::Id] {
		self.try_push_scope(&id.clone().into(), subject)
			.map_or(&[], |scope| scope.ancestors.as_ref())
	}

	/// Recover a path only through parents that this subject read for a live subtree push.
	#[must_use]
	pub fn push_parent(&self, id: &Id, subject: &Subject) -> Option<Id> {
		let node = self.nodes.get(&id.clone().into())?.unwrap_object_ref();
		node.parents.iter().find_map(|edge| {
			let Parent::Object(index) = edge else {
				return None;
			};
			let (parent, node) = self.nodes.get_index(*index)?;
			let scope = node
				.unwrap_object_ref()
				.subjects
				.as_ref()?
				.pushes
				.get(subject)?;
			(scope.read && scope.subtrees > 0).then(|| parent.clone().try_into().unwrap())
		})
	}

	#[must_use]
	pub fn has_push(&self, id: &tg::Id, subject: &Subject) -> bool {
		self.try_push_scope(id, subject).is_some()
	}

	#[must_use]
	pub fn try_push_authorization(&self, id: &Id, subject: &Subject) -> Option<bool> {
		let scope = self.try_push_scope(&id.clone().into(), subject)?;
		Some(scope.inherited)
	}

	fn try_push_scope(&self, id: &tg::Id, subject: &Subject) -> Option<&Scope> {
		self.nodes
			.get(id)?
			.try_unwrap_object_ref()
			.ok()?
			.subjects
			.as_ref()?
			.pushes
			.get(subject)
	}

	pub fn extend_push(
		&mut self,
		id: &Id,
		subject: &Subject,
		data: &tg::object::Data,
		permissions: tg::authorization::permission::Set,
	) {
		// Ignore a store response that outlived its last root.
		let object = id.clone().into();
		if !self.has_push(&object, subject) {
			return;
		}

		// Share the immutable edges, but activate them only for a subject that read the node.
		let index = self.nodes.get_index_of(&object).unwrap();
		if self.nodes[&object].unwrap_object_ref().children.is_none() {
			let update = UpdateObjectLocalArg {
				data: Some(data),
				id,
				marked: None,
				metadata: None,
				permissions: None,
				put: None,
				requested: None,
				storage: None,
			};
			self.update_object_local(update);
		}
		let authorized =
			permissions.contains(tg::authorization::permission::Set::Object(Set::SUBTREE));
		self.update_push(index, subject, Change::Read(authorized));
	}

	fn update_push(&mut self, index: usize, subject: &Subject, change: Change<'_>) {
		let mut stack = vec![(index, change)];
		while let Some((index, change)) = stack.pop() {
			let node = self
				.nodes
				.get_index_mut(index)
				.unwrap()
				.1
				.unwrap_object_mut();
			let scopes = &mut node.subjects.get_or_insert_default().pushes;
			let scope = scopes.entry(subject.clone()).or_default();
			let active = scope.read && scope.subtrees > 0;
			let authorized = scope.inherited || scope.read_subtree;
			match change {
				Change::Inherit => scope.inherited = true,
				Change::Read(permission) => {
					scope.read = true;
					scope.read_subtree |= permission;
				},
				Change::Retain {
					ancestors,
					inherited,
					subtree,
				} => {
					if !ancestors.is_empty() {
						scope.ancestors = ancestors.into();
					}
					scope.nodes += 1;
					scope.subtrees += usize::from(subtree);
					scope.inherited |= inherited;
				},
			}

			// Each active parent contributes exactly one subtree reference per child.
			if !scope.read || scope.subtrees == 0 {
				continue;
			}
			let inherited = scope.inherited || scope.read_subtree;
			let change = if !active {
				Change::Retain {
					ancestors: &[],
					inherited,
					subtree: true,
				}
			} else if !authorized && inherited {
				Change::Inherit
			} else {
				continue;
			};
			stack.extend(node.children.iter().flatten().map(|child| (*child, change)));
		}
	}

	pub fn release_push(&mut self, id: &Id, subject: &Subject, subtree: bool) {
		let index = self.nodes.get_index_of(&id.clone().into()).unwrap();
		self.release_push_reference(index, subject, subtree);
		self.release(id);
	}

	fn release_push_reference(&mut self, index: usize, subject: &Subject, subtree: bool) {
		let (id, node) = self.nodes.get_index_mut(index).unwrap();
		let scopes = &mut node.unwrap_object_mut().subjects.as_mut().unwrap().pushes;
		let scope = scopes.get_mut(subject).unwrap();
		scope.nodes -= 1;
		if subtree {
			scope.subtrees -= 1;
			if scope.subtrees == 0 {
				scope.inherited = false;
				scope.read_subtree = false;
				if scope.read {
					self.roots.pushes.stack.push((index, subject.clone(), 0));
				}
			}
		}
		if scope.nodes == 0 {
			scopes.remove(subject);
			if scopes.is_empty() {
				self.roots.pushes.finished.push(id.clone());
			}
		}
	}

	// Drop one subject edge before the cleaner recycles either endpoint.
	pub(super) fn release_push_child(&mut self) -> bool {
		let Some((index, subject, next)) = self.roots.pushes.stack.last_mut() else {
			return false;
		};
		let node = self.nodes.get_index(*index).unwrap().1.unwrap_object_ref();
		if let Some(&child) = node.children.as_ref().unwrap().get(*next) {
			*next += 1;
			let subject = subject.clone();
			self.release_push_reference(child, &subject, true);
		} else {
			self.roots.pushes.stack.pop();
		}

		true
	}

	pub fn take_finished_pushes(&mut self) -> Vec<tg::Id> {
		std::mem::take(&mut self.roots.pushes.finished)
	}

	#[must_use]
	pub fn releasing_pushes(&self) -> bool {
		!self.roots.pushes.stack.is_empty()
	}
}
