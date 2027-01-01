use {
	super::{Graph, Parent},
	std::collections::HashSet,
	tangram_client::{self as tg, authorization::Subject},
};

#[cfg(test)]
mod tests;

/// The part of a node that a subject can get from this side.
#[derive(Clone, Debug, Default)]
pub(super) struct Scope {
	ancestors: Box<[tg::Id]>,

	/// The children in scope of a node that is not an object. Every child of an object is in scope.
	children: Vec<usize>,

	inherited: bool,
	nodes: usize,
	read: bool,
	read_subtree: bool,
	subtrees: usize,
}

#[derive(Default)]
pub(super) struct Releases {
	finished: Vec<tg::Id>,
	stack: Vec<Release>,
}

/// A node whose children no longer get a subtree reference from a subject.
struct Release {
	/// The children in scope of a node that is not an object.
	children: Vec<usize>,

	index: usize,
	next: usize,
	subject: Subject,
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
	/// Bring a root into scope for the subject, and return the nodes that were not in scope before.
	pub fn insert_scope(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		ancestors: &[tg::Id],
		descendants: bool,
	) -> Vec<tg::Id> {
		self.retain(id);
		let index = self.nodes.get_index_of(id).unwrap();
		let change = Change::Retain {
			ancestors,
			inherited: false,
			subtree: descendants,
		};
		self.update_scope(vec![(index, change)], subject)
	}

	#[must_use]
	pub fn scope_ancestors(&self, id: &tg::Id, subject: &Subject) -> &[tg::Id] {
		self.try_scope(id, subject)
			.map_or(&[], |scope| scope.ancestors.as_ref())
	}

	/// Recover a path only through parents that this subject read for a live root.
	#[must_use]
	pub fn scope_parent(&self, id: &tg::Id, subject: &Subject) -> Option<tg::Id> {
		let node = self.nodes.get(id)?;
		node.parents.iter().find_map(|edge| {
			let index = match edge {
				Parent::Node(_) => return None,
				Parent::Object(index)
				| Parent::Process(index)
				| Parent::ProcessObject { index, .. } => *index,
			};
			let (parent, node) = self.nodes.get_index(index)?;
			let scope = node.subjects.as_ref()?.scopes.get(subject)?;
			(scope.read && scope.subtrees > 0).then(|| parent.clone())
		})
	}

	#[must_use]
	pub fn in_scope(&self, id: &tg::Id, subject: &Subject) -> bool {
		self.try_scope(id, subject).is_some()
	}

	/// Whether the descendants of a node are in scope, or none if the node is not in scope.
	#[must_use]
	pub fn scope_descendants(&self, id: &tg::Id, subject: &Subject) -> Option<bool> {
		self.try_scope(id, subject).map(|scope| scope.subtrees > 0)
	}

	/// Whether the subject has permission on the node through a parent, or none if the node is not in scope.
	#[must_use]
	pub fn scope_permissions(&self, id: &tg::Id, subject: &Subject) -> Option<bool> {
		self.try_scope(id, subject).map(|scope| scope.inherited)
	}

	fn try_scope(&self, id: &tg::Id, subject: &Subject) -> Option<&Scope> {
		self.nodes.get(id)?.subjects.as_ref()?.scopes.get(subject)
	}

	/// Bring the children of a node that was read into scope, and return the nodes that were not in scope before. The permissions of the subject must cover every child to give it permission on them. The edges of an object must be in the graph already.
	pub fn extend_scope(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		children: &[tg::Id],
		authorized: bool,
	) -> Vec<tg::Id> {
		// Ignore a read that outlived its last root.
		if !self.in_scope(id, subject) {
			return Vec::new();
		}
		let index = self.nodes.get_index_of(id).unwrap();
		let mut changes = Vec::new();

		// A later root can need more of the children than the earlier ones did.
		if !id.kind().is_object() {
			let children = children
				.iter()
				.map(|child| self.nodes.ensure(child.clone()))
				.collect::<Vec<_>>();
			let scopes = &mut self.nodes[index].subjects.as_mut().unwrap().scopes;
			let scope = scopes.get_mut(subject).unwrap();
			let mut seen = scope.children.iter().copied().collect::<HashSet<_>>();
			let start = scope.children.len();
			let children = children.into_iter().filter(|child| seen.insert(*child));
			scope.children.extend(children);
			if scope.read && scope.subtrees > 0 {
				let change = Change::Retain {
					ancestors: &[],
					inherited: false,
					subtree: true,
				};
				let children = scope.children[start..].iter();
				changes.extend(children.map(|child| (*child, change)));
			}
		}
		changes.push((index, Change::Read(authorized)));

		self.update_scope(changes, subject)
	}

	fn update_scope(
		&mut self,
		mut stack: Vec<(usize, Change<'_>)>,
		subject: &Subject,
	) -> Vec<tg::Id> {
		let mut added = Vec::new();
		while let Some((index, change)) = stack.pop() {
			let (id, node) = self.nodes.get_index_mut(index).unwrap();
			let scopes = &mut node.subjects.get_or_insert_default().scopes;
			let scope = scopes.entry(subject.clone()).or_insert_with(|| {
				added.push(id.clone());
				Scope::default()
			});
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
			let children = if id.kind().is_object() {
				node.children.as_ref().unwrap()
			} else {
				&scope.children
			};
			stack.extend(children.iter().map(|child| (*child, change)));
		}

		added
	}

	pub fn release_scope(&mut self, id: &tg::Id, subject: &Subject, descendants: bool) {
		let index = self.nodes.get_index_of(id).unwrap();
		self.release_scope_reference(index, subject, descendants);
		self.release(id);
	}

	fn release_scope_reference(&mut self, index: usize, subject: &Subject, descendants: bool) {
		let (id, node) = self.nodes.get_index_mut(index).unwrap();
		let scopes = &mut node.subjects.as_mut().unwrap().scopes;
		let scope = scopes.get_mut(subject).unwrap();
		scope.nodes -= 1;
		if descendants {
			scope.subtrees -= 1;
			if scope.subtrees == 0 {
				scope.inherited = false;
				scope.read_subtree = false;
				if scope.read {
					let release = Release {
						children: scope.children.clone(),
						index,
						next: 0,
						subject: subject.clone(),
					};
					self.cleaner.scopes.stack.push(release);
				}
			}
		}
		if scope.nodes == 0 {
			scopes.remove(subject);
			if let Some(goals) = self.remote_process_goals.get_mut(id) {
				goals.remove(subject);
			}
			if scopes.is_empty() {
				self.cleaner.scopes.finished.push(id.clone());
			}
		}
	}

	// Drop one subject edge before the cleaner recycles either endpoint.
	pub(super) fn release_scope_child(&mut self) -> bool {
		let Some(release) = self.cleaner.scopes.stack.last_mut() else {
			return false;
		};
		let (id, node) = self.nodes.get_index(release.index).unwrap();
		let children = if id.kind().is_object() {
			node.children.as_ref().unwrap()
		} else {
			&release.children
		};
		if let Some(&child) = children.get(release.next) {
			release.next += 1;
			let subject = release.subject.clone();
			self.release_scope_reference(child, &subject, true);
		} else {
			self.cleaner.scopes.stack.pop();
		}

		true
	}

	pub fn take_released_scopes(&mut self) -> Vec<tg::Id> {
		std::mem::take(&mut self.cleaner.scopes.finished)
	}

	#[must_use]
	pub fn releasing_scopes(&self) -> bool {
		!self.cleaner.scopes.stack.is_empty()
	}
}
