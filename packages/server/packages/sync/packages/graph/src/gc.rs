use {
	super::{Graph, Node, NodeKey, ObjectNode, Parent, ProcessNode},
	std::{
		collections::{HashMap, HashSet, VecDeque},
		time::{Duration, Instant},
	},
	tangram_client::prelude::*,
};

/// A root tracked by the graph for availability completion and indexing.
#[derive(Clone, Debug)]
pub struct Root {
	pub availability: tg::Availability,
	pub flushing: bool,
	pub id: tg::Id,
	pub principal: tg::Principal,
	pub public: bool,
	pub sequence: u64,
}

impl Graph {
	/// Map a principal to its authorization subject for per-principal tracking (`Root` has unrestricted access and maps to `None`).
	#[must_use]
	pub fn principal_subject(principal: &tg::Principal) -> Option<tg::authorization::Subject> {
		match principal {
			tg::Principal::Anonymous => Some(tg::authorization::Subject::Public),
			tg::Principal::Root => None,
			principal => principal.try_to_subject().ok(),
		}
	}

	/// Return keys in reverse topological order (children before parents), detecting cycles.
	/// When `roots` is `Some`, only nodes reachable from those roots are visited.
	pub fn topological_order(&self, roots: Option<&[tg::Id]>) -> tg::Result<Vec<NodeKey>> {
		let start_keys: Vec<NodeKey> = match roots {
			Some(roots) => roots
				.iter()
				.filter_map(|id| self.nodes.get_key(id))
				.collect(),
			None => self.nodes.keys().collect(),
		};

		// 1 = visiting (on stack), 2 = visited (post-order emitted).
		let mut state = HashMap::<NodeKey, u8, fnv::FnvBuildHasher>::default();
		let mut order = Vec::with_capacity(start_keys.len());
		let mut stack = Vec::<(NodeKey, bool)>::new();

		for start in start_keys {
			if state.contains_key(&start) {
				continue;
			}
			stack.push((start, false));
			while let Some((key, expanded)) = stack.pop() {
				if expanded {
					state.insert(key, 2);
					order.push(key);
					continue;
				}
				match state.get(&key).copied() {
					Some(2) => continue,
					Some(1) => return Err(tg::error!("the graph had a cycle")),
					_ => {},
				}
				let Some((_, node)) = self.nodes.get_by_key(key) else {
					continue;
				};
				state.insert(key, 1);
				stack.push((key, true));
				match node {
					Node::Group(node)
					| Node::Organization(node)
					| Node::Sandbox(node)
					| Node::Secret(node)
					| Node::Tag(node)
					| Node::User(node) => {
						for &child in node.children.iter().flatten() {
							match state.get(&child).copied() {
								Some(1) => return Err(tg::error!("the graph had a cycle")),
								Some(2) => {},
								_ => stack.push((child, false)),
							}
						}
					},
					Node::Object(node) => {
						for &child in node.children.iter().flatten() {
							match state.get(&child).copied() {
								Some(1) => return Err(tg::error!("the graph had a cycle")),
								Some(2) => {},
								_ => stack.push((child, false)),
							}
						}
					},
					Node::Process(node) => {
						for child in node
							.children
							.iter()
							.flatten()
							.copied()
							.chain(node.objects.iter().flatten().map(|(key, _)| *key))
						{
							match state.get(&child).copied() {
								Some(1) => return Err(tg::error!("the graph had a cycle")),
								Some(2) => {},
								_ => stack.push((child, false)),
							}
						}
					},
				}
			}
		}

		Ok(order)
	}

	/// Register a root tracked for availability completion and indexing.
	pub fn insert_root(&mut self, root: Root) {
		let id = root.id.clone();
		let sequence = root.sequence;
		self.roots.insert(sequence, root);
		let (key, _) = self
			.nodes
			.get_or_insert_with(id.clone(), || Node::for_id(&id));
		if matches!(
			self.nodes.get_by_key(key).unwrap().1,
			Node::Object(_) | Node::Process(_)
		) {
			self.queue_local(key);
			self.propagate_local();
		}
	}

	/// Record proven permissions for a specific subject on an object node, propagating `Subtree` downward to known children and upward to object and process parents.
	pub fn update_object_subject_permissions(
		&mut self,
		id: &tg::object::Id,
		subject: &tg::authorization::Subject,
		permissions: tg::authorization::permission::object::Set,
	) {
		if permissions.is_empty() {
			return;
		}
		let mut normalized = permissions;
		if normalized.contains(tg::authorization::permission::object::Set::SUBTREE) {
			normalized.insert(tg::authorization::permission::object::Set::NODE);
		}
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Object(ObjectNode::default()));
		let node = node.unwrap_object_mut();
		let previous = node.subject_permissions.get(subject).copied();
		let updated = match previous {
			Some(mut existing) => {
				existing.insert(normalized);
				existing
			},
			None => normalized,
		};
		node.subject_permissions.insert(subject.clone(), updated);
		if previous != Some(updated) {
			self.queue_local(key);
		}
		self.propagate_subject_permissions(key, subject);
		self.propagate_local();
	}

	/// Record proven permissions for a specific subject on a process node, propagating subtree permissions downward to child processes and upward to parent processes.
	pub fn update_process_subject_permissions(
		&mut self,
		id: &tg::process::Id,
		subject: &tg::authorization::Subject,
		permissions: tg::authorization::permission::process::Set,
	) {
		if permissions.is_empty() {
			return;
		}
		let normalized = Self::normalize_process_subject_permissions(permissions);
		let (key, node) = self
			.nodes
			.get_or_insert_with(id.clone().into(), || Node::Process(ProcessNode::default()));
		let node = node.unwrap_process_mut();
		let previous = node.subject_permissions.get(subject).copied();
		let updated = match previous {
			Some(mut existing) => {
				existing.insert(normalized);
				existing
			},
			None => normalized,
		};
		node.subject_permissions.insert(subject.clone(), updated);
		if previous != Some(updated) {
			self.queue_local(key);
		}
		self.propagate_process_subject_permissions(key, subject);
		self.propagate_local();
	}

	fn normalize_process_subject_permissions(
		permissions: tg::authorization::permission::process::Set,
	) -> tg::authorization::permission::process::Set {
		let tg::authorization::permission::Set::Process(normalized) =
			Self::normalize_permissions(tg::authorization::permission::Set::Process(permissions))
		else {
			unreachable!();
		};
		normalized
	}

	/// Propagate per-subject object permissions downward (`Subtree` to children) and upward (`Node` + all children `Subtree` -> `Subtree` on object parents, and into `ProcessObject` parents).
	pub(super) fn propagate_subject_permissions(
		&mut self,
		start: NodeKey,
		subject: &tg::authorization::Subject,
	) {
		let mut full = tg::authorization::permission::object::Set::NODE;
		full.insert(tg::authorization::permission::object::Set::SUBTREE);

		let mut down = VecDeque::new();
		let mut up = VecDeque::new();
		let mut process_parents = Vec::new();

		// Check if `start` already has `Subtree` or can immediately upgrade from `Node` because all its children have `Subtree`.
		if let Some((_, Node::Object(node))) = self.nodes.get_by_key(start) {
			let perms = node
				.subject_permissions
				.get(subject)
				.copied()
				.unwrap_or_default();
			if perms.contains(tg::authorization::permission::object::Set::SUBTREE) {
				down.push_back(start);
				up.push_back(start);
			} else if perms.contains(tg::authorization::permission::object::Set::NODE)
				&& self.all_object_children_have_subject_subtree(start, subject)
			{
				if let Some((_, Node::Object(node))) = self.nodes.get_by_key_mut(start) {
					node.subject_permissions.insert(subject.clone(), full);
				}
				self.queue_local(start);
				up.push_back(start);
			}
		}

		// Propagate `Subtree` downward to known children.
		while let Some(key) = down.pop_front() {
			let children = self
				.nodes
				.get_by_key(key)
				.and_then(|(_, node)| node.unwrap_object_ref().children.clone())
				.unwrap_or_default();
			for child in children {
				let Some((_, Node::Object(child_node))) = self.nodes.get_by_key_mut(child) else {
					continue;
				};
				let existing = child_node
					.subject_permissions
					.get(subject)
					.copied()
					.unwrap_or_default();
				if existing.contains(tg::authorization::permission::object::Set::SUBTREE) {
					continue;
				}
				child_node.subject_permissions.insert(subject.clone(), full);
				self.queue_local(child);
				down.push_back(child);
				up.push_back(child);
			}
		}

		// Propagate `Subtree` upward to object parents and record process parents to recompute.
		while let Some(key) = up.pop_front() {
			let mut object_parents = Vec::new();
			if let Some((_, node)) = self.nodes.get_by_key(key) {
				for parent in node.parents() {
					match parent {
						Parent::Object(parent_key) => object_parents.push(*parent_key),
						Parent::ProcessObject {
							key: parent_key, ..
						} => {
							process_parents.push(*parent_key);
						},
						Parent::Node(_) | Parent::Process(_) => {},
					}
				}
			}
			for parent in object_parents {
				let Some((_, Node::Object(parent_node))) = self.nodes.get_by_key(parent) else {
					continue;
				};
				let perms = parent_node
					.subject_permissions
					.get(subject)
					.copied()
					.unwrap_or_default();
				if perms.contains(tg::authorization::permission::object::Set::SUBTREE)
					|| !perms.contains(tg::authorization::permission::object::Set::NODE)
				{
					continue;
				}
				if !self.all_object_children_have_subject_subtree(parent, subject) {
					continue;
				}
				if let Some((_, Node::Object(parent_node))) = self.nodes.get_by_key_mut(parent) {
					parent_node
						.subject_permissions
						.insert(subject.clone(), full);
				}
				self.queue_local(parent);
				up.push_back(parent);
			}
		}

		for parent in process_parents {
			self.propagate_process_subject_permissions(parent, subject);
		}
	}

	/// Propagate per-subject process permissions downward (`Subtree*` to child processes) and upward (recomputing `Node*Objects`, `Subtree`, and `Subtree*Objects` from objects and child processes).
	pub(super) fn propagate_process_subject_permissions(
		&mut self,
		start: NodeKey,
		subject: &tg::authorization::Subject,
	) {
		let mut down = VecDeque::new();
		let mut up = VecDeque::new();
		down.push_back(start);
		up.push_back(start);

		// First derive any aggregate permissions already satisfied on `start`, then propagate `Subtree*` downward.
		while let Some(key) = down.pop_front() {
			let derived = self.compute_process_subject_derived_permissions(key, subject);
			let (changed, inheritable, children) = {
				let Some((_, Node::Process(node))) = self.nodes.get_by_key_mut(key) else {
					continue;
				};
				let previous = node
					.subject_permissions
					.get(subject)
					.copied()
					.unwrap_or_else(tg::authorization::permission::process::Set::empty);
				let mut updated = previous;
				updated.insert(derived);
				let updated = Self::normalize_process_subject_permissions(updated);
				let changed = updated != previous;
				if changed {
					node.subject_permissions.insert(subject.clone(), updated);
				}
				let inheritable = Self::process_inheritable_subject_permissions(updated);
				let children = node.children.clone().unwrap_or_default();
				(changed, inheritable, children)
			};
			if changed {
				self.queue_local(key);
				up.push_back(key);
			}
			if inheritable.is_empty() {
				continue;
			}
			for child in children {
				let Some((_, Node::Process(child_node))) = self.nodes.get_by_key_mut(child) else {
					continue;
				};
				let previous = child_node
					.subject_permissions
					.get(subject)
					.copied()
					.unwrap_or_else(tg::authorization::permission::process::Set::empty);
				let mut updated = previous;
				updated.insert(inheritable);
				let updated = Self::normalize_process_subject_permissions(updated);
				if updated == previous {
					continue;
				}
				child_node
					.subject_permissions
					.insert(subject.clone(), updated);
				self.queue_local(child);
				down.push_back(child);
				up.push_back(child);
			}
		}

		// Recompute derived permissions upward across parent processes.
		while let Some(key) = up.pop_front() {
			let derived = self.compute_process_subject_derived_permissions(key, subject);
			let changed = {
				let Some((_, Node::Process(node))) = self.nodes.get_by_key_mut(key) else {
					continue;
				};
				let previous = node
					.subject_permissions
					.get(subject)
					.copied()
					.unwrap_or_else(tg::authorization::permission::process::Set::empty);
				let mut updated = previous;
				updated.insert(derived);
				let updated = Self::normalize_process_subject_permissions(updated);
				if updated == previous {
					false
				} else {
					node.subject_permissions.insert(subject.clone(), updated);
					self.queue_local(key);
					true
				}
			};
			if changed || key == start {
				let parents = self.nodes.get_by_key(key).map_or_default(|(_, node)| {
					node.parents()
						.iter()
						.filter_map(|parent| match parent {
							Parent::Process(parent_key) => Some(*parent_key),
							_ => None,
						})
						.collect::<Vec<_>>()
				});
				for parent in parents {
					up.push_back(parent);
				}
			}
		}
	}

	fn process_inheritable_subject_permissions(
		permissions: tg::authorization::permission::process::Set,
	) -> tg::authorization::permission::process::Set {
		use tg::authorization::permission::process::Set;
		let mut inheritable = Set::empty();
		for flag in [
			Set::SUBTREE,
			Set::SUBTREE_COMMAND_OBJECTS,
			Set::SUBTREE_ERROR_OBJECTS,
			Set::SUBTREE_LOG_OBJECTS,
			Set::SUBTREE_OUTPUT_OBJECTS,
		] {
			if permissions.contains(flag) {
				inheritable.insert(flag);
			}
		}
		inheritable
	}

	fn compute_process_subject_derived_permissions(
		&self,
		key: NodeKey,
		subject: &tg::authorization::Subject,
	) -> tg::authorization::permission::process::Set {
		use tg::authorization::permission::process::Set;
		let Some((_, Node::Process(node))) = self.nodes.get_by_key(key) else {
			return Set::empty();
		};
		let current = node
			.subject_permissions
			.get(subject)
			.copied()
			.unwrap_or_else(Set::empty);
		if !current.contains(Set::NODE) {
			return Set::empty();
		}
		let Some(objects) = &node.objects else {
			return Set::empty();
		};
		let mut derived = current;

		let all_objects_of_kind = |kind: tangram_index::process::object::Kind| -> bool {
			objects
				.iter()
				.filter(|(_, object_kind)| *object_kind == kind)
				.all(|(object_key, _)| {
					self.nodes
						.get_by_key(*object_key)
						.is_some_and(|(_, child_node)| {
							let Node::Object(child_node) = child_node else {
								return false;
							};
							child_node
								.subject_permissions
								.get(subject)
								.is_some_and(|perms| {
									perms.contains(
										tg::authorization::permission::object::Set::SUBTREE,
									)
								})
						})
				})
		};
		for (kind, flag) in [
			(
				tangram_index::process::object::Kind::Command,
				Set::NODE_COMMAND_OBJECTS,
			),
			(
				tangram_index::process::object::Kind::Error,
				Set::NODE_ERROR_OBJECTS,
			),
			(
				tangram_index::process::object::Kind::Log,
				Set::NODE_LOG_OBJECTS,
			),
			(
				tangram_index::process::object::Kind::Output,
				Set::NODE_OUTPUT_OBJECTS,
			),
		] {
			if all_objects_of_kind(kind) {
				derived.insert(flag);
			}
		}

		if let Some(children) = &node.children {
			let all_children_have = |flag: Set| -> bool {
				children.iter().all(|&child| {
					self.nodes.get_by_key(child).is_some_and(|(_, child_node)| {
						let Node::Process(child_node) = child_node else {
							return false;
						};
						child_node
							.subject_permissions
							.get(subject)
							.is_some_and(|perms| perms.contains(flag))
					})
				})
			};
			if all_children_have(Set::SUBTREE) {
				derived.insert(Set::SUBTREE);
			}
			for (node_flag, subtree_flag) in [
				(Set::NODE_COMMAND_OBJECTS, Set::SUBTREE_COMMAND_OBJECTS),
				(Set::NODE_ERROR_OBJECTS, Set::SUBTREE_ERROR_OBJECTS),
				(Set::NODE_LOG_OBJECTS, Set::SUBTREE_LOG_OBJECTS),
				(Set::NODE_OUTPUT_OBJECTS, Set::SUBTREE_OUTPUT_OBJECTS),
			] {
				if derived.contains(node_flag) && all_children_have(subtree_flag) {
					derived.insert(subtree_flag);
				}
			}
		}

		derived
	}

	fn all_object_children_have_subject_subtree(
		&self,
		key: NodeKey,
		subject: &tg::authorization::Subject,
	) -> bool {
		let Some((_, Node::Object(node))) = self.nodes.get_by_key(key) else {
			return false;
		};
		let Some(children) = &node.children else {
			return false;
		};
		children.iter().all(|&child| {
			self.nodes.get_by_key(child).is_some_and(|(_, child_node)| {
				let Node::Object(child_node) = child_node else {
					return false;
				};
				child_node
					.subject_permissions
					.get(subject)
					.is_some_and(|perms| {
						perms.contains(tg::authorization::permission::object::Set::SUBTREE)
					})
			})
		})
	}

	/// Check whether an object achieves the requested availability for the given subject.
	pub fn is_object_available_for_subject(
		&mut self,
		id: &tg::object::Id,
		subject: Option<&tg::authorization::Subject>,
		availability: &tg::object::Availability,
	) -> bool {
		let Some(key) = self.nodes.get_key(&tg::Id::from(id.clone())) else {
			return false;
		};
		if !availability.subtree {
			let Some((_, Node::Object(node))) = self.nodes.get_by_key(key) else {
				return false;
			};
			if !node.local_storage.contains(tg::object::storage::Set::NODE) {
				return false;
			}
			return subject.is_none_or(|subject| {
				node.subject_permissions
					.get(subject)
					.is_some_and(|permissions| {
						permissions.contains(tg::authorization::permission::object::Set::NODE)
					})
			});
		}
		let mut visited = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
		self.is_object_key_subtree_available_for_subject(key, subject, &mut visited)
	}

	fn is_object_key_subtree_available_for_subject(
		&mut self,
		key: NodeKey,
		subject: Option<&tg::authorization::Subject>,
		visited: &mut HashSet<NodeKey, fnv::FnvBuildHasher>,
	) -> bool {
		let Some((_, Node::Object(node))) = self.nodes.get_by_key(key) else {
			return false;
		};
		if !node
			.local_storage
			.contains(tg::object::storage::Set::SUBTREE)
		{
			return false;
		}
		let Some(subject) = subject else {
			return true;
		};
		if node
			.subject_permissions
			.get(subject)
			.is_some_and(|permissions| {
				permissions.contains(tg::authorization::permission::object::Set::SUBTREE)
			}) {
			return true;
		}
		let node_proven = node
			.subject_permissions
			.get(subject)
			.is_some_and(|permissions| {
				permissions.contains(tg::authorization::permission::object::Set::NODE)
			});
		if !node_proven {
			return false;
		}
		let Some(children) = node.children.clone() else {
			return false;
		};
		if !visited.insert(key) {
			return false;
		}
		for child in children {
			if !self.is_object_key_subtree_available_for_subject(child, Some(subject), visited) {
				return false;
			}
		}
		if let Some((_, Node::Object(node))) = self.nodes.get_by_key_mut(key) {
			let mut permissions = tg::authorization::permission::object::Set::NODE;
			permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
			node.subject_permissions
				.entry(subject.clone())
				.and_modify(|existing| existing.insert(permissions))
				.or_insert(permissions);
		}
		true
	}

	/// Return the process availability currently proven for the given subject, or `None` if the process node itself is not yet stored and authorized.
	#[must_use]
	pub fn process_availability_for_subject(
		&self,
		id: &tg::process::Id,
		subject: Option<&tg::authorization::Subject>,
	) -> Option<tg::process::Availability> {
		use {
			tg::authorization::permission::process::Set as PermissionSet,
			tg::process::storage::Set as StorageSet,
		};
		let node = self
			.nodes
			.get(&tg::Id::from(id.clone()))?
			.unwrap_process_ref();
		let storage = node.local_storage;
		if !storage.contains(StorageSet::NODE) {
			return None;
		}
		let permissions = match subject {
			Some(subject) => {
				let permissions = node.subject_permissions.get(subject).copied()?;
				if !permissions.contains(PermissionSet::NODE) {
					return None;
				}
				Some(permissions)
			},
			None => None,
		};
		let has = |storage_flag: StorageSet, permission_flag: PermissionSet| -> bool {
			storage.contains(storage_flag)
				&& permissions.is_none_or(|permissions| permissions.contains(permission_flag))
		};
		let availability = tg::process::Availability {
			node_command_objects: has(
				StorageSet::NODE_COMMAND_OBJECTS,
				PermissionSet::NODE_COMMAND_OBJECTS,
			),
			node_error_objects: has(
				StorageSet::NODE_ERROR_OBJECTS,
				PermissionSet::NODE_ERROR_OBJECTS,
			),
			node_log_objects: has(
				StorageSet::NODE_LOG_OBJECTS,
				PermissionSet::NODE_LOG_OBJECTS,
			),
			node_output_objects: has(
				StorageSet::NODE_OUTPUT_OBJECTS,
				PermissionSet::NODE_OUTPUT_OBJECTS,
			),
			subtree: has(StorageSet::SUBTREE, PermissionSet::SUBTREE),
			subtree_command_objects: has(
				StorageSet::SUBTREE_COMMAND_OBJECTS,
				PermissionSet::SUBTREE_COMMAND_OBJECTS,
			),
			subtree_error_objects: has(
				StorageSet::SUBTREE_ERROR_OBJECTS,
				PermissionSet::SUBTREE_ERROR_OBJECTS,
			),
			subtree_log_objects: has(
				StorageSet::SUBTREE_LOG_OBJECTS,
				PermissionSet::SUBTREE_LOG_OBJECTS,
			),
			subtree_output_objects: has(
				StorageSet::SUBTREE_OUTPUT_OBJECTS,
				PermissionSet::SUBTREE_OUTPUT_OBJECTS,
			),
		};
		Some(availability)
	}

	/// Return whether `actual` process availability satisfies every flag required by `required`.
	#[must_use]
	pub fn process_availability_satisfies(
		actual: &tg::process::Availability,
		required: &tg::process::Availability,
	) -> bool {
		(!required.node_command_objects || actual.node_command_objects)
			&& (!required.node_error_objects || actual.node_error_objects)
			&& (!required.node_log_objects || actual.node_log_objects)
			&& (!required.node_output_objects || actual.node_output_objects)
			&& (!required.subtree || actual.subtree)
			&& (!required.subtree_command_objects || actual.subtree_command_objects)
			&& (!required.subtree_error_objects || actual.subtree_error_objects)
			&& (!required.subtree_log_objects || actual.subtree_log_objects)
			&& (!required.subtree_output_objects || actual.subtree_output_objects)
	}

	/// Check whether a process achieves the requested availability for the given subject.
	#[must_use]
	pub fn is_process_available_for_subject(
		&self,
		id: &tg::process::Id,
		subject: Option<&tg::authorization::Subject>,
		required: &tg::process::Availability,
	) -> bool {
		self.process_availability_for_subject(id, subject)
			.is_some_and(|actual| Self::process_availability_satisfies(&actual, required))
	}

	/// Return whether a root has achieved its requested availability.
	pub fn is_root_complete(&mut self, root: &Root) -> bool {
		let subject = Self::principal_subject(&root.principal);
		match &root.availability {
			tg::Availability::Object(availability) => {
				let Ok(id) = tg::object::Id::try_from(root.id.clone()) else {
					return false;
				};
				self.is_object_available_for_subject(&id, subject.as_ref(), availability)
			},
			tg::Availability::Process(availability) => {
				let Ok(id) = tg::process::Id::try_from(root.id.clone()) else {
					return false;
				};
				self.is_process_available_for_subject(&id, subject.as_ref(), availability)
			},
		}
	}

	/// Return all newly complete roots and mark them as flushing so each is indexed once.
	pub fn take_complete_roots(&mut self) -> Vec<Root> {
		let candidates = self
			.roots
			.values()
			.filter(|root| !root.flushing)
			.cloned()
			.collect::<Vec<_>>();
		let mut complete = Vec::new();
		for root in candidates {
			if self.is_root_complete(&root) {
				if let Some(entry) = self.roots.get_mut(&root.sequence) {
					entry.flushing = true;
				}
				complete.push(root);
			}
		}
		complete
	}

	/// Mark a root as indexed after its index batch finishes, stamping `indexed_at` on its subgraph so its nodes can linger and then be collected in-place.
	pub fn mark_root_indexed(&mut self, sequence: u64, now: Instant) {
		let Some(root) = self.roots.remove(&sequence) else {
			return;
		};
		let Ok(keys) = self.topological_order(Some(&[root.id])) else {
			return;
		};
		for key in keys {
			let Some((_, node)) = self.nodes.get_by_key_mut(key) else {
				continue;
			};
			match node {
				Node::Object(node) => {
					if node.marked {
						node.indexed = true;
					}
					node.indexed_at = Some(now);
				},
				Node::Process(node) => {
					if node.marked {
						node.indexed = true;
					}
					node.indexed_at = Some(now);
				},
				_ => {},
			}
		}
	}

	/// Remove a root that failed.
	pub fn fail_root(&mut self, sequence: u64) {
		self.roots.remove(&sequence);
	}

	/// Remove and return all non-flushing roots matching `principal` (when provided) whose subgraph structurally depends on `id`.
	pub fn fail_roots_depending_on(
		&mut self,
		id: &tg::Id,
		principal: Option<&tg::Principal>,
	) -> Vec<Root> {
		match self.nodes.get_mut(id) {
			Some(Node::Object(node)) => node.requested = None,
			Some(Node::Process(node)) => node.requested = None,
			_ => {},
		}
		let sequences = self
			.roots
			.values()
			.filter(|root| {
				!root.flushing
					&& principal.is_none_or(|expected| &root.principal == expected)
					&& self.is_structural_descendant(&root.id, id)
			})
			.map(|root| root.sequence)
			.collect::<Vec<_>>();
		sequences
			.into_iter()
			.filter_map(|sequence| self.roots.remove(&sequence))
			.collect()
	}

	#[must_use]
	pub fn is_structural_descendant(&self, root: &tg::Id, node: &tg::Id) -> bool {
		if root == node {
			return true;
		}
		let Some(root_key) = self.nodes.get_key(root) else {
			return false;
		};
		let Some(node_key) = self.nodes.get_key(node) else {
			return false;
		};
		let mut visited = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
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
				match parent {
					Parent::Object(parent_key)
					| Parent::Process(parent_key)
					| Parent::ProcessObject {
						key: parent_key, ..
					} => {
						stack.push(*parent_key);
					},
					Parent::Node(_) => {},
				}
			}
		}
		false
	}

	/// Mark a node as having had its bytes received and validated on this sync stream (prior to cache store completion).
	pub fn mark_node_received(&mut self, id: &tg::Id) {
		match self.nodes.get_mut(id) {
			Some(Node::Object(node)) => node.received = true,
			Some(Node::Process(node)) => node.received = true,
			_ => {},
		}
	}

	#[must_use]
	pub fn node_received(&self, id: &tg::Id) -> bool {
		match self.nodes.get(id) {
			Some(Node::Object(node)) => node.received,
			Some(Node::Process(node)) => node.received,
			_ => false,
		}
	}

	#[must_use]
	pub fn node_stored(&self, id: &tg::Id) -> bool {
		match self.nodes.get(id) {
			Some(Node::Object(node)) => {
				node.marked || node.local_storage.contains(tg::object::storage::Set::NODE)
			},
			Some(Node::Process(node)) => {
				node.marked || node.local_storage.contains(tg::process::storage::Set::NODE)
			},
			_ => false,
		}
	}

	#[must_use]
	pub fn object_stored_subtree(&self, id: &tg::object::Id) -> bool {
		self.nodes
			.get(&tg::Id::from(id.clone()))
			.is_some_and(|node| {
				let node = node.unwrap_object_ref();
				node.marked_subtree
					|| node
						.local_storage
						.contains(tg::object::storage::Set::SUBTREE)
			})
	}

	#[must_use]
	pub fn object_children(&self, id: &tg::object::Id) -> Option<Vec<tg::object::Id>> {
		let node = self
			.nodes
			.get(&tg::Id::from(id.clone()))?
			.unwrap_object_ref();
		let children = node.children.as_ref()?;
		let mut ids = Vec::with_capacity(children.len());
		for &child in children {
			let (child_id, _) = self.nodes.get_by_key(child)?;
			if let Ok(child_id) = tg::object::Id::try_from(child_id.clone()) {
				ids.push(child_id);
			}
		}
		Some(ids)
	}

	#[must_use]
	pub fn process_data(&self, id: &tg::process::Id) -> Option<tg::process::Data> {
		let node = self
			.nodes
			.get(&tg::Id::from(id.clone()))?
			.unwrap_process_ref();
		node.data.clone()
	}

	/// Return whether an object node has its bytes stored and children known in the graph (avoiding redundant transfers when only authorization for a new principal is needed).
	#[must_use]
	pub fn object_marked_with_children(&self, id: &tg::object::Id) -> Option<Vec<tg::object::Id>> {
		let node = self
			.nodes
			.get(&tg::Id::from(id.clone()))?
			.unwrap_object_ref();
		if !node.marked {
			return None;
		}
		let children = node.children.as_ref()?;
		let mut ids = Vec::with_capacity(children.len());
		for &child in children {
			let (child_id, _) = self.nodes.get_by_key(child)?;
			if let Ok(child_id) = tg::object::Id::try_from(child_id.clone()) {
				ids.push(child_id);
			}
		}
		Some(ids)
	}

	/// Return whether a process node has its data stored in the graph (avoiding redundant transfers when only authorization for a new principal is needed).
	#[must_use]
	pub fn process_marked_with_data(&self, id: &tg::process::Id) -> Option<tg::process::Data> {
		let node = self
			.nodes
			.get(&tg::Id::from(id.clone()))?
			.unwrap_process_ref();
		if !node.marked {
			return None;
		}
		node.data.clone()
	}

	/// Collect lingering nodes that are no longer referenced by any unindexed root and have passed `linger_time_to_live` or exceed `linger_capacity`.
	pub fn gc(
		&mut self,
		now: Instant,
		linger_time_to_live: Duration,
		linger_capacity: usize,
	) -> usize {
		// Pin every node reachable from an active (unindexed) root.
		let mut pinned = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
		let mut stack = self
			.roots
			.values()
			.filter_map(|root| self.nodes.get_key(&root.id))
			.collect::<Vec<_>>();
		while let Some(key) = stack.pop() {
			if !pinned.insert(key) {
				continue;
			}
			let Some((_, node)) = self.nodes.get_by_key(key) else {
				continue;
			};
			if let Some(children) = node.children() {
				stack.extend(children.iter().copied());
			}
			match node {
				Node::Object(object) => {
					stack.extend(object.remote_children.iter().copied());
				},
				Node::Process(process) => {
					if let Some(objects) = process.objects() {
						stack.extend(objects.iter().map(|(key, _)| *key));
					}
					stack.extend(process.remote_children.iter().copied());
					stack.extend(process.remote_objects.iter().map(|(key, _)| *key));
				},
				_ => {},
			}
		}

		// Stamp `indexed_at` on orphaned unpinned nodes and collect all unpinned object and process nodes with their timestamps.
		let mut orphaned = Vec::new();
		let mut lingering = Vec::<(Instant, NodeKey)>::new();
		for (key, _, node) in self.nodes.iter() {
			if pinned.contains(&key) {
				continue;
			}
			let indexed_at = match node {
				Node::Object(object) => object.indexed_at,
				Node::Process(process) => process.indexed_at,
				_ => continue,
			};
			if let Some(indexed_at) = indexed_at {
				lingering.push((indexed_at, key));
			} else {
				orphaned.push(key);
				lingering.push((now, key));
			}
		}
		for key in orphaned {
			match self.nodes.get_by_key_mut(key) {
				Some((_, Node::Object(object))) => object.indexed_at = Some(now),
				Some((_, Node::Process(process))) => process.indexed_at = Some(now),
				_ => {},
			}
		}
		if lingering.is_empty() {
			return 0;
		}

		// Select expired nodes and any overflow beyond linger_capacity (oldest first).
		lingering.sort_by_key(|(indexed_at, _)| *indexed_at);
		let mut evict = HashSet::<NodeKey, fnv::FnvBuildHasher>::default();
		let mut remaining = lingering.len();
		for (indexed_at, key) in lingering {
			let expired = now.saturating_duration_since(indexed_at) >= linger_time_to_live;
			if expired || remaining > linger_capacity {
				evict.insert(key);
				remaining -= 1;
			}
		}
		if evict.is_empty() {
			return 0;
		}

		// Keep any candidate reachable from a surviving parent, so no surviving node holds a dangling child key.
		let mut keep_queue = VecDeque::new();
		for &key in &evict {
			let Some((_, node)) = self.nodes.get_by_key(key) else {
				continue;
			};
			let has_surviving_parent = node
				.parents()
				.iter()
				.any(|parent| !evict.contains(&parent.key()));
			if has_surviving_parent {
				keep_queue.push_back(key);
			}
		}
		for &key in &keep_queue {
			evict.remove(&key);
		}
		while let Some(key) = keep_queue.pop_front() {
			let Some((_, node)) = self.nodes.get_by_key(key) else {
				continue;
			};
			if let Some(children) = node.children() {
				for &child in children {
					if evict.remove(&child) {
						keep_queue.push_back(child);
					}
				}
			}
			match node {
				Node::Object(object) => {
					for &child in &object.remote_children {
						if evict.remove(&child) {
							keep_queue.push_back(child);
						}
					}
				},
				Node::Process(process) => {
					if let Some(objects) = process.objects() {
						for &(object_key, _) in objects {
							if evict.remove(&object_key) {
								keep_queue.push_back(object_key);
							}
						}
					}
					for &child in &process.remote_children {
						if evict.remove(&child) {
							keep_queue.push_back(child);
						}
					}
					for &(object_key, _) in &process.remote_objects {
						if evict.remove(&object_key) {
							keep_queue.push_back(object_key);
						}
					}
				},
				_ => {},
			}
		}
		if evict.is_empty() {
			return 0;
		}

		// Detach evicted parents from surviving children and remove evicted nodes in-place.
		let evicted_keys = evict.iter().copied().collect::<Vec<_>>();
		for &key in &evicted_keys {
			let mut children = Vec::new();
			if let Some((_, node)) = self.nodes.get_by_key(key) {
				if let Some(node_children) = node.children() {
					children.extend(node_children.iter().copied());
				}
				match node {
					Node::Object(object) => {
						children.extend(object.remote_children.iter().copied());
					},
					Node::Process(process) => {
						if let Some(objects) = process.objects() {
							children.extend(objects.iter().map(|(key, _)| *key));
						}
						children.extend(process.remote_children.iter().copied());
						children.extend(process.remote_objects.iter().map(|(key, _)| *key));
					},
					_ => {},
				}
			}
			for child in children {
				if evict.contains(&child) {
					continue;
				}
				if let Some((_, child_node)) = self.nodes.get_by_key_mut(child) {
					child_node
						.parents_mut()
						.retain(|parent| parent.key() != key);
				}
			}
		}
		let mut removed = 0;
		for key in evicted_keys {
			self.local_queued.remove(&key);
			let Some((id, node)) = self.nodes.remove_by_key(key) else {
				continue;
			};
			removed += 1;
			if self.local_roots.remove(&id) && !node.local_end() {
				self.local_pending_roots = self.local_pending_roots.saturating_sub(1);
			}
			if self.remote_roots.remove(&id) && !node.remote_end() {
				self.remote_pending_roots = self.remote_pending_roots.saturating_sub(1);
			}
			self.location_tokens.remove(&id);
			if let Ok(object_id) = tg::object::Id::try_from(id) {
				self.checkout_objects.remove(&object_id);
				self.checkout_queued_objects.remove(&object_id);
				if let Ok(artifact_id) = tg::artifact::Id::try_from(object_id) {
					self.checkouts.remove(&artifact_id);
				}
			}
		}

		removed
	}
}
