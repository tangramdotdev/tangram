use {
	super::{
		Graph, Inner, Node, Parent,
		state::{Aspects, Facts, Published},
	},
	tangram_client::prelude::*,
};

impl Graph {
	pub(super) fn insert_local_edge(&mut self, parent: Parent, child: usize) {
		let node = &mut self.nodes[child];
		if !node.parents.insert(parent) {
			return;
		}
		if matches!(parent, Parent::Node(_)) {
			self.queue_local(child);
			return;
		}

		// Account for facts already published by the child; pending changes will follow through the queue.
		let facts = Self::published_local_facts(node);
		self.queue_local(child);
		self.update_local_dependency(parent, None, &facts);
		let permissions = self.nodes[parent.index()].local_permissions;
		if let Some(permissions) = permissions {
			self.inherit_local_permissions(parent, child, permissions);
		}
	}

	#[must_use]
	fn published_local_facts(node: &Node) -> Published {
		match &node.inner {
			Inner::Object(inner) => Published {
				descendants_transferred: inner.state.descendants_transferred,
				node: inner.state.propagated.clone(),
				objects: Aspects::default(),
			},
			Inner::Process(inner) => inner.state.propagated.clone(),
			Inner::Database(_) => Published::default(),
		}
	}

	fn update_local_dependency(
		&mut self,
		parent: Parent,
		old: Option<&Published>,
		new: &Published,
	) {
		let node = &mut self.nodes[parent.index()];
		let update =
			|dependencies: &mut super::state::Dependencies, old: Option<&Facts>, new: &Facts| {
				if let Some(old) = old {
					dependencies.update(old, new);
				} else {
					dependencies.insert(new);
				}
			};
		match parent {
			Parent::Node(_) => return,
			Parent::Object(_) => {
				let state = &mut node.inner.unwrap_object_mut().state;
				update(
					&mut state.dependencies,
					old.map(|facts| &facts.node),
					&new.node,
				);
				// Count each child once, including one that was transferred before this edge was inserted.
				if new.descendants_transferred
					&& !old.is_some_and(|facts| facts.descendants_transferred)
				{
					state.transferred_children += 1;
				}
			},
			Parent::Process(_) => {
				let state = &mut node.inner.unwrap_process_mut().state;
				update(&mut state.children, old.map(|facts| &facts.node), &new.node);
				update(
					&mut state.subtree_objects.command_objects,
					old.map(|facts| &facts.objects.command_objects),
					&new.objects.command_objects,
				);
				update(
					&mut state.subtree_objects.error_objects,
					old.map(|facts| &facts.objects.error_objects),
					&new.objects.error_objects,
				);
				update(
					&mut state.subtree_objects.log_objects,
					old.map(|facts| &facts.objects.log_objects),
					&new.objects.log_objects,
				);
				update(
					&mut state.subtree_objects.output_objects,
					old.map(|facts| &facts.objects.output_objects),
					&new.objects.output_objects,
				);
			},
			Parent::ProcessObject { kind, .. } => {
				let state = &mut node.inner.unwrap_process_mut().state;
				update(
					state.objects.aspect_mut(kind),
					old.map(|facts| &facts.node),
					&new.node,
				);
				update(
					state.subtree_objects.aspect_mut(kind),
					old.map(|facts| &facts.node),
					&new.node,
				);
			},
		}
		self.queue_local(parent.index());
	}

	pub(super) fn queue_local(&mut self, index: usize) {
		// The local facts exist only for objects and processes.
		if matches!(self.nodes[index].inner, Inner::Database(_)) {
			return;
		}
		if self.local_queued.insert(index) {
			self.local_queue.push_back(index);
		}
	}

	fn inherit_local_permissions(
		&mut self,
		parent: Parent,
		child: usize,
		permissions: tg::authorization::permission::Set,
	) {
		let mut inherited = permissions.empty_like();
		for permission in permissions.iter() {
			let inheritable = match (parent, permission) {
				(
					Parent::Object(_),
					tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Subtree,
					),
				) => true,
				(Parent::Process(_), tg::authorization::Permission::Process(permission)) => {
					permission == permission.to_subtree()
				},
				_ => false,
			};
			if inheritable {
				inherited.insert(tg::authorization::permission::Set::from_permission(
					permission,
				));
			}
		}
		if inherited.is_empty() {
			return;
		}
		let node = &mut self.nodes[child];
		let permissions = &mut node.local_permissions;
		let previous = *permissions;
		Self::merge_local_permissions(permissions, inherited);
		if *permissions != previous {
			self.queue_local(child);
		}
	}

	pub(super) fn propagate_local(&mut self) {
		let mut changed = std::collections::BTreeSet::new();
		while let Some(index) = self.local_queue.pop_front() {
			self.local_queued.remove(&index);
			if self.changed.is_some() {
				changed.insert(self.nodes.get_index(index).unwrap().0.clone());
			}
			let node = &mut self.nodes[index];
			let old = Self::published_local_facts(node);
			Self::compute_local_state(node);
			Self::publish_local_facts(node);
			let new = Self::published_local_facts(node);
			let propagated_permissions = &mut node.propagated_permissions;
			let permissions = node.local_permissions.and_then(|permissions| {
				let mut change = permissions;
				if let Some(previous) = *propagated_permissions {
					change.remove(previous);
				}
				*propagated_permissions = Some(permissions);
				(!change.is_empty()).then_some(change)
			});
			let children =
				permissions.map(|_| node.remote_children.iter().copied().collect::<Vec<_>>());
			let parents = (old != new).then(|| node.parents.iter().copied().collect::<Vec<_>>());

			// Send each new permission down and each newly established aggregate fact up.
			if let Some(permissions) = permissions {
				let parent = match self.nodes[index].inner {
					Inner::Object(_) => Parent::Object(index),
					Inner::Process(_) => Parent::Process(index),
					Inner::Database(_) => Parent::Node(index),
				};
				for child in children.unwrap() {
					self.inherit_local_permissions(parent, child, permissions);
				}
			}
			if let Some(parents) = parents {
				for parent in parents {
					self.update_local_dependency(parent, Some(&old), &new);
				}
			}
		}
		if let Some(sender) = self
			.changed
			.as_ref()
			.and_then(tokio::sync::mpsc::WeakUnboundedSender::upgrade)
			&& !changed.is_empty()
		{
			sender.send(changed.into_iter().collect()).ok();
		}
	}

	fn compute_local_state(node: &mut Node) {
		match &mut node.inner {
			Inner::Object(inner) => {
				let children = inner.state.dependencies.facts();
				if node.children.is_some() {
					if inner.local_storage.contains(tg::object::storage::Set::NODE)
						&& children.storage
					{
						inner
							.local_storage
							.insert(tg::object::storage::Set::SUBTREE);
					}
					if children.permissions
						&& node.local_permissions.is_some_and(|permissions| {
							permissions.contains(tg::authorization::permission::Set::Object(
								tg::authorization::permission::object::Set::NODE,
							))
						}) {
						Self::merge_local_permissions(
							&mut node.local_permissions,
							tg::authorization::permission::Set::Object(
								tg::authorization::permission::object::Set::SUBTREE,
							),
						);
					}
					if let Some(metadata) = &mut inner.metadata {
						let subtree = tg::object::metadata::Subtree {
							count: children.metadata.count.map(|count| count + 1),
							depth: children.metadata.depth.map(|depth| depth + 1),
							size: children.metadata.size.map(|size| size + metadata.node.size),
							solvable: children
								.metadata
								.solvable
								.map(|solvable| solvable || metadata.node.solvable),
							solved: children
								.metadata
								.solved
								.map(|solved| solved && metadata.node.solved),
						};
						metadata.subtree.merge(&subtree);
					}
				}
				let availability =
					Self::compute_object_availability(inner.local_storage, node.local_permissions);
				inner.local_availability.get_or_insert_default().subtree |= availability;
			},
			Inner::Process(inner) => {
				if inner.objects.is_some() {
					let children_known = node.children.is_some();
					let children = inner.state.children.facts();
					let objects = inner.state.objects.map(super::state::Dependencies::facts);
					let subtree_objects = inner
						.state
						.subtree_objects
						.map(super::state::Dependencies::facts);
					let storage = [
						(
							objects.command_objects.storage,
							tg::process::storage::Set::NODE_COMMAND_OBJECTS,
						),
						(
							objects.error_objects.storage,
							tg::process::storage::Set::NODE_ERROR_OBJECTS,
						),
						(
							objects.log_objects.storage,
							tg::process::storage::Set::NODE_LOG_OBJECTS,
						),
						(
							objects.output_objects.storage,
							tg::process::storage::Set::NODE_OUTPUT_OBJECTS,
						),
						(
							children_known && children.storage,
							tg::process::storage::Set::SUBTREE,
						),
						(
							children_known && subtree_objects.command_objects.storage,
							tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS,
						),
						(
							children_known && subtree_objects.error_objects.storage,
							tg::process::storage::Set::SUBTREE_ERROR_OBJECTS,
						),
						(
							children_known && subtree_objects.log_objects.storage,
							tg::process::storage::Set::SUBTREE_LOG_OBJECTS,
						),
						(
							children_known && subtree_objects.output_objects.storage,
							tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS,
						),
					]
					.into_iter()
					.fold(
						tg::process::storage::Set::NODE,
						|mut storage, (stored, flag)| {
							if stored {
								storage.insert(flag);
							}
							storage
						},
					);
					if inner
						.local_storage
						.contains(tg::process::storage::Set::NODE)
					{
						inner.local_storage.insert(storage);
					}
					if Self::contains_process_permission(
						node.local_permissions,
						tg::authorization::permission::process::Permission::Node,
					) {
						use tg::authorization::permission::process::Set;
						let mut permissions = Set::empty();
						for (proven, permission) in [
							(
								objects.command_objects.permissions,
								Set::NODE_COMMAND_OBJECTS,
							),
							(objects.error_objects.permissions, Set::NODE_ERROR_OBJECTS),
							(objects.log_objects.permissions, Set::NODE_LOG_OBJECTS),
							(objects.output_objects.permissions, Set::NODE_OUTPUT_OBJECTS),
							(children_known && children.permissions, Set::SUBTREE),
							(
								children_known && subtree_objects.command_objects.permissions,
								Set::SUBTREE_COMMAND_OBJECTS,
							),
							(
								children_known && subtree_objects.error_objects.permissions,
								Set::SUBTREE_ERROR_OBJECTS,
							),
							(
								children_known && subtree_objects.log_objects.permissions,
								Set::SUBTREE_LOG_OBJECTS,
							),
							(
								children_known && subtree_objects.output_objects.permissions,
								Set::SUBTREE_OUTPUT_OBJECTS,
							),
						] {
							if proven {
								permissions.insert(permission);
							}
						}
						Self::merge_local_permissions(
							&mut node.local_permissions,
							tg::authorization::permission::Set::Process(permissions),
						);
					}
					// The process metadata aggregates numeric object facts; solvability belongs to objects.
					let metadata = |facts: &Facts| tg::object::metadata::Subtree {
						count: facts.metadata.count,
						depth: facts.metadata.depth,
						size: facts.metadata.size,
						solvable: None,
						solved: None,
					};
					let metadata = tg::process::Metadata {
						node: tg::process::metadata::Node {
							command_objects: metadata(&objects.command_objects),
							error_objects: metadata(&objects.error_objects),
							log_objects: metadata(&objects.log_objects),
							output_objects: metadata(&objects.output_objects),
						},
						subtree: if children_known {
							tg::process::metadata::Subtree {
								command_objects: metadata(&subtree_objects.command_objects),
								count: children.metadata.count.map(|count| count + 1),
								depth: Some(1),
								error_objects: metadata(&subtree_objects.error_objects),
								log_objects: metadata(&subtree_objects.log_objects),
								output_objects: metadata(&subtree_objects.output_objects),
							}
						} else {
							tg::process::metadata::Subtree::default()
						},
					};
					inner.metadata.get_or_insert_default().merge(&metadata);
				}
				let availability = Self::compute_process_availability_from_permissions(
					inner.local_storage,
					node.local_permissions,
				);
				inner
					.local_availability
					.get_or_insert_default()
					.merge(&availability);
			},
			Inner::Database(_) => (),
		}
	}

	fn publish_local_facts(node: &mut Node) {
		match &mut node.inner {
			Inner::Object(inner) => {
				let facts = Facts {
					metadata: inner
						.metadata
						.as_ref()
						.map_or_default(|metadata| metadata.subtree.clone()),
					permissions: node.local_permissions.is_some_and(|permissions| {
						permissions.contains(tg::authorization::permission::Set::Object(
							tg::authorization::permission::object::Set::SUBTREE,
						))
					}),
					storage: inner
						.local_storage
						.contains(tg::object::storage::Set::SUBTREE),
				};
				inner.state.propagated = facts;
				// Only the nodes that this connection transferred count.
				inner.state.descendants_transferred = node.transferred
					&& node
						.children
						.as_ref()
						.is_some_and(|children| inner.state.transferred_children == children.len());
			},
			Inner::Process(inner) => {
				let storage = inner.local_storage;
				let metadata = inner.metadata.clone().unwrap_or_default();
				let core = Facts {
					metadata: tg::object::metadata::Subtree {
						count: metadata.subtree.count,
						..Default::default()
					},
					permissions: Self::contains_process_permission(
						node.local_permissions,
						tg::authorization::permission::process::Permission::Subtree,
					),
					storage: storage.contains(tg::process::storage::Set::SUBTREE),
				};
				let objects = Aspects {
					command_objects: Facts {
						metadata: metadata.subtree.command_objects,
						permissions: Self::contains_process_permission(
							node.local_permissions,
							tg::authorization::permission::process::Permission::SubtreeCommandObjects,
						),
						storage: storage.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS),
					},
					error_objects: Facts {
						metadata: metadata.subtree.error_objects,
						permissions: Self::contains_process_permission(
							node.local_permissions,
							tg::authorization::permission::process::Permission::SubtreeErrorObjects,
						),
						storage: storage.contains(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS),
					},
					log_objects: Facts {
						metadata: metadata.subtree.log_objects,
						permissions: Self::contains_process_permission(
							node.local_permissions,
							tg::authorization::permission::process::Permission::SubtreeLogObjects,
						),
						storage: storage.contains(tg::process::storage::Set::SUBTREE_LOG_OBJECTS),
					},
					output_objects: Facts {
						metadata: metadata.subtree.output_objects,
						permissions: Self::contains_process_permission(
							node.local_permissions,
							tg::authorization::permission::process::Permission::SubtreeOutputObjects,
						),
						storage: storage.contains(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS),
					},
				};
				inner.state.propagated = Published {
					descendants_transferred: false,
					node: core,
					objects,
				};
			},
			Inner::Database(_) => (),
		}
	}
}
