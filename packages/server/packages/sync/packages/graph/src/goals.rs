use {super::Graph, tangram_client::prelude::*};

impl Graph {
	/// Merge a get's requirements and return any container already received whose children need the stronger goal.
	pub fn require_local_process(
		&mut self,
		id: &tg::Id,
		goal: &tg::process::Availability,
	) -> Option<&tg::sync::PutNodeMessage> {
		if id.kind().is_object() || !Self::process_any_available(goal) {
			return None;
		}
		let current = self.local_process_goals.entry(id.clone()).or_default();
		if Self::process_available(current, goal) {
			return None;
		}
		current.merge(goal);
		Self::normalize_process_availability(current);
		let index = self.nodes.get_index_of(id)?;
		self.update_local_end(index);
		let node = self.nodes.get_mut(id).unwrap();
		if let super::Node::Process(node) = node {
			node.requested = None;
			return None;
		}
		let node = node.unwrap_database_mut();
		node.local_requested = false;

		node.local_message.as_ref()
	}

	/// Merge a put's requirements and return whether the node's descendants were already requested and must be traversed again for the stronger goal.
	pub fn require_remote_process(
		&mut self,
		id: &tg::Id,
		goal: &tg::process::Availability,
	) -> bool {
		if id.kind().is_object() || !Self::process_any_available(goal) {
			return false;
		}
		let current = self.remote_process_goals.entry(id.clone()).or_default();
		if Self::process_available(current, goal) {
			return false;
		}
		current.merge(goal);
		Self::normalize_process_availability(current);
		let Some(node) = self.nodes.get_mut(id) else {
			return false;
		};
		let descendants = match node {
			super::Node::Process(node) => &mut node.remote_descendants,
			_ => &mut node.unwrap_database_mut().remote_descendants,
		};

		std::mem::replace(&mut descendants.requested, false)
	}

	#[must_use]
	pub fn local_process_goal(&self, id: &tg::Id) -> tg::process::Availability {
		self.local_process_goals
			.get(id)
			.cloned()
			.unwrap_or_default()
	}

	#[must_use]
	pub fn remote_process_goal(&self, id: &tg::Id) -> tg::process::Availability {
		self.remote_process_goals
			.get(id)
			.cloned()
			.unwrap_or_default()
	}

	#[must_use]
	pub fn process_available(
		availability: &tg::process::Availability,
		goal: &tg::process::Availability,
	) -> bool {
		let mut combined = availability.clone();
		combined.merge(goal);
		combined == *availability
	}

	#[must_use]
	pub fn needs_process_children(&self, id: &tg::process::Id) -> bool {
		let goal = self.local_process_goal(&id.clone().into());
		Self::process_any_available(&Self::process_availability_for_child(&goal))
	}

	#[must_use]
	pub fn process_goal_storage(goal: &tg::process::Availability) -> tg::process::storage::Set {
		use tg::process::storage::Set;
		let mut storage = Set::NODE;
		for (requested, flag) in [
			(goal.node_command_objects, Set::NODE_COMMAND_OBJECTS),
			(goal.node_error_objects, Set::NODE_ERROR_OBJECTS),
			(goal.node_log_objects, Set::NODE_LOG_OBJECTS),
			(goal.node_output_objects, Set::NODE_OUTPUT_OBJECTS),
			(goal.subtree, Set::SUBTREE),
			(goal.subtree_command_objects, Set::SUBTREE_COMMAND_OBJECTS),
			(goal.subtree_error_objects, Set::SUBTREE_ERROR_OBJECTS),
			(goal.subtree_log_objects, Set::SUBTREE_LOG_OBJECTS),
			(goal.subtree_output_objects, Set::SUBTREE_OUTPUT_OBJECTS),
		] {
			if requested {
				storage.insert(flag);
			}
		}
		storage
	}

	#[must_use]
	pub fn process_goal_permissions(
		goal: &tg::process::Availability,
	) -> tg::authorization::permission::Set {
		use tg::authorization::permission::{Set, process};
		let storage = Self::process_goal_storage(goal);
		let mut permissions = Set::Process(process::Set::NODE);
		if let Some(required) = Self::process_permissions_for_storage(storage) {
			permissions.insert(required);
		}
		permissions
	}
}
