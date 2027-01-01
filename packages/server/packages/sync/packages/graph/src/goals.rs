use {
	super::Graph, std::collections::BTreeMap, tangram_client::prelude::*,
	tg::authorization::Subject,
};

/// The parts of a node and its descendants to get.
#[derive(Default)]
pub(super) struct Goals {
	/// The parts that each subject needs.
	subjects: BTreeMap<Subject, tg::process::Availability>,

	/// The parts that any subject needs, which the peer sends once.
	union: tg::process::Availability,
}

impl Goals {
	/// Merge a subject's requirements, and return whether they increased.
	fn require(&mut self, subject: &Subject, goal: &tg::process::Availability) -> bool {
		if !self.subjects.contains_key(subject) {
			let goal = tg::process::Availability::default();
			self.subjects.insert(subject.clone(), goal);
		}
		let current = self.subjects.get_mut(subject).unwrap();
		if Graph::process_available(current, goal) {
			return false;
		}
		for current in [current, &mut self.union] {
			current.merge(goal);
			Graph::normalize_process_availability(current);
		}

		true
	}

	/// Forget the requirements of a subject that no longer needs the node.
	pub(super) fn remove(&mut self, subject: &Subject) {
		self.subjects.remove(subject);
	}

	fn get(&self, subject: &Subject) -> tg::process::Availability {
		self.subjects.get(subject).cloned().unwrap_or_default()
	}
}

impl Graph {
	/// Merge a subject's requirements into the node, and return whether they increased.
	pub(super) fn require_local_process(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		goal: &tg::process::Availability,
	) -> bool {
		if id.kind().is_object() || !Self::process_any_available(goal) {
			return false;
		}
		let goals = self.local_process_goals.entry(id.clone()).or_default();
		goals.require(subject, goal)
	}

	/// Whether a root needs the descendants of its node.
	#[must_use]
	pub fn root_descendants(root: &tg::sync::PutRootMessage) -> bool {
		match &root.availability {
			tg::Availability::Object(goal) => goal.subtree,
			tg::Availability::Process(goal) => {
				root.id.kind() != tg::id::Kind::Process || Self::process_any_available(goal)
			},
		}
	}

	/// Merge a put's requirements for a subject, and return whether the node's descendants were already requested and must be traversed again for the stronger goal. The peer asks again for the nodes of any subject other than the caller.
	pub(super) fn require_remote_process(
		&mut self,
		id: &tg::Id,
		subject: &Subject,
		goal: &tg::process::Availability,
	) -> bool {
		if id.kind().is_object() || !Self::process_any_available(goal) {
			return false;
		}
		let goals = self.remote_process_goals.entry(id.clone()).or_default();
		if !goals.require(subject, goal) || *subject != self.principal {
			return false;
		}

		self.nodes
			.get_mut(id)
			.is_some_and(|node| std::mem::replace(&mut node.remote_descendants.requested, false))
	}

	/// Get the parts of the node that any subject needs.
	pub(super) fn local_process_goal(&self, id: &tg::Id) -> tg::process::Availability {
		self.local_process_goals
			.get(id)
			.map_or_default(|goals| goals.union.clone())
	}

	/// Get the parts of the node that a subject needs.
	#[must_use]
	pub fn subject_process_goal(
		&self,
		id: &tg::Id,
		subject: &Subject,
	) -> tg::process::Availability {
		self.local_process_goals
			.get(id)
			.map_or_default(|goals| goals.get(subject))
	}

	/// Get the parts of the node to put for a subject.
	#[must_use]
	pub fn remote_process_goal(&self, id: &tg::Id, subject: &Subject) -> tg::process::Availability {
		self.remote_process_goals
			.get(id)
			.map_or_default(|goals| goals.get(subject))
	}

	pub(super) fn process_available(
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

	pub(super) fn process_goal_storage(
		goal: &tg::process::Availability,
	) -> tg::process::storage::Set {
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

	#[must_use]
	pub fn process_availability_for_child(
		availability: &tg::process::Availability,
	) -> tg::process::Availability {
		tg::process::Availability {
			node_command_objects: availability.subtree_command_objects,
			node_error_objects: availability.subtree_error_objects,
			node_log_objects: availability.subtree_log_objects,
			node_output_objects: availability.subtree_output_objects,
			subtree: availability.subtree,
			subtree_command_objects: availability.subtree_command_objects,
			subtree_error_objects: availability.subtree_error_objects,
			subtree_log_objects: availability.subtree_log_objects,
			subtree_output_objects: availability.subtree_output_objects,
		}
	}

	pub(super) fn normalize_process_availability(availability: &mut tg::process::Availability) {
		availability.node_command_objects |= availability.subtree_command_objects;
		availability.node_error_objects |= availability.subtree_error_objects;
		availability.node_log_objects |= availability.subtree_log_objects;
		availability.node_output_objects |= availability.subtree_output_objects;
	}

	pub(super) fn merge_process_availability(
		old: Option<&tg::process::Availability>,
		mut availability: tg::process::Availability,
	) -> tg::process::Availability {
		if let Some(old) = old {
			availability.merge(old);
		}

		availability
	}
}
