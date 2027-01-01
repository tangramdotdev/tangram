use {
	super::*,
	crate::{UpdateObjectLocalArg, UpdateProcessLocalArg},
	tangram_client::authorization::permission::{object, process},
};

const NODE: Set = Set::Object(object::Set::NODE);
const PROCESS_NODE: Set = Set::Process(process::Set::NODE);
const SUBTREE: Set = Set::Object(object::Set::SUBTREE);

#[test]
fn skip_a_transferred_subtree_at_any_depth_on_the_same_runner() {
	for width in [16, 128] {
		let mut state = runner();
		let first = (id(), subject());
		let children = (0..width).map(|_| id()).collect::<Vec<_>>();
		add(&mut state, root(&first, 0));
		store(&mut state, &first, &children);
		for child in &children {
			store(&mut state, &(child.clone(), first.1.clone()), &[]);
		}
		for i in 1..=width {
			let parent = (id(), subject());
			let sibling = id();
			add(&mut state, root(&parent, i));
			store(&mut state, &parent, &[first.0.clone(), sibling.clone()]);
			let key = (sibling, parent.1.clone());
			assert_eq!(needed(&state), std::slice::from_ref(&key));
			store(&mut state, &key, &[]);

			// Submitting the directory itself requires the new subject to send only the directory.
			let key = (first.0.clone(), parent.1.clone());
			add(&mut state, root(&key, width + i));
			assert_eq!(needed(&state), std::slice::from_ref(&key));
			store(&mut state, &key, &children);
			assert_eq!(needed(&state), []);
			assert!(permitted(&state, &key, SUBTREE));
			assert!(!permitted(&state, &(parent.0, first.1.clone()), NODE));
		}
		assert_eq!(state.get.actions.roots.len() as u64, 2 * width + 1);
	}
}

#[test]
fn simultaneous_parents_get_the_shared_node_once() {
	for width in [16, 128] {
		let mut state = runner();
		let child = id();
		for i in 0..width {
			let parent = (id(), subject());
			add(&mut state, root(&parent, i));
			store(&mut state, &parent, std::slice::from_ref(&child));
		}
		let nodes = needed(&state);
		assert_eq!(nodes.len(), 1);
		store(&mut state, &nodes[0], &[]);
		assert_eq!(state.get.actions.roots.len() as u64, width);
		assert_eq!(state.get.count, 0);
	}
}

#[test]
fn a_shared_file_uses_one_blob_transfer_in_either_order() {
	for early in [true, false] {
		let mut state = runner();
		let child = (id(), subject());
		let blob = (id(), child.1.clone());
		let parent = (id(), subject());
		let file = (child.0.clone(), parent.1.clone());
		add(&mut state, root(&child, 0));
		store(&mut state, &child, std::slice::from_ref(&blob.0));
		if early {
			store(&mut state, &blob, &[]);
		}
		add(&mut state, root(&parent, 1));
		store(&mut state, &parent, std::slice::from_ref(&child.0));
		if !early {
			assert_eq!(needed(&state), std::slice::from_ref(&blob));
			assert!(state.get.actions.roots.is_empty());
			assert!(!permitted(&state, &file, NODE));
			let order = (
				tg::sync::Priority::High,
				Some(tg::sync::PushKind::ScheduledCommand),
			);
			state.promote_get(&parent, order);
			assert_eq!(state.try_get(&blob).unwrap().order, order);
			store(&mut state, &blob, &[]);
		}
		assert_eq!(state.get.actions.roots.len(), 2);
		assert_eq!(needed(&state), []);
		let graph = &mut state;
		let mut ids = graph.take_marked(&child.0, true);
		ids.extend(graph.take_marked(&parent.0, true));
		assert_eq!(ids.len(), 3);
		assert_eq!(state.get.count, 0);
	}
}

#[test]
fn a_failed_blob_transfer_resumes_for_the_other_subject() {
	let mut state = runner();
	let child = (id(), subject());
	let blob = (id(), child.1.clone());
	let parent = (child.0.clone(), subject());
	add(&mut state, root(&child, 0));
	store(&mut state, &child, std::slice::from_ref(&blob.0));
	add(&mut state, root(&parent, 1));
	fail(&mut state, &blob);
	assert!(state.get.actions.roots.is_empty());
	store(&mut state, &parent, std::slice::from_ref(&blob.0));
	store(&mut state, &(blob.0, parent.1), &[]);
	assert_eq!(sequences(&state), [1]);
}

#[test]
fn a_delegation_can_unblock_a_second_subject_during_a_transfer() {
	let mut state = runner();
	let a = (id(), subject());
	let b = (a.0.clone(), subject());
	let child = (id(), a.1.clone());
	add(&mut state, root(&a, 0));
	store(&mut state, &a, std::slice::from_ref(&child.0));
	add(&mut state, root(&b, 1));
	assert_eq!(needed(&state), std::slice::from_ref(&child));

	// The first subject cannot send the child. Its permission depends on the second subject completing the same root.
	miss(&mut state, &child);
	let entry = entry(&b.1, Some(&b.0));
	delegate(&mut state, &child, entry);
	store(&mut state, &b, std::slice::from_ref(&child.0));
	store(&mut state, &(child.0, b.1), &[]);
	assert_eq!(state.get.actions.roots.len(), 2);
	assert_eq!(state.get.count, 0);
}

#[test]
fn a_transfer_does_not_give_another_subject_permission() {
	// A subject that reads only the node of a parent must establish its permission on the child.
	let mut state = runner();
	let secret = (id(), subject());
	add(&mut state, root(&secret, 0));
	store(&mut state, &secret, &[]);
	let parent = (id(), subject());
	add(&mut state, root(&parent, 1));
	store_with(&mut state, &parent, std::slice::from_ref(&secret.0), NODE);
	let child = (secret.0.clone(), parent.1.clone());
	assert_eq!(needed(&state), std::slice::from_ref(&child));
	assert!(!permitted(&state, &parent, SUBTREE));
	fail(&mut state, &child);
	assert!(!permitted(&state, &parent, SUBTREE));
	assert_eq!(state.get.actions.roots.len(), 1);

	// The same applies to a subject that submits the object after or during its transfer.
	for during in [false, true] {
		let mut state = runner();
		let other = (secret.0.clone(), subject());
		add(&mut state, root(&secret, 0));
		if during {
			add(&mut state, root(&other, 1));
		}
		store(&mut state, &secret, &[]);
		if !during {
			add(&mut state, root(&other, 1));
		}
		assert_eq!(needed(&state), std::slice::from_ref(&other));
		assert!(!permitted(&state, &other, SUBTREE));
		store(&mut state, &other, &[]);
		assert!(permitted(&state, &other, SUBTREE));
		assert_eq!(state.get.actions.roots.len(), 2);
	}
}

#[test]
fn a_missing_descendant_releases_the_transfers_above_it() {
	for permissions in [NODE, SUBTREE] {
		for (rooted, late) in [(true, false), (false, false), (true, true), (false, true)] {
			let mut state = runner();
			let first = subject();
			let second = subject();
			let [parent, top, shared, missing] = [(); 4].map(|()| id());
			let shared = std::slice::from_ref(&shared);
			let descendant = (missing.clone(), first.clone());
			let top_key = (top.clone(), second.clone());
			let entry = entry(&second, rooted.then_some(&top));

			// The first subject reads the shared node, but not its child.
			let key = (parent, first.clone());
			add(&mut state, root(&key, 0));
			store_with(&mut state, &key, shared, NODE);
			let key = (shared[0].clone(), first.clone());
			let children = std::slice::from_ref(&missing);
			store_with(&mut state, &key, children, NODE);
			assert_eq!(needed(&state), std::slice::from_ref(&descendant));

			// The second subject can wait for the shared node before or after the child is missing.
			if !late {
				add(&mut state, root(&top_key, 1));
				store_with(&mut state, &top_key, shared, permissions);
				assert_eq!(needed(&state), std::slice::from_ref(&descendant));
			}
			miss(&mut state, &descendant);
			delegate(&mut state, &descendant, entry);
			if late {
				add(&mut state, root(&top_key, 1));
				store_with(&mut state, &top_key, shared, permissions);
			}
			let key = (shared[0].clone(), second.clone());
			store_with(&mut state, &key, children, permissions);
			let key = (missing.clone(), second.clone());
			store_with(&mut state, &key, &[], permissions);
			assert_eq!(state.get.actions.roots.len(), 2);
			assert_eq!(state.get.count, 0);
			assert!(!transferring(&state));
		}
	}
}

#[test]
fn a_parent_of_a_missing_node_releases_its_transfer() {
	let mut state = runner();
	let first = subject();
	let missing = (id(), first.clone());
	let shared = (id(), first);
	let other = (shared.0.clone(), subject());
	add(&mut state, root(&missing, 0));
	miss(&mut state, &missing);
	add(&mut state, root(&shared, 1));
	add(&mut state, root(&other, 2));
	assert_eq!(needed(&state), std::slice::from_ref(&shared));
	store(&mut state, &shared, std::slice::from_ref(&missing.0));
	assert_eq!(needed(&state), [other]);
}

#[test]
fn the_most_urgent_waiting_subject_sends_next() {
	for promote in [false, true] {
		let mut state = runner();
		let node = id();
		let keys = [(); 4].map(|()| (node.clone(), subject()));
		for (sequence, key) in (0..).zip(&keys) {
			let mut root = root(key, sequence);
			if sequence == 2 && !promote {
				root.priority = tg::sync::Priority::High;
			}
			add(&mut state, root);
		}
		if promote {
			let order = (
				tg::sync::Priority::High,
				state.try_get(&keys[2]).unwrap().order.1,
			);
			state.promote_get(&keys[2], order);
			assert_eq!(state.try_get(&keys[0]).unwrap().order, order);
		}
		for index in [0, 2, 1, 3] {
			assert_eq!(needed(&state), std::slice::from_ref(&keys[index]));
			fail(&mut state, &keys[index]);
		}
		assert_eq!(state.get.count, 0);
		assert!(!transferring(&state));
	}
}

#[test]
fn a_pull_gets_a_shared_node_once_for_every_subject() {
	let mut state = pull();
	let first = (id(), subject());
	let second = (first.0.clone(), subject());
	add(&mut state, root(&first, 0));
	add(&mut state, root(&second, 1));
	state.update_node_local_absent(&first, 0);
	state.update_node_local_absent(&second, 0);
	assert_eq!(messages(&mut state).len(), 1);
	store(&mut state, &first, &[]);
	assert_eq!(sequences(&state), [0, 1]);

	// A subject that comes later does not need another transfer.
	let third = (first.0, subject());
	add(&mut state, root(&third, 2));
	assert_eq!(needed(&state), []);
	assert!(messages(&mut state).is_empty());
	assert_eq!(sequences(&state), [0, 1, 2]);
}

#[test]
fn an_available_node_cannot_complete_another_subject() {
	let mut state = runner();
	let a = (id(), subject());
	let b = (a.0.clone(), subject());
	add(&mut state, root(&a, 0));
	add(&mut state, root(&b, 1));
	assert_eq!(needed(&state), std::slice::from_ref(&a));
	available(&mut state, &a, true);
	assert_eq!(needed(&state), std::slice::from_ref(&b));
	assert_eq!(state.get.actions.roots.len(), 1);
	store(&mut state, &b, &[]);
	assert_eq!(state.get.actions.roots.len(), 2);
}

#[test]
fn repeated_roots_complete_individually_without_repeating_the_transfer() {
	let mut state = runner();
	let key = (id(), subject());
	add(&mut state, root(&key, 0));
	add(&mut state, root(&key, 1));
	assert_eq!(needed(&state).len(), 1);
	store(&mut state, &key, &[]);
	add(&mut state, root(&key, 2));
	assert_eq!(needed(&state), []);
	assert_eq!(sequences(&state), [0, 1, 2]);
}

#[test]
fn reject_a_node_until_the_message_for_it_is_sent() {
	let mut state = runner();
	let key = (id(), subject());
	add(&mut state, root(&key, 0));
	state.update_node_local_absent(&key, 0);
	let name = state.name(&key);
	assert!(state.update_node_local_stored(&name, SUBTREE, 0).is_err());
	assert_eq!(messages(&mut state).len(), 1);
	state.update_node_local_stored(&name, SUBTREE, 0).unwrap();
	assert!(state.update_node_local_stored(&name, SUBTREE, 0).is_err());
}

#[test]
fn only_the_subjects_of_a_pull_share_a_message() {
	let id = id();
	for (mut state, count) in [(pull(), 1), (runner(), 2)] {
		let alice = (id.clone(), subject());
		let bob = (id.clone(), subject());
		for (sequence, key) in [(0, &alice), (1, &bob)] {
			// A root for only the node does not wait for the other subject.
			add(&mut state, node_root(key, sequence));
			state.update_node_local_absent(key, 0);
		}
		assert_eq!(messages(&mut state).len(), count);
		store(&mut state, &bob, &[]);
		if count == 1 {
			assert_eq!(sequences(&state), [0, 1]);
		} else {
			assert_eq!(sequences(&state), [1]);
			store(&mut state, &alice, &[]);
			assert_eq!(sequences(&state), [1, 0]);
		}
	}
}

#[test]
fn skip_an_available_child_only_for_the_same_subject() {
	let mut state = runner();
	let child = (id(), subject());

	// Use the stored subtree without transferring it through this sync.
	add(&mut state, root(&child, 0));
	available(&mut state, &child, true);
	let parent = (id(), child.1.clone());
	add(&mut state, root(&parent, 1));
	store(&mut state, &parent, std::slice::from_ref(&child.0));
	assert_eq!(needed(&state), []);
	assert_eq!(state.get.actions.roots.len(), 2);
	let other = (id(), subject());
	add(&mut state, root(&other, 2));
	store(&mut state, &other, std::slice::from_ref(&child.0));
	assert_eq!(needed(&state), [(child.0, other.1)]);
	assert_eq!(state.get.actions.roots.len(), 2);
}

#[test]
fn indexing_an_available_directory_includes_its_new_children() {
	let mut state = runner();
	let parent = (id(), subject());
	let child = (id(), parent.1.clone());
	add(&mut state, root(&parent, 0));

	// Find the child from the directory that is already stored.
	load(&mut state, &parent.0, std::slice::from_ref(&child.0));
	available(&mut state, &parent, false);
	store(&mut state, &child, &[]);
	assert_eq!(state.get.actions.roots.len(), 1);

	// Only the child that the peer sent needs an object write.
	let graph = &mut state;
	assert_eq!(graph.take_marked(&parent.0, true), [child.0]);
	assert_eq!(graph.take_marked(&parent.0, true), []);
}

#[test]
fn indexing_an_available_directory_includes_the_children_of_another_subject() {
	let mut state = runner();
	let other = (id(), subject());
	let child = (id(), other.1.clone());
	add(&mut state, root(&other, 0));
	store(&mut state, &other, &[child.0.clone(), id()]);
	store(&mut state, &child, &[]);

	// Find a stored directory below a parent whose subtree the subject can read.
	let parent = (id(), subject());
	let directory = (id(), parent.1.clone());
	add(&mut state, root(&parent, 1));
	store(&mut state, &parent, std::slice::from_ref(&directory.0));
	load(&mut state, &directory.0, std::slice::from_ref(&child.0));
	available(&mut state, &directory, false);
	assert_eq!(state.get.actions.roots.len(), 1);

	// The child needs an object write even though the root that transferred it is incomplete.
	let ids = state.take_marked(&parent.0, true);
	assert_eq!(ids, [parent.0, child.0]);
}

#[test]
fn a_node_root_finishes_before_a_later_subtree_lookup() {
	let mut state = runner();
	let key = (id(), subject());
	add(&mut state, node_root(&key, 0));

	// Add the subtree root after the lookup started for just the node.
	add(&mut state, root(&key, 1));
	available(&mut state, &key, false);
	assert_eq!(sequences(&state), [0]);
	state.get.actions.roots.clear();
	assert_eq!(needed(&state), std::slice::from_ref(&key));
	assert!(state.try_get(&key).unwrap().descendants());

	// Expiring the completed root must not affect the subtree root.
	{
		let graph = &mut state;
		graph.linger(key.0.clone(), 0);
		assert!(!graph.clean(0, 0, 32));
		assert!(graph.contains_node(&key.0));
	}
	fail(&mut state, &key);
	assert!(state.get.actions.roots.is_empty());
	let graph = &mut state;
	assert!(!graph.clean(0, 0, 32));
	assert!(!graph.contains_node(&key.0));
}

#[test]
fn a_node_root_can_finish_while_its_parent_waits_for_another_subject() {
	let mut state = runner();
	let first = (id(), subject());
	let parent = (id(), subject());
	let file = (first.0.clone(), parent.1.clone());
	let blob = (id(), first.1.clone());
	add(&mut state, root(&first, 0));
	store(&mut state, &first, std::slice::from_ref(&blob.0));
	add(&mut state, root(&parent, 1));
	store(&mut state, &parent, std::slice::from_ref(&file.0));

	// Add a root for only the node, which the parent already waits for.
	add(&mut state, node_root(&file, 2));
	assert!(state.get.actions.roots.is_empty());
	store(&mut state, &file, std::slice::from_ref(&blob.0));
	assert_eq!(sequences(&state), [2]);
	state.get.actions.roots.clear();
	assert_eq!(needed(&state), std::slice::from_ref(&blob));

	// Finish both subtrees with the same blob transfer.
	store(&mut state, &blob, &[]);
	assert_eq!(state.get.actions.roots.len(), 2);
	assert_eq!(state.get.count, 0);
}

#[test]
fn a_node_root_does_not_need_its_children() {
	for mut state in [runner(), pull()] {
		let key = (id(), subject());
		add(&mut state, node_root(&key, 0));
		store_with(&mut state, &key, &[id()], NODE);
		assert_eq!(state.get.actions.roots.len(), 1);
		assert_eq!(state.get.count, 0);
		assert!(permitted(&state, &key, NODE));
		assert!(!permitted(&state, &key, SUBTREE));
		let storage = state.storage(&key.0);
		let expected = tg::object::storage::Set::NODE;
		assert_eq!(storage, tg::storage::Set::Object(expected));
	}
}

#[test]
fn a_read_promotes_only_its_own_subject() {
	let mut state = pull();
	let slow = (id(), subject());
	let a = (id(), subject());
	let b = (a.0.clone(), subject());
	let kind = Some(tg::sync::PushKind::ScheduledCommand);
	for (sequence, key) in [(0, &slow), (1, &a), (2, &b)] {
		let mut root = root(key, sequence);
		root.kind = kind;
		add(&mut state, root);
	}
	assert_eq!(state.take_local_actions().nodes.len(), 3);
	state.prioritize_local(&b);
	assert!(!state.has_local_messages());
	let order = (tg::sync::Priority::High, kind);
	assert_eq!(state.take_local_actions().promotions, [(b, order)]);
}

#[test]
fn a_promotion_never_repeats_a_message_for_a_node() {
	let mut state = runner();
	let a = (id(), subject());
	let b = (id(), subject());
	add(&mut state, root(&a, 0));
	add(&mut state, root(&b, 1));
	state.update_node_local_absent(&a, 0);
	state.update_node_local_absent(&b, 0);
	let order = |kind| (tg::sync::Priority::High, Some(kind));
	let command = order(tg::sync::PushKind::ScheduledCommand);

	// The promotion reorders the messages that are still to be sent.
	state.promote_get(&b, command);
	let sent = messages(&mut state)
		.into_iter()
		.map(|message| match message {
			GetMessage::Node(message) => message.selector,
			_ => panic!(),
		})
		.collect::<Vec<_>>();
	assert_eq!(sent, [b.0, a.0.clone()].map(tg::Selector::Id));

	// It only changes the priority of a node that the peer may already be sending.
	state.promote_get(&a, command);
	state.promote_get(&a, command);
	let sent = messages(&mut state);
	assert!(matches!(sent.as_slice(), [GetMessage::Prioritize(_)]));
}

#[test]
fn a_node_that_arrives_after_its_last_subject_finished_does_not_stay_in_the_graph() {
	for stage in [Status::Queued, Status::Requested] {
		let mut state = runner();
		let parent = (id(), subject());
		let child = (id(), parent.1.clone());
		add(&mut state, root(&parent, 0));
		store(&mut state, &parent, std::slice::from_ref(&child.0));
		if stage == Status::Requested {
			state.update_node_local_absent(&child, 0);
			assert_eq!(messages(&mut state).len(), 1);
		}

		// Finish the parent another way, and drop everything that it needed.
		state.finish_get(&parent, Outcome::Stored, 0);
		assert_eq!(state.get.count, 0);
		{
			let graph = &mut state;
			graph.release(&parent.0);
			while graph.clean(0, 0, 1) {}
			// The graph only keeps a child that the peer can still send.
			assert_eq!(graph.nodes().len(), usize::from(stage == Status::Requested));
		}

		// The lookup or the transfer of the child ends afterwards.
		if stage == Status::Requested {
			store(&mut state, &child, &[id()]);
		} else {
			load(&mut state, &child.0, &[id()]);
			state.update_node_local_available(&child, 0);
		}
		let graph = &mut state;
		while graph.clean(0, 0, 1) {}
		assert!(graph.nodes().is_empty());
	}
}

#[test]
fn every_kind_of_node_uses_the_same_path() {
	let mut state = pull();
	let caller = subject();
	let group = (tg::Id::new_uuidv7(tg::id::Kind::Group), caller.clone());
	let process = (tg::Id::new_uuidv7(tg::id::Kind::Process), caller.clone());
	let object = (id(), caller);
	for (sequence, key) in [(0, &group), (1, &process), (2, &object)] {
		let mut root = root(key, sequence);
		if sequence < 2 {
			let goal = tg::process::Availability::default();
			root.availability = tg::Availability::Process(goal);
		}
		add(&mut state, root);
	}

	// Only the objects and the processes can already be stored.
	assert_eq!(state.try_get(&group).unwrap().status, Status::Requested);
	assert_eq!(state.try_get(&process).unwrap().status, Status::Queued);
	assert_eq!(state.try_get(&object).unwrap().status, Status::Queued);
	state.update_node_local_absent(&process, 0);
	state.update_node_local_absent(&object, 0);
	assert_eq!(messages(&mut state).len(), 3);

	// Nothing else can supply a group that the peer does not have.
	for key in [&group, &process, &object] {
		let name = state.name(key);
		state.update_node_local_missing(&name, &[], 0);
		assert_eq!(state.try_get(key).is_some(), *key != group);
	}
	let sent = messages(&mut state);
	assert!(matches!(sent.as_slice(), [GetMessage::Root(root)] if root.error.is_some()));
}

#[test]
fn a_process_uses_what_another_subject_of_the_same_runner_transferred() {
	for permitted in [false, true] {
		let mut state = runner();
		let first = (process(), subject());
		let second = (first.0.clone(), subject());
		let log = (tg::Id::from(tg::blob::Id::new(b"log")), first.1.clone());
		let goal = log_goal();
		let permissions = Graph::process_goal_permissions(&goal);
		add(&mut state, process_root(&first, 0, &goal));
		store_process(&mut state, &first, Some(&log.0), permissions);
		assert_eq!(needed(&state), std::slice::from_ref(&log));
		store(&mut state, &log, &[]);
		assert_eq!(sequences(&state), [0]);

		// The peer must send the process for each subject, but the log only for a subject without permission on it.
		add(&mut state, process_root(&second, 1, &goal));
		assert_eq!(needed(&state), std::slice::from_ref(&second));
		let permissions = if permitted { permissions } else { PROCESS_NODE };
		store_process(&mut state, &second, Some(&log.0), permissions);
		let log = (log.0, second.1);
		if permitted {
			assert_eq!(needed(&state), []);
		} else {
			assert_eq!(needed(&state), std::slice::from_ref(&log));
			store(&mut state, &log, &[]);
		}
		assert_eq!(sequences(&state), [0, 1]);
		assert_eq!(state.get.count, 0);
	}
}

#[test]
fn a_later_goal_gets_the_process_of_a_runner_again() {
	for stored in [false, true] {
		let mut state = runner();
		let key = (process(), subject());
		let child = (process(), key.1.clone());
		let children = std::slice::from_ref(&child.0);

		// Transfer the log for another subject.
		let log = (tg::Id::from(tg::blob::Id::new(b"log")), subject());
		add(&mut state, root(&log, 0));
		store(&mut state, &log, &[]);

		// Raise the goal before or after the process arrives.
		let first = tg::process::Availability {
			subtree: true,
			..Default::default()
		};
		let second = tg::process::Availability {
			subtree: true,
			..log_goal()
		};
		let permissions = Graph::process_goal_permissions(&first);
		add(&mut state, process_root(&key, 1, &first));
		if stored {
			store_process_with(&mut state, &key, Some(&log.0), children, permissions);
			assert_eq!(needed(&state), std::slice::from_ref(&child));
		} else {
			state.update_node_local_absent(&key, 0);
			messages(&mut state);
		}
		add(&mut state, process_root(&key, 2, &second));
		if !stored {
			// The peer answers the request for the first goal.
			store_process_with(&mut state, &key, Some(&log.0), children, permissions);
		}

		// The peer has not given the subject permission on the log yet.
		assert!(needed(&state).contains(&key));
		assert_eq!(sequences(&state), [0]);
		let permissions = Graph::process_goal_permissions(&second);
		store_process_with(&mut state, &key, Some(&log.0), children, permissions);
		assert_eq!(needed(&state), std::slice::from_ref(&child));
		store_process(&mut state, &child, None, PROCESS_NODE);
		assert_eq!(state.get.actions.roots.len(), 3);
		assert_eq!(state.get.count, 0);
	}
}

#[test]
fn a_rejected_process_only_fails_its_own_subject() {
	let mut state = runner();
	let first = (process(), subject());
	let second = (first.0.clone(), subject());
	let goal = tg::process::Availability::default();
	for (sequence, key) in [(0, &first), (1, &second)] {
		add(&mut state, process_root(key, sequence, &goal));
		state.update_node_local_absent(key, 0);
	}
	assert_eq!(messages(&mut state).len(), 2);

	// The peer sends the process for both subjects, and the index rejects the first.
	for key in [&first, &second] {
		let name = state.name(key);
		state
			.update_node_local_input(&name, PROCESS_NODE, 0)
			.unwrap();
	}
	let name = state.name(&first);
	state.update_node_local_missing(&name, &[], 0);
	state.get.lookups.remove(&first);
	state.fail_get(&first, 0);
	update_process(&mut state, &second.0, None, &[]);
	let name = state.name(&second);
	state
		.update_node_local_stored(&name, PROCESS_NODE, 0)
		.unwrap();
	state.propagate_get(0);
	assert_eq!(sequences(&state), [1]);
	let sent = messages(&mut state);
	assert!(
		matches!(sent.as_slice(), [GetMessage::Root(root)] if root.sequence == 0 && root.error.is_some())
	);
	assert_eq!(state.get.count, 0);
}

#[test]
fn an_available_process_names_the_subject_of_a_runner() {
	let mut state = runner();
	let key = (process(), subject());
	let log = tg::Id::from(tg::blob::Id::new(b"log"));
	add(&mut state, process_root(&key, 0, &log_goal()));
	update_process(&mut state, &key.0, Some(&log), &[]);
	available(&mut state, &key, false);
	let sent = messages(&mut state);
	assert!(
		matches!(sent.as_slice(), [GetMessage::Available(tg::sync::GetAvailableMessage::Process(node))] if node.subject.as_ref() == Some(&key.1))
	);
	assert_eq!(needed(&state), [(log, key.1)]);
}

fn id() -> tg::Id {
	tg::Id::new_uuidv7(tg::id::Kind::Directory)
}

fn process() -> tg::Id {
	tg::process::Id::new().into()
}

/// Get a goal that includes the log of a process but not its children.
fn log_goal() -> tg::process::Availability {
	tg::process::Availability {
		node_log_objects: true,
		..Default::default()
	}
}

fn subject() -> Subject {
	Subject::Process(tg::process::Id::new())
}

fn runner() -> Graph {
	let arg = tg::sync::Arg {
		eager: false,
		runner: Some(tg::runner::Id::new()),
		..Default::default()
	};
	graph(&arg)
}

fn pull() -> Graph {
	let arg = tg::sync::Arg {
		eager: false,
		..Default::default()
	};
	graph(&arg)
}

fn graph(arg: &tg::sync::Arg) -> Graph {
	let mut graph = Graph::new(arg, false, Subject::Root);
	graph.start_local(1, 1);
	graph
}

fn root(key: &Key, sequence: u64) -> PutRootMessage {
	PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		id: key.0.clone(),
		kind: Some(tg::sync::PushKind::ScheduledOutcome),
		principal: key.1.try_to_principal().unwrap(),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence,
	}
}

fn node_root(key: &Key, sequence: u64) -> PutRootMessage {
	PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree: false }),
		..root(key, sequence)
	}
}

fn process_root(key: &Key, sequence: u64, goal: &tg::process::Availability) -> PutRootMessage {
	PutRootMessage {
		availability: tg::Availability::Process(goal.clone()),
		..root(key, sequence)
	}
}

/// Create an entry that gives permission on a node when the subject has it, or when the subject has a root that contains it.
fn entry(subject: &Subject, root: Option<&tg::Id>) -> tangram_cache::permission::Entry {
	tangram_cache::permission::Entry {
		condition: Some(tangram_cache::permission::Condition {
			root: root.map(|root| root.clone().try_into().unwrap()),
			subject: subject.clone(),
			sync: None,
		}),
		expires_at: 10,
		permissions: vec![tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		)],
	}
}

fn directory(children: &[tg::Id]) -> tg::object::Data {
	let entries = children
		.iter()
		.enumerate()
		.map(|(i, id)| {
			let id = id.clone().try_into().unwrap();
			(i.to_string(), tg::graph::data::Edge::Object(id))
		})
		.collect();
	let leaf = tg::graph::data::DirectoryLeaf { entries };
	tg::object::Data::Directory(tg::directory::Data::Node(tg::graph::data::Directory::Leaf(
		leaf,
	)))
}

fn add(state: &mut Graph, root: PutRootMessage) {
	let sequence = root.sequence;
	state.insert_local_root(root, false);
	state.update_local_root_checked(sequence, Ok(Vec::new()), 0);
}

/// Finish the lookup in progress with a permission that depends on another node.
fn delegate(state: &mut Graph, key: &Key, entry: tangram_cache::permission::Entry) {
	let sequence = state.try_get(key).unwrap().lookup.unwrap();
	state.update_node_local_delegated(key, sequence, Step::Delegation, vec![entry], 0);
}

/// Get the nodes that the sync is looking for or that the peer must send.
fn needed(state: &Graph) -> Vec<Key> {
	let mut keys = state
		.nodes
		.iter()
		.filter_map(|(id, node)| Some((id, node.subjects.as_ref()?)))
		.flat_map(|(id, subjects)| {
			let gets = subjects.gets.iter().filter(|(_, get)| {
				get.status == Status::Queued || (get.status == Status::Requested && !get.missing)
			});
			gets.map(|(subject, _)| (id.clone(), subject.clone()))
		})
		.collect::<Vec<_>>();
	keys.sort();
	keys
}

fn transferring(state: &Graph) -> bool {
	state
		.nodes
		.iter()
		.filter_map(|(_, node)| node.subjects.as_ref())
		.any(|subjects| subjects.transfer.is_some())
}

fn messages(state: &mut Graph) -> Vec<GetMessage> {
	std::iter::from_fn(|| state.next_local_message()).collect()
}

fn sequences(state: &Graph) -> Vec<u64> {
	state
		.get
		.actions
		.roots
		.iter()
		.map(|root| root.sequence)
		.collect()
}

fn permitted(state: &Graph, key: &Key, permissions: Set) -> bool {
	state.permissions(&key.0, &key.1, 0).contains(permissions)
}

/// Send a node from the peer.
fn store(state: &mut Graph, key: &Key, children: &[tg::Id]) {
	store_with(state, key, children, SUBTREE);
}

fn store_with(state: &mut Graph, key: &Key, children: &[tg::Id], permissions: Set) {
	state.update_node_local_absent(key, 0);
	messages(state);
	let data = directory(children);
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		marked: true,
		metadata: Some(tg::object::Metadata::default()),
		put: Some([1; 16]),
		storage: Some(tg::object::storage::Set::NODE),
		transferred: true,
		..Default::default()
	};
	let id = key.0.clone().try_into().unwrap();
	state.update_object_local(&id, update);
	let name = state.name(key);
	state
		.update_node_local_stored(&name, permissions, 0)
		.unwrap();
	state.propagate_get(0);
}

/// Send a process from the peer.
fn store_process(state: &mut Graph, key: &Key, log: Option<&tg::Id>, permissions: Set) {
	store_process_with(state, key, log, &[], permissions);
}

fn store_process_with(
	state: &mut Graph,
	key: &Key,
	log: Option<&tg::Id>,
	children: &[tg::Id],
	permissions: Set,
) {
	state.update_node_local_absent(key, 0);
	messages(state);
	update_process(state, &key.0, log, children);
	let name = state.name(key);
	state
		.update_node_local_stored(&name, permissions, 0)
		.unwrap();
	state.propagate_get(0);
}

fn update_process(state: &mut Graph, id: &tg::Id, log: Option<&tg::Id>, children: &[tg::Id]) {
	let id = tg::process::Id::try_from(id.clone()).unwrap();
	let mut data: tg::process::Data = deser_value::from_value(&deser_value::value!({
		"command": tg::command::Id::new(b"command").to_string(),
		"created_at": 0,
		"finished_at": 0,
		"host": "test",
		"id": id.to_string(),
		"status": "finished"
	}))
	.unwrap();
	data.log = log.map(|id| id.clone().try_into().unwrap());
	let children = children
		.iter()
		.map(|id| tg::process::data::Child {
			cached: false,
			location: None,
			process: tg::Named::new(id.clone().try_into().unwrap(), tg::Name::default()),
		})
		.collect::<Vec<_>>();
	let update = UpdateProcessLocalArg {
		children: Some(&children),
		data: Some(&data),
		marked: true,
		metadata: Some(tg::process::Metadata::default()),
		permissions: None,
		storage: Some(tg::process::storage::Set::NODE),
		transferred: true,
	};
	state.update_process_local(&id, update);
}

/// Load a node that is already stored.
fn load(state: &mut Graph, id: &tg::Id, children: &[tg::Id]) {
	let data = directory(children);
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		metadata: Some(tg::object::Metadata::default()),
		storage: Some(tg::object::storage::Set::NODE),
		..Default::default()
	};
	let id = id.clone().try_into().unwrap();
	state.update_object_local(&id, update);
}

/// Find a node that is already stored.
fn available(state: &mut Graph, key: &Key, descendants: bool) {
	let (id, subject) = key;
	state.complete(id, subject, descendants, 1);
	state.update_node_local_available(key, 0);
	state.propagate_get(0);
}

/// Report that the peer cannot send a node.
fn miss(state: &mut Graph, key: &Key) {
	state.update_node_local_absent(key, 0);
	messages(state);
	let name = state.name(key);
	state.update_node_local_missing(&name, &[], 0);
	state.propagate_get(0);
}

/// Report that a node is not stored anywhere.
fn fail(state: &mut Graph, key: &Key) {
	miss(state, key);
	state.get.lookups.remove(key);
	state.fail_get(key, 0);
	state.propagate_get(0);
}
