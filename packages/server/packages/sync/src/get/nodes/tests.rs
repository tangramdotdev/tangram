use {
	super::*,
	futures::FutureExt as _,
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
		assert_eq!(state.ready.len() as u64, 2 * width + 1);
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
		assert_eq!(state.ready.len() as u64, width);
		assert!(state.nodes.is_empty());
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
			assert!(state.ready.is_empty());
			assert!(!permitted(&state, &file, NODE));
			let order = (
				tg::sync::Priority::High,
				Some(tg::sync::PushKind::ScheduledCommand),
			);
			state.promote(&parent, order);
			assert_eq!(state.nodes[&blob].order, order);
			store(&mut state, &blob, &[]);
		}
		assert_eq!(state.ready.len(), 2);
		assert_eq!(needed(&state), []);
		let mut graph = state.graph.lock().unwrap();
		let mut ids = graph.take_marked(&child.0, true);
		ids.extend(graph.take_marked(&parent.0, true));
		assert_eq!(ids.len(), 3);
		assert!(state.nodes.is_empty());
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
	assert!(state.ready.is_empty());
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
	state.delegate(&child, vec![entry], Step::Delegation, 0);
	state.drain(0);
	store(&mut state, &b, std::slice::from_ref(&child.0));
	store(&mut state, &(child.0, b.1), &[]);
	assert_eq!(state.ready.len(), 2);
	assert!(state.nodes.is_empty());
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
	assert_eq!(state.ready.len(), 1);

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
		assert_eq!(state.ready.len(), 2);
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
			state.delegate(&descendant, vec![entry], Step::Delegation, 0);
			state.drain(0);
			if late {
				add(&mut state, root(&top_key, 1));
				store_with(&mut state, &top_key, shared, permissions);
			}
			let key = (shared[0].clone(), second.clone());
			store_with(&mut state, &key, children, permissions);
			let key = (missing.clone(), second.clone());
			store_with(&mut state, &key, &[], permissions);
			assert_eq!(state.ready.len(), 2);
			assert!(state.nodes.is_empty());
			assert!(state.transfers.is_empty());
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
			let order = (tg::sync::Priority::High, state.nodes[&keys[2]].order.1);
			state.promote(&keys[2], order);
			assert_eq!(state.nodes[&keys[0]].order, order);
		}
		for index in [0, 2, 1, 3] {
			assert_eq!(needed(&state), std::slice::from_ref(&keys[index]));
			fail(&mut state, &keys[index]);
		}
		assert!(state.nodes.is_empty());
		assert!(state.transfers.is_empty());
	}
}

#[test]
fn a_pull_gets_a_shared_node_once_for_every_subject() {
	let mut state = pull();
	let first = (id(), subject());
	let second = (first.0.clone(), subject());
	add(&mut state, root(&first, 0));
	add(&mut state, root(&second, 1));
	state.absent(&first, 0);
	state.absent(&second, 0);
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
	assert_eq!(state.ready.len(), 1);
	store(&mut state, &b, &[]);
	assert_eq!(state.ready.len(), 2);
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
	state.absent(&key, 0);
	let name = state.name(&key);
	assert!(state.reply(&name, SUBTREE).is_err());
	assert_eq!(messages(&mut state).len(), 1);
	state.reply(&name, SUBTREE).unwrap();
	assert!(state.reply(&name, SUBTREE).is_err());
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
			state.absent(key, 0);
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
	assert_eq!(state.ready.len(), 2);
	let other = (id(), subject());
	add(&mut state, root(&other, 2));
	store(&mut state, &other, std::slice::from_ref(&child.0));
	assert_eq!(needed(&state), [(child.0, other.1)]);
	assert_eq!(state.ready.len(), 2);
}

#[test]
fn indexing_an_available_directory_includes_its_new_children() {
	let mut state = runner();
	let parent = (id(), subject());
	let child = (id(), parent.1.clone());
	add(&mut state, root(&parent, 0));

	// Find the child from the directory that is already stored.
	load(&state, &parent.0, std::slice::from_ref(&child.0));
	available(&mut state, &parent, false);
	store(&mut state, &child, &[]);
	assert_eq!(state.ready.len(), 1);

	// Only the child that the peer sent needs an object write.
	let mut graph = state.graph.lock().unwrap();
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
	load(&state, &directory.0, std::slice::from_ref(&child.0));
	available(&mut state, &directory, false);
	assert_eq!(state.ready.len(), 1);

	// The child needs an object write even though the root that transferred it is incomplete.
	let ids = state.graph.lock().unwrap().take_marked(&parent.0, true);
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
	state.ready.clear();
	assert_eq!(needed(&state), std::slice::from_ref(&key));
	assert!(state.nodes[&key].descendants());

	// Expiring the completed root must not affect the subtree root.
	{
		let mut graph = state.graph.lock().unwrap();
		graph.linger(key.0.clone(), 0);
		assert!(!graph.clean(0, 0, 32));
		assert!(graph.contains_node(&key.0));
	}
	fail(&mut state, &key);
	assert!(state.ready.is_empty());
	let mut graph = state.graph.lock().unwrap();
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
	assert!(state.ready.is_empty());
	store(&mut state, &file, std::slice::from_ref(&blob.0));
	assert_eq!(sequences(&state), [2]);
	state.ready.clear();
	assert_eq!(needed(&state), std::slice::from_ref(&blob));

	// Finish both subtrees with the same blob transfer.
	store(&mut state, &blob, &[]);
	assert_eq!(state.ready.len(), 2);
	assert!(state.nodes.is_empty());
}

#[test]
fn a_node_root_does_not_need_its_children() {
	for mut state in [runner(), pull()] {
		let key = (id(), subject());
		add(&mut state, node_root(&key, 0));
		store_with(&mut state, &key, &[id()], NODE);
		assert_eq!(state.ready.len(), 1);
		assert!(state.nodes.is_empty());
		assert!(permitted(&state, &key, NODE));
		assert!(!permitted(&state, &key, SUBTREE));
		let storage = state.graph.lock().unwrap().storage(&key.0);
		let expected = tg::object::storage::Set::NODE;
		assert_eq!(storage, tg::storage::Set::Object(expected));
	}
}

#[tokio::test]
async fn a_read_promotes_only_its_own_subject_before_the_next_batch() {
	let mut state = pull();
	let slow = (id(), subject());
	let a = (id(), subject());
	let b = (a.0.clone(), subject());
	let kind = Some(tg::sync::PushKind::ScheduledCommand);
	for (sequence, key, kind) in [
		(0, &slow, Some(tg::sync::PushKind::ShortcutCommand)),
		(1, &a, kind),
		(2, &b, kind),
	] {
		let mut root = root(key, sequence);
		root.kind = kind;
		add(&mut state, root);
	}
	let queue = state.queue.clone();
	let batches = queue.objects.batches(8, Duration::from_secs(60));
	tokio::pin!(batches);
	assert!(batches.next().now_or_never().is_none());
	state.prioritize(&b);
	assert!(!state.has_messages());
	let first = batches.next().now_or_never().unwrap().unwrap();
	assert_eq!(first.len(), 1);
	assert_eq!(first[0].key, b);
	queue.close();
	assert_eq!(batches.next().await.unwrap()[0].key, a);
	assert_eq!(batches.next().await.unwrap()[0].key, slow);
	assert!(batches.next().await.is_none());
}

#[test]
fn a_promotion_never_repeats_a_message_for_a_node() {
	let mut state = runner();
	let a = (id(), subject());
	let b = (id(), subject());
	add(&mut state, root(&a, 0));
	add(&mut state, root(&b, 1));
	state.absent(&a, 0);
	state.absent(&b, 0);
	let order = |kind| (tg::sync::Priority::High, Some(kind));
	let command = order(tg::sync::PushKind::ScheduledCommand);

	// The promotion reorders the messages that are still to be sent.
	state.promote(&b, command);
	let sent = messages(&mut state)
		.into_iter()
		.map(|message| match message {
			GetMessage::Node(message) => message.selector,
			_ => panic!(),
		})
		.collect::<Vec<_>>();
	assert_eq!(sent, [b.0, a.0.clone()].map(tg::Selector::Id));

	// It only changes the priority of a node that the peer may already be sending.
	state.promote(&a, command);
	state.promote(&a, command);
	let sent = messages(&mut state);
	assert!(matches!(sent.as_slice(), [GetMessage::Prioritize(_)]));
}

#[test]
fn a_node_that_arrives_after_its_last_subject_finished_does_not_stay_in_the_graph() {
	for stage in [State::Queued, State::Requested] {
		let mut state = runner();
		let parent = (id(), subject());
		let child = (id(), parent.1.clone());
		add(&mut state, root(&parent, 0));
		store(&mut state, &parent, std::slice::from_ref(&child.0));
		if stage == State::Requested {
			state.absent(&child, 0);
			assert_eq!(messages(&mut state).len(), 1);
		}

		// Finish the parent another way, and drop everything that it needed.
		state.finish(&parent, Outcome::Stored, 0);
		assert!(state.nodes.is_empty());
		{
			let mut graph = state.graph.lock().unwrap();
			graph.release(&parent.0);
			while graph.clean(0, 0, 1) {}
			assert!(graph.nodes().is_empty());
		}

		// The lookup or the transfer of the child ends afterwards.
		if stage == State::Requested {
			store(&mut state, &child, &[id()]);
		} else {
			load(&state, &child.0, &[id()]);
			state.available(&child, 0);
		}
		let mut graph = state.graph.lock().unwrap();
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
	assert_eq!(state.nodes[&group].state, State::Requested);
	assert_eq!(state.nodes[&process].state, State::Queued);
	assert_eq!(state.nodes[&object].state, State::Queued);
	state.absent(&process, 0);
	state.absent(&object, 0);
	assert_eq!(messages(&mut state).len(), 3);

	// Nothing else can supply a group that the peer does not have.
	for key in [&group, &process, &object] {
		let name = state.name(key);
		state.missing(&name, &[], 0);
		assert_eq!(state.nodes.contains_key(key), *key != group);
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
		assert!(state.nodes.is_empty());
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
			state.absent(&key, 0);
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
		assert_eq!(state.ready.len(), 3);
		assert!(state.nodes.is_empty());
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
		state.absent(key, 0);
	}
	assert_eq!(messages(&mut state).len(), 2);

	// The peer sends the process for both subjects, and the index rejects the first.
	for key in [&first, &second] {
		let name = state.name(key);
		state.input(&name, PROCESS_NODE).unwrap();
	}
	let name = state.name(&first);
	state.missing(&name, &[], 0);
	state.verify.remove(&first);
	state.fail(&first, 0);
	update_process(&state, &second.0, None, &[]);
	let name = state.name(&second);
	state.reply(&name, PROCESS_NODE).unwrap();
	state.drain(0);
	assert_eq!(sequences(&state), [1]);
	let sent = messages(&mut state);
	assert!(
		matches!(sent.as_slice(), [GetMessage::Root(root)] if root.sequence == 0 && root.error.is_some())
	);
	assert!(state.nodes.is_empty());
}

#[test]
fn an_available_process_names_the_subject_of_a_runner() {
	let mut state = runner();
	let key = (process(), subject());
	let log = tg::Id::from(tg::blob::Id::new(b"log"));
	add(&mut state, process_root(&key, 0, &log_goal()));
	update_process(&state, &key.0, Some(&log), &[]);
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

fn runner() -> Get {
	Get {
		lifetime: 1,
		runner: true,
		..Default::default()
	}
}

fn pull() -> Get {
	Get {
		lifetime: 1,
		..Default::default()
	}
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

fn add(state: &mut Get, root: PutRootMessage) {
	state.add_root(root, &[], 0);
	state.drain(0);
}

/// Get the nodes that the sync is looking for or that the peer must send.
fn needed(state: &Get) -> Vec<Key> {
	state
		.nodes
		.iter()
		.filter(|(_, node)| {
			node.state == State::Queued || (node.state == State::Requested && !node.missing)
		})
		.map(|(key, _)| key.clone())
		.collect()
}

fn messages(state: &mut Get) -> Vec<GetMessage> {
	std::iter::from_fn(|| state.next_message()).collect()
}

fn sequences(state: &Get) -> Vec<u64> {
	state.ready.iter().map(|root| root.sequence).collect()
}

fn permitted(state: &Get, key: &Key, permissions: Set) -> bool {
	let graph = state.graph.lock().unwrap();
	graph.permissions(&key.0, &key.1, 0).contains(permissions)
}

/// Send a node from the peer.
fn store(state: &mut Get, key: &Key, children: &[tg::Id]) {
	store_with(state, key, children, SUBTREE);
}

fn store_with(state: &mut Get, key: &Key, children: &[tg::Id], permissions: Set) {
	state.absent(key, 0);
	messages(state);
	let data = directory(children);
	let update = crate::graph::UpdateObjectLocalArg {
		data: Some(&data),
		marked: true,
		metadata: Some(tg::object::Metadata::default()),
		put: Some([1; 16]),
		storage: Some(tg::object::storage::Set::NODE),
		transferred: true,
		..Default::default()
	};
	let id = key.0.clone().try_into().unwrap();
	state.graph.lock().unwrap().update_object_local(&id, update);
	let name = state.name(key);
	state.reply(&name, permissions).unwrap();
	state.drain(0);
}

/// Send a process from the peer.
fn store_process(state: &mut Get, key: &Key, log: Option<&tg::Id>, permissions: Set) {
	store_process_with(state, key, log, &[], permissions);
}

fn store_process_with(
	state: &mut Get,
	key: &Key,
	log: Option<&tg::Id>,
	children: &[tg::Id],
	permissions: Set,
) {
	state.absent(key, 0);
	messages(state);
	update_process(state, &key.0, log, children);
	let name = state.name(key);
	state.reply(&name, permissions).unwrap();
	state.drain(0);
}

fn update_process(state: &Get, id: &tg::Id, log: Option<&tg::Id>, children: &[tg::Id]) {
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
	let update = crate::graph::UpdateProcessLocalArg {
		children: Some(&children),
		data: Some(&data),
		marked: true,
		metadata: Some(tg::process::Metadata::default()),
		permissions: None,
		storage: Some(tg::process::storage::Set::NODE),
		transferred: true,
	};
	state
		.graph
		.lock()
		.unwrap()
		.update_process_local(&id, update);
}

/// Load a node that is already stored.
fn load(state: &Get, id: &tg::Id, children: &[tg::Id]) {
	let data = directory(children);
	let update = crate::graph::UpdateObjectLocalArg {
		data: Some(&data),
		metadata: Some(tg::object::Metadata::default()),
		storage: Some(tg::object::storage::Set::NODE),
		..Default::default()
	};
	let id = id.clone().try_into().unwrap();
	state.graph.lock().unwrap().update_object_local(&id, update);
}

/// Find a node that is already stored.
fn available(state: &mut Get, key: &Key, descendants: bool) {
	let (id, subject) = key;
	state
		.graph
		.lock()
		.unwrap()
		.complete(id, subject, descendants, 1);
	state.available(key, 0);
	state.drain(0);
}

/// Report that the peer cannot send a node.
fn miss(state: &mut Get, key: &Key) {
	state.absent(key, 0);
	messages(state);
	let name = state.name(key);
	state.missing(&name, &[], 0);
	state.drain(0);
}

/// Report that a node is not stored anywhere.
fn fail(state: &mut Get, key: &Key) {
	miss(state, key);
	state.verify.remove(key);
	state.fail(key, 0);
	state.drain(0);
}
