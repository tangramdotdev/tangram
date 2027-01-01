use {
	super::{Actions, Node},
	crate::{Graph, Order},
	tangram_client::{
		authorization::Subject,
		prelude::*,
		sync::{GetNodeMessage, Priority, PushKind, PutRootMessage},
	},
};

const HIGH: Order = (Priority::High, None);
const NORMAL: Order = (Priority::Normal, None);

#[test]
fn a_put_ends_after_the_stages_finish_every_node() {
	let mut graph = Graph::default();
	let id = tg::Id::from(tg::directory::Id::new(b"directory"));
	let child = tg::Id::from(tg::blob::Id::new(b"child"));
	request(&mut graph, &id, true);
	let node = take_node(&mut graph);
	graph.end_remote_input();
	assert!(!graph.end_remote());

	// The child is enqueued before its parent is finished.
	graph.update_node_remote_sent(&node);
	graph.finish_node_remote(&node, [(child.clone(), None)]);
	assert!(!graph.end_remote());
	let node = take_node(&mut graph);
	assert_eq!(node.id, child);
	graph.update_node_remote_sent(&node);
	graph.finish_node_remote(&node, []);
	assert!(graph.end_remote());
}

#[test]
fn a_put_waits_for_every_specifier() {
	let mut graph = Graph::default();
	let specifier = "team/project".parse::<tg::Specifier>().unwrap();
	let message = message(&tg::group::Id::new().into(), false);
	for _ in 0..2 {
		graph.insert_remote_selector(specifier.clone(), &message);
	}
	graph.end_remote_input();
	let Actions { specifiers, .. } = graph.take_remote_actions();
	assert_eq!(specifiers, std::slice::from_ref(&specifier));
	assert!(!graph.end_remote());
	graph.resolve_remote_selector(&specifier, None).unwrap();
	assert!(graph.end_remote());
}

#[test]
fn a_promotion_applies_until_the_node_leaves_the_scope() {
	let mut graph = Graph::default();
	graph.start_remote(true);
	let id = tg::Id::from(tg::blob::Id::new(b"blob"));
	let subject = Subject::Root;
	let mut node = Node::new(id.clone(), false);
	let mut first = root(&id);
	graph.insert_remote_root(&mut first, &[], true);
	assert_eq!(graph.remote_order(&node), NORMAL);

	// Only a more urgent order is a promotion.
	graph.prioritize_remote(&id, Some(&subject), HIGH);
	graph.prioritize_remote(&id, Some(&subject), HIGH);
	graph.prioritize_remote(&id, Some(&subject), NORMAL);
	let promotions = graph.take_remote_actions().promotions;
	assert_eq!(promotions, [(id.clone(), HIGH)]);
	assert_eq!(graph.remote_order(&node), HIGH);
	node.push_kind = Some(PushKind::ScheduledCommand);
	assert_eq!(graph.remote_order(&node), HIGH);

	// Another root keeps the node in scope.
	let mut second = root(&id);
	graph.insert_remote_root(&mut second, &[], true);
	assert!(graph.finish_remote_root(first.sequence));
	assert_eq!(graph.remote_order(&node), HIGH);
	assert!(graph.finish_remote_root(second.sequence));
	assert!(!graph.finish_remote_root(second.sequence));
	let order = (Priority::Normal, Some(PushKind::ScheduledCommand));
	assert_eq!(graph.remote_order(&node), order);
}

#[test]
fn a_request_waits_until_its_node_is_in_scope() {
	let mut graph = Graph::default();
	graph.start_remote(true);
	let directory = tg::Id::from(tg::process::Id::new());
	let child = tg::Id::from(tg::blob::Id::new(b"child"));
	let mut root = root(&directory);
	graph.insert_remote_root(&mut root, &[], false);
	let parent = take_node(&mut graph);

	// Ask for the child before this side reads its parent.
	let mut message = message(&child, false);
	message.priority = Priority::High;
	assert!(
		graph
			.update_node_remote_requested(child.clone(), message)
			.unwrap()
	);
	assert!(graph.take_remote_actions().nodes.is_empty());
	let goal = tg::process::Availability::default();
	graph.update_node_remote_children(&parent, std::slice::from_ref(&child), &goal);
	let Actions {
		nodes, promotions, ..
	} = graph.take_remote_actions();
	assert_eq!(promotions, [(child.clone(), HIGH)]);
	assert_eq!(nodes.len(), 1);
	assert_eq!(nodes[0].id, child);
	assert!(nodes[0].send);
}

#[test]
fn the_peer_learns_once_that_a_node_is_pending() {
	let mut graph = Graph::default();
	let id = tg::Id::from(tg::blob::Id::new(b"blob"));
	assert!(graph.update_node_remote_pending(&id));
	assert!(!graph.update_node_remote_pending(&id));
}

#[test]
fn a_lookup_finds_the_children_of_a_node_that_the_peer_has() {
	let mut graph = Graph::default();
	let id = tg::Id::from(tg::directory::Id::new(b"directory"));
	let availability = |subtree| tg::Availability::Object(tg::object::Availability { subtree });
	assert!(graph.update_node_remote_available(&id, None, &availability(false)));
	let node = take_node(&mut graph);
	assert!(node.lookup && !node.send && !node.descendants);
	graph.finish_node_remote(&node, []);
	assert_eq!(graph.take_remote_actions().lookups, [None]);

	// The peer needs nothing else once it has the descendants.
	assert!(!graph.update_node_remote_available(&id, None, &availability(true)));
	let Actions {
		available, nodes, ..
	} = graph.take_remote_actions();
	assert!(available);
	assert!(nodes.is_empty());
}

fn request(graph: &mut Graph, id: &tg::Id, eager: bool) {
	let message = message(id, eager);
	assert!(
		graph
			.update_node_remote_requested(id.clone(), message)
			.unwrap()
	);
}

fn message(id: &tg::Id, eager: bool) -> GetNodeMessage {
	GetNodeMessage {
		descendants: true,
		eager,
		kind: None,
		priority: Priority::Normal,
		process: tg::process::Availability::default(),
		selector: tg::Selector::Id(id.clone()),
		subject: None,
	}
}

fn root(id: &tg::Id) -> PutRootMessage {
	let availability = if id.kind().is_object() {
		tg::Availability::Object(tg::object::Availability { subtree: true })
	} else {
		tg::Availability::Process(tg::process::Availability {
			node_output_objects: true,
			..Default::default()
		})
	};
	PutRootMessage {
		availability,
		id: id.clone(),
		kind: None,
		principal: tg::Principal::Root,
		priority: Priority::Normal,
		public: false,
		sequence: 0,
	}
}

fn take_node(graph: &mut Graph) -> Node {
	let mut nodes = graph.take_remote_actions().nodes;
	assert_eq!(nodes.len(), 1);
	nodes.pop().unwrap()
}
