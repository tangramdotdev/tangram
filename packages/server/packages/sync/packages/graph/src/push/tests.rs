use {
	super::{Graph, Id, Set, Subject, Tokens},
	tangram_client::{self as tg, sync::PutRootMessage},
};

#[test]
fn a_later_file_root_keeps_only_its_requested_scope_after_a_sibling_fails() {
	for subtree in [false, true] {
		let mut graph = Graph::default();
		let subject = Subject::Process(tg::process::Id::new());
		let parent = tg::directory::Id::new(b"parent").into();
		let file = Id::from(tg::file::Id::new(b"file"));
		let sibling = Id::from(tg::file::Id::new(b"missing"));
		let blob = tg::blob::Id::new(b"contents");
		let data = directory(&[file.clone(), sibling.clone()]);

		// Discover the file and blob through the directory before the second root arrives.
		let first = root(&parent, &subject, 0, true);
		graph.retain_push(&first, &subject);
		let permissions = tg::authorization::permission::Set::Object(Set::SUBTREE);
		graph.extend_push(&parent, &subject, &data, permissions);
		let data = file_data(&blob);
		graph.extend_push(&file, &subject, &data, permissions);
		let blob = Id::from(blob);
		assert!(graph.try_push_authorization(&blob, &subject).unwrap().0);

		// Fail the directory while the file still needs its result.
		let second = root(&file, &subject, 1, subtree);
		graph.retain_push(&second, &subject);
		graph.release_push(&parent, &subject, 0, true);
		while graph.clean(0, 0, 1) {}
		assert!(!graph.has_push(&sibling.into(), &subject));
		assert!(graph.has_push(&file.clone().into(), &subject));
		assert_eq!(
			graph.try_push_authorization(&blob, &subject).map(|p| p.0),
			subtree.then_some(true)
		);

		// Complete the last root and reclaim every edge.
		graph.release_push(&file, &subject, 1, subtree);
		while graph.clean(0, 0, 1) {}
		assert_eq!(graph.nodes.len(), 0);
	}
}

#[test]
fn a_subtree_request_activates_an_already_read_node_once() {
	let mut graph = Graph::default();
	let subject = Subject::Process(tg::process::Id::new());
	let file = Id::from(tg::file::Id::new(b"file"));
	let blob = tg::blob::Id::new(b"contents");
	let data = file_data(&blob);
	let blob = Id::from(blob);
	let first = root(&file, &subject, 0, false);
	graph.retain_push(&first, &subject);
	let permissions = tg::authorization::permission::Set::Object(Set::NODE);
	graph.extend_push(&file, &subject, &data, permissions);
	assert!(graph.try_push_authorization(&blob, &subject).is_none());

	// Two overlapping roots can use the same edge even when its proof arrives later.
	for sequence in [1, 2] {
		let next = root(&file, &subject, sequence, true);
		graph.retain_push(&next, &subject);
	}
	assert!(!graph.try_push_authorization(&blob, &subject).unwrap().0);
	let permissions = tg::authorization::permission::Set::Object(Set::SUBTREE);
	graph.extend_push(&file, &subject, &data, permissions);
	graph.release_push(&file, &subject, 1, true);
	assert!(!graph.clean(0, 0, 1));
	assert!(graph.try_push_authorization(&blob, &subject).unwrap().0);

	// Only the original node request remains.
	graph.release_push(&file, &subject, 2, true);
	while graph.clean(0, 0, 1) {}
	assert!(graph.try_push_authorization(&blob, &subject).is_none());
	graph.release_push(&file, &subject, 0, false);
	while graph.clean(0, 0, 1) {}
	assert_eq!(graph.nodes.len(), 0);
}

#[test]
fn shared_edges_do_not_share_a_subjects_tokens_or_subtree_permission() {
	let mut graph = Graph::default();
	let alice = Subject::Process(tg::process::Id::new());
	let bob = Subject::Process(tg::process::Id::new());
	let file = Id::from(tg::file::Id::new(b"file"));
	let blob = tg::blob::Id::new(b"contents");
	let data = file_data(&blob);
	let blob = Id::from(blob);
	let mut first = root(&file, &alice, 0, true);
	let token = tg::authorization::Token {
		body: tg::authorization::Body {
			expires_at: 100,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			resource: file.clone().into(),
			root: None,
			subject: None,
			sync: None,
		},
		secret_id: 0,
		signature: Vec::new(),
	};
	first.tokens = Tokens::with_authorization([token]);
	graph.retain_push(&first, &alice);
	let second = root(&file, &bob, 1, true);
	graph.retain_push(&second, &bob);
	let third = root(&file, &alice, 2, false);
	graph.retain_push(&third, &alice);

	// Only Alice has read the file, with a subtree permission.
	let subtree = tg::authorization::permission::Set::Object(Set::SUBTREE);
	graph.extend_push(&file, &alice, &data, subtree);
	assert_eq!(
		graph.try_push_authorization(&file, &alice).unwrap().1,
		first.tokens
	);
	assert!(graph.try_push_authorization(&blob, &alice).unwrap().0);
	assert_eq!(
		graph.try_push_authorization(&file, &bob),
		Some((false, Tokens::default()))
	);
	assert!(graph.try_push_authorization(&blob, &bob).is_none());

	// Bob's node permission puts the blob in scope without granting read access.
	let node = tg::authorization::permission::Set::Object(Set::NODE);
	graph.extend_push(&file, &bob, &data, node);
	graph.extend_push(&file, &bob, &data, node);
	graph.release_push(&file, &alice, 0, true);
	while graph.clean(0, 0, 1) {}
	assert_eq!(graph.take_finished_pushes(), Vec::<tg::Id>::new());
	assert_eq!(
		graph.try_push_authorization(&file, &alice),
		Some((false, Tokens::default()))
	);
	assert!(graph.try_push_authorization(&blob, &alice).is_none());
	assert_eq!(
		graph.try_push_authorization(&blob, &bob),
		Some((false, Tokens::default()))
	);
	graph.release_push(&file, &bob, 1, true);
	graph.release_push(&file, &alice, 2, false);
	while graph.clean(0, 0, 1) {}
	assert_eq!(graph.nodes.len(), 0);
}

#[test]
fn cleaning_a_wide_push_releases_one_edge_at_a_time() {
	let mut graph = Graph::default();
	let subject = Subject::Process(tg::process::Id::new());
	let id = tg::directory::Id::new(b"root").into();
	let children = (0..100)
		.map(|i| tg::file::Id::new(&[i]).into())
		.collect::<Vec<_>>();
	let data = directory(&children);
	let root = root(&id, &subject, 0, true);
	graph.retain_push(&root, &subject);
	let permissions = tg::authorization::permission::Set::Object(Set::NODE);
	graph.extend_push(&id, &subject, &data, permissions);
	graph.release_push(&id, &subject, 0, true);
	assert!(graph.clean(0, 0, 1));
	assert!(graph.releasing_pushes());
	assert_eq!(graph.take_finished_pushes().len(), 2);
	while graph.clean(0, 0, 5) {}
	assert_eq!(graph.nodes.len(), 0);
}

fn root(id: &Id, subject: &Subject, sequence: u64, subtree: bool) -> PutRootMessage {
	PutRootMessage {
		availability: tg::object::Availability { subtree },
		id: id.clone(),
		kind: None,
		principal: subject.try_to_principal().unwrap(),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence,
		tokens: Tokens::default(),
	}
}

fn directory(children: &[Id]) -> tg::object::Data {
	let entries = children
		.iter()
		.enumerate()
		.map(|(i, id)| {
			(
				i.to_string(),
				tg::graph::data::Edge::Object(id.clone().try_into().unwrap()),
			)
		})
		.collect();
	let leaf = tg::graph::data::DirectoryLeaf { entries };
	tg::object::Data::Directory(tg::directory::Data::Node(tg::graph::data::Directory::Leaf(
		leaf,
	)))
}

fn file_data(blob: &tg::blob::Id) -> tg::object::Data {
	let file = tg::graph::data::File {
		contents: Some(blob.clone()),
		dependencies: std::collections::BTreeMap::new(),
		executable: false,
		module: None,
	};
	tg::object::Data::File(tg::file::Data::Node(file))
}
