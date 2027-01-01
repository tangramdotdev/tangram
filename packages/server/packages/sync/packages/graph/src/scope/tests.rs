use {
	super::{Graph, Subject},
	tangram_client::{self as tg, object::Id, sync::PutRootMessage},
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
		insert(&mut graph, &first, &[]);
		extend(&mut graph, &parent, &subject, &data, true);
		let data = file_data(&blob);
		extend(&mut graph, &file, &subject, &data, true);
		let blob = Id::from(blob);
		assert!(graph.scope_permissions(&blob, &subject).unwrap());

		// Fail the directory while the file still needs its result.
		let second = root(&file, &subject, 1, subtree);
		insert(&mut graph, &second, &[]);
		graph.release_scope(&parent, &subject, true);
		while graph.clean(0, 0, 1) {}
		assert!(!graph.in_scope(&sibling.into(), &subject));
		assert!(graph.in_scope(&file.clone().into(), &subject));
		assert_eq!(
			graph.scope_permissions(&blob, &subject),
			subtree.then_some(true)
		);

		// Complete the last root and reclaim every edge.
		graph.release_scope(&file, &subject, subtree);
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
	insert(&mut graph, &first, &[]);
	extend(&mut graph, &file, &subject, &data, false);
	assert!(graph.scope_permissions(&blob, &subject).is_none());

	// Two overlapping roots can use the same edge even when its proof arrives later.
	for sequence in [1, 2] {
		let next = root(&file, &subject, sequence, true);
		insert(&mut graph, &next, &[]);
	}
	assert!(!graph.scope_permissions(&blob, &subject).unwrap());
	extend(&mut graph, &file, &subject, &data, true);
	graph.release_scope(&file, &subject, true);
	assert!(!graph.clean(0, 0, 1));
	assert!(graph.scope_permissions(&blob, &subject).unwrap());

	// Only the original node request remains.
	graph.release_scope(&file, &subject, true);
	while graph.clean(0, 0, 1) {}
	assert!(graph.scope_permissions(&blob, &subject).is_none());
	graph.release_scope(&file, &subject, false);
	while graph.clean(0, 0, 1) {}
	assert_eq!(graph.nodes.len(), 0);
}

#[test]
fn shared_edges_do_not_share_a_subjects_subtree_permission() {
	let mut graph = Graph::default();
	let alice = Subject::Process(tg::process::Id::new());
	let bob = Subject::Process(tg::process::Id::new());
	let file = Id::from(tg::file::Id::new(b"file"));
	let blob = tg::blob::Id::new(b"contents");
	let data = file_data(&blob);
	let blob = Id::from(blob);
	let first = root(&file, &alice, 0, true);
	let parent = tg::Id::from(tg::directory::Id::new(b"parent"));
	insert(&mut graph, &first, std::slice::from_ref(&parent));
	let second = root(&file, &bob, 1, true);
	insert(&mut graph, &second, &[]);
	let third = root(&file, &alice, 2, false);
	insert(&mut graph, &third, &[]);
	assert_eq!(graph.scope_ancestors(&file, &alice), &[parent]);
	assert_eq!(graph.scope_ancestors(&file, &bob), []);

	// Only Alice has read the file, with a subtree permission.
	extend(&mut graph, &file, &alice, &data, true);
	assert!(graph.scope_permissions(&blob, &alice).unwrap());
	assert_eq!(graph.scope_permissions(&file, &bob), Some(false));
	assert!(graph.scope_permissions(&blob, &bob).is_none());

	// Bob's node permission puts the blob in scope without granting read access.
	extend(&mut graph, &file, &bob, &data, false);
	extend(&mut graph, &file, &bob, &data, false);
	graph.release_scope(&file, &alice, true);
	while graph.clean(0, 0, 1) {}
	assert_eq!(graph.take_released_scopes(), Vec::<tg::Id>::new());
	assert_eq!(graph.scope_permissions(&file, &alice), Some(false));
	assert!(graph.scope_permissions(&blob, &alice).is_none());
	assert_eq!(graph.scope_permissions(&blob, &bob), Some(false));
	graph.release_scope(&file, &bob, true);
	graph.release_scope(&file, &alice, false);
	while graph.clean(0, 0, 1) {}
	assert_eq!(graph.nodes.len(), 0);
}

#[test]
fn cleaning_a_wide_scope_releases_one_edge_at_a_time() {
	let mut graph = Graph::default();
	let subject = Subject::Process(tg::process::Id::new());
	let id = tg::directory::Id::new(b"root").into();
	let children = (0..100)
		.map(|i| tg::file::Id::new(&[i]).into())
		.collect::<Vec<_>>();
	let data = directory(&children);
	let root = root(&id, &subject, 0, true);
	insert(&mut graph, &root, &[]);
	extend(&mut graph, &id, &subject, &data, false);
	graph.release_scope(&id, &subject, true);
	assert!(graph.clean(0, 0, 1));
	assert!(graph.releasing_scopes());
	assert_eq!(graph.take_released_scopes().len(), 2);
	while graph.clean(0, 0, 5) {}
	assert_eq!(graph.nodes.len(), 0);
}

#[test]
fn a_later_goal_brings_more_of_a_process_into_scope() {
	let mut graph = Graph::default();
	let subject = Subject::Process(tg::process::Id::new());
	let process = tg::Id::from(tg::process::Id::new());
	let child = tg::Id::from(tg::process::Id::new());
	let output = tg::Id::from(tg::blob::Id::new(b"output"));

	// Read the process, and then read it again for more of its children.
	let added = graph.insert_scope(&process, &subject, &[], true);
	assert_eq!(added, std::slice::from_ref(&process));
	let children = [child.clone()];
	let added = graph.extend_scope(&process, &subject, &children, false);
	assert_eq!(added, std::slice::from_ref(&child));
	let children = [child.clone(), output.clone()];
	let added = graph.extend_scope(&process, &subject, &children, false);
	assert_eq!(added, std::slice::from_ref(&output));

	// A second root for the child keeps only the child.
	assert_eq!(graph.insert_scope(&child, &subject, &[], true), []);
	graph.release_scope(&process, &subject, true);
	while graph.clean(0, 0, 1) {}
	assert!(!graph.in_scope(&process, &subject));
	assert!(!graph.in_scope(&output, &subject));
	assert!(graph.in_scope(&child, &subject));
}

fn root(id: &Id, subject: &Subject, sequence: u64, subtree: bool) -> PutRootMessage {
	PutRootMessage {
		availability: tg::Availability::Object(tg::object::Availability { subtree }),
		id: id.clone().into(),
		kind: None,
		principal: subject.try_to_principal().unwrap(),
		priority: tg::sync::Priority::Normal,
		public: false,
		sequence,
	}
}

fn insert(graph: &mut Graph, root: &PutRootMessage, ancestors: &[tg::Id]) {
	let descendants = Graph::root_descendants(root);
	graph.insert_scope(
		&root.id,
		&root.principal.to_subject(),
		ancestors,
		descendants,
	);
}

fn extend(
	graph: &mut Graph,
	id: &Id,
	subject: &Subject,
	data: &tg::object::Data,
	authorized: bool,
) {
	let arg = crate::UpdateObjectLocalArg {
		data: Some(data),
		..Default::default()
	};
	graph.update_object_local(id, arg);
	let children = graph.children(&id.clone().into());
	graph.extend_scope(&id.clone().into(), subject, &children, authorized);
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
