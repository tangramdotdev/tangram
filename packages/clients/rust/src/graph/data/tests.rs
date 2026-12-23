use {super::*, std::collections::BTreeMap};

#[test]
fn a_leaf_round_trips() {
	let graph = Graph::Leaf(Leaf { nodes: files(2) });
	let bytes = graph.serialize().unwrap();
	assert_eq!(Graph::deserialize(bytes).unwrap(), graph);
	let json = graph.serialize_json().unwrap();
	assert_eq!(Graph::deserialize(json).unwrap(), graph);
}

#[test]
fn a_branch_round_trips() {
	let branch = Branch {
		children: vec![Child {
			count: 2,
			graph: tg::graph::Id::new(b"graph"),
		}],
	};
	let graph = Graph::Branch(branch);
	let bytes = graph.serialize().unwrap();
	assert_eq!(Graph::deserialize(bytes).unwrap(), graph);
	let json = graph.serialize_json().unwrap();
	assert_eq!(Graph::deserialize(json).unwrap(), graph);
	assert_eq!(graph.count(), 2);
}

#[test]
fn split_keeps_nodes_that_fit_in_one_leaf() {
	let leaves = Leaf::split(files(tg::object::MAX_CHILDREN));
	assert_eq!(leaves.len(), 1);
	assert_eq!(leaves[0].nodes.len(), tg::object::MAX_CHILDREN);
}

#[test]
fn split_starts_a_new_leaf_when_the_children_do_not_fit() {
	let leaves = Leaf::split(files(tg::object::MAX_CHILDREN + 1));
	let counts = leaves
		.iter()
		.map(|leaf| leaf.nodes.len())
		.collect::<Vec<_>>();
	assert_eq!(counts, vec![tg::object::MAX_CHILDREN, 1]);
}

#[test]
fn split_starts_a_new_leaf_when_the_size_does_not_fit() {
	// Create symlink nodes with long paths and no children.
	let path = "x".repeat(100_000);
	let nodes = Vec::from_fn(25, |_| {
		Node::Symlink(Symlink {
			artifact: None,
			path: Some(path.clone().into()),
		})
	});
	let leaves = Leaf::split(nodes);
	assert!(leaves.len() > 1);
	for leaf in leaves {
		let bytes = Graph::Leaf(leaf).serialize().unwrap();
		assert!(bytes.len() <= tg::object::MAX_SIZE);
	}
}

#[test]
fn split_counts_each_child_once() {
	let contents = tg::blob::Id::new(b"contents");
	let nodes = Vec::from_fn(2 * tg::object::MAX_CHILDREN, |_| {
		Node::File(File {
			contents: Some(contents.clone()),
			dependencies: BTreeMap::new(),
			executable: false,
			module: None,
		})
	});
	let leaves = Leaf::split(nodes);
	assert_eq!(leaves.len(), 1);
}

fn files(count: usize) -> Vec<Node> {
	Vec::from_fn(count, |index| {
		Node::File(File {
			contents: Some(tg::blob::Id::new(index.to_string().as_bytes())),
			dependencies: BTreeMap::new(),
			executable: false,
			module: None,
		})
	})
}

#[test]
fn dependency_paths_round_trip_without_changing_object_identity() {
	let id = tg::file::Id::new(b"child");
	let parent = tg::directory::Id::new(b"parent");
	let reference = format!("{id}?ancestors[0]={parent}")
		.parse::<tg::Reference>()
		.unwrap();
	let dependency = format!("{id}?ancestors[0]={parent}&path=src%2Ffile")
		.parse::<Dependency>()
		.unwrap();
	assert_eq!(
		reference.options().ancestors,
		[tg::object::Id::from(parent.clone())]
	);
	assert_eq!(dependency.options.ancestors, [tg::object::Id::from(parent)]);
	let json = serde_json::to_value(&dependency).unwrap();
	assert!(json.is_string());
	assert_eq!(
		serde_json::from_value::<Dependency>(json).unwrap(),
		dependency
	);

	let file = File {
		contents: None,
		dependencies: BTreeMap::from([(reference, Some(dependency))]),
		executable: false,
		module: None,
	};
	let stored = file.without_location().unwrap();
	let (reference, dependency) = stored.dependencies.first_key_value().unwrap();
	assert_eq!(reference.options().ancestors, Vec::<tg::object::Id>::new());
	let dependency = dependency.as_ref().unwrap();
	assert_eq!(dependency.options.ancestors, Vec::<tg::object::Id>::new());
	assert_eq!(dependency.path(), Some(std::path::Path::new("src/file")));
}

#[test]
fn dependency_keys_ignore_ancestors_but_preserve_distinct_targets() {
	let parent = tg::directory::Id::new(b"parent");
	let child = tg::file::Id::new(b"child");
	let plain = "./child".parse::<tg::Reference>().unwrap();
	let hinted = format!("./child?ancestors[0]={parent}").parse().unwrap();
	let dependency = child.to_string().parse::<Dependency>().unwrap();
	let hinted_dependency = format!("{child}?ancestors[0]={parent}")
		.parse::<Dependency>()
		.unwrap();
	let mut file = File {
		contents: None,
		dependencies: BTreeMap::from([
			(plain.clone(), Some(dependency.clone())),
			(hinted, Some(hinted_dependency)),
		]),
		executable: false,
		module: None,
	};
	let stored = file.clone().without_location().unwrap();
	assert_eq!(
		stored.dependencies,
		BTreeMap::from([(plain.clone(), Some(dependency))])
	);
	file.dependencies.insert(plain, None);
	assert!(file.without_location().is_err());
}
