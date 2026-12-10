use {
	super::{Graph, ProcessNode, UpdateObjectLocalArg, UpdateProcessLocalArg},
	tangram_client::prelude::*,
};

#[test]
fn local_authorization_sync_token_collection_scales() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let root_id: tg::object::Id = tg::blob::Id::new(&0_usize.to_le_bytes()).into();
	let body = tg::authorization::Body {
		expires_at: i64::MAX,
		permissions: vec![tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		)],
		principal: Some(tg::Principal::Root),
		resource: root_id.into(),
		sync: Some(tg::sync::Id::new()),
	};
	let sync = tg::authorization::Token::sign(body, &key).unwrap();
	let required = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::NODE,
	);
	let count = 4096_usize;
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let mut expected = tg::authorization::tokens::Entry::default();
	let mut last_key = None;
	let mut last = None;
	for index in 0..count {
		let id: tg::object::Id = tg::blob::Id::new(&index.to_le_bytes()).into();
		let body = tg::authorization::Body {
			expires_at: i64::MAX,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			principal: None,
			resource: id.clone().into(),
			sync: None,
		};
		let token = tg::authorization::Token::sign(body, &key).unwrap();
		let mut tokens = tg::authorization::tokens::Entry {
			authorization: vec![token.clone()],
		};
		if index == 0 {
			tokens.authorization.push(sync.clone());
		}
		let parents = last_key.map(super::Parent::Object).into_iter().collect();
		let node = super::ObjectNode {
			local_permissions: Some(required),
			local_tokens: tokens,
			parents,
			..Default::default()
		};
		let node_key = graph
			.nodes
			.insert(id.clone().into(), super::Node::Object(node));
		expected.authorization = vec![token, sync.clone()];
		last_key = Some(node_key);
		last = Some(id);
	}
	let id = last.unwrap();
	expected.normalize(Some(&id.clone().into()));
	let started = std::time::Instant::now();
	for _ in 0..16 {
		let authorization = graph.get_object_local_authorization(&id, required);
		assert_eq!(authorization.permissions, required);
		assert_eq!(authorization.tokens, expected);
	}
	let elapsed = started.elapsed();
	eprintln!("authorized 16 requests across {count} ancestors in {elapsed:?}");
	assert!(
		elapsed < std::time::Duration::from_secs(1),
		"collecting ancestor sync tokens took {elapsed:?}"
	);
}

#[test]
fn ancestor_token_collection_scales() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	for count in [64_usize, 256, 1024] {
		let arg = tg::sync::Arg::default();
		let mut graph = Graph::new(&arg, false);
		let mut expected = Vec::new();
		let mut last_key = None;
		let mut last = None;
		for index in 0..count {
			let id: tg::Id = tg::blob::Id::new(&index.to_le_bytes()).into();
			let body = tg::authorization::Body {
				expires_at: i64::MAX,
				permissions: vec![tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				)],
				principal: None,
				resource: id.clone(),
				sync: None,
			};
			let token = tg::authorization::Token::sign(body, &key).unwrap();
			expected.push(token.clone());
			let tokens = tg::authorization::tokens::Entry {
				authorization: vec![token],
			};
			let parents = last_key.map(super::Parent::Object).into_iter().collect();
			let node = super::ObjectNode {
				local_tokens: tokens.clone(),
				parents,
				remote_tokens: tokens,
				..Default::default()
			};
			let node_key = graph.nodes.insert(id.clone(), super::Node::Object(node));
			last_key = Some(node_key);
			last = Some(id);
		}
		expected.sort_by_cached_key(ToString::to_string);
		let id = last.unwrap();
		let started = std::time::Instant::now();
		assert_eq!(graph.get_node_local_tokens(&id).authorization, expected);
		let elapsed = started.elapsed();
		eprintln!("collected {count} ancestor tokens in {elapsed:?}");
		assert!(
			elapsed < std::time::Duration::from_secs(5),
			"collecting ancestor tokens took {elapsed:?}"
		);
		assert_eq!(graph.get_node_remote_tokens(&id).authorization, expected);
	}
}

#[test]
fn inline_command_objects_are_distinct_process_children() {
	for count in [0, 2] {
		let id = tg::process::Id::new();
		let command_id = tg::command::Id::new(b"unused");
		let mut data = process_data(&command_id, Some(&[]));
		let objects = (0..count)
			.map(|index| tg::object::Id::from(tg::blob::Id::new(&[index])))
			.collect::<Vec<_>>();
		let args = objects
			.iter()
			.cycle()
			.take(usize::from(count) * 2)
			.map(|id| {
				tg::command::data::Value::Value(tg::value::Data::Object(tg::Referent::with_node(
					id.clone(),
				)))
			})
			.collect();
		let executable = tg::command::data::Executable {
			artifact: None,
			path: Some("true".into()),
		};
		let command = tg::process::data::Command {
			args,
			cwd: None,
			env: std::collections::BTreeMap::default(),
			executable: tg::Referent::with_node(executable),
			host: "test".to_owned(),
			stdin: None,
			user: None,
		};
		let command_id = command.id().unwrap();
		data.command = tg::Referent::with_node(tg::Either::Left(Box::new(command)));
		let arg = tg::sync::Arg::default();
		let mut graph = Graph::new(&arg, false);
		update_process(&mut graph, &id, &data);
		let process = graph
			.nodes()
			.get(&tg::Id::from(id))
			.unwrap()
			.unwrap_process_ref();
		assert_eq!(process.objects().unwrap().len(), usize::from(count));
		assert!(!graph.nodes().contains_key(&tg::Id::from(command_id)));
		for object in objects {
			assert!(graph.nodes().contains_key(&tg::Id::from(object)));
		}
	}
}

#[test]
fn received_object_is_not_stored_until_written() {
	let id = tg::object::Id::from(tg::blob::Id::new(b"pending"));
	let data = tg::object::Data::Blob(tg::blob::Data::Leaf(tg::blob::data::Leaf {
		bytes: b"pending".as_slice().into(),
	}));
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	graph.insert_local_root(id.clone().into());
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		id: &id,
		marked: None,
		metadata: None,
		permissions: Some(tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		)),
		put: None,
		requested: None,
		storage: None,
	};
	graph.update_object_local(update);
	assert!(!graph.get_object_local_availability(&id).subtree);
	assert!(!graph.end_local());
	let update = UpdateObjectLocalArg {
		data: None,
		id: &id,
		marked: Some(true),
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::NODE),
	};
	graph.update_object_local(update);
	assert!(graph.get_object_local_availability(&id).subtree);
	assert!(graph.end_local());
}

#[test]
fn lifted_authorization_tokens_for_sync_follow_attachment_ancestors() {
	let ids = [
		b"directory".as_slice(),
		b"first",
		b"second",
		b"first contents",
		b"second contents",
	]
	.map(|seed| tg::object::Id::from(tg::blob::Id::new(seed)));
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let mut tokens = Vec::from_fn(3, |_| {
		let body = tg::authorization::Body {
			expires_at: i64::MAX,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			principal: Some(tg::Principal::Root),
			resource: ids[0].clone().into(),
			sync: Some(tg::sync::Id::new()),
		};
		tg::authorization::Token::sign(body, &key).unwrap()
	});
	tokens.sort_by_cached_key(ToString::to_string);
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	update_object(&mut graph, &ids[0], &ids[1..3]);
	update_object(&mut graph, &ids[1], &ids[3..4]);
	update_object(&mut graph, &ids[2], &ids[4..5]);
	let entry = tg::authorization::tokens::Entry {
		authorization: tokens.clone(),
	};
	graph.update_object_tokens(&ids[0], &entry, &entry);
	for id in &ids {
		assert_eq!(
			graph
				.get_node_local_tokens(&id.clone().into())
				.authorization,
			tokens
		);
		assert_eq!(
			graph
				.get_node_remote_tokens(&id.clone().into())
				.authorization,
			tokens
		);
	}
	let mut graph = Graph::new(&arg, false);
	update_object(&mut graph, &ids[1], &ids[3..4]);
	update_object(&mut graph, &ids[2], &ids[4..5]);
	graph.update_object_tokens(&ids[1], &entry, &entry);
	graph.update_object_tokens(&ids[3], &entry, &entry);
	for id in [&ids[1], &ids[3]] {
		assert_eq!(
			graph
				.get_node_local_tokens(&id.clone().into())
				.authorization,
			tokens
		);
		assert_eq!(
			graph
				.get_node_remote_tokens(&id.clone().into())
				.authorization,
			tokens
		);
	}
	for id in [&ids[2], &ids[4]] {
		assert_eq!(
			graph
				.get_node_local_tokens(&id.clone().into())
				.authorization,
			Vec::new()
		);
		assert_eq!(
			graph
				.get_node_remote_tokens(&id.clone().into())
				.authorization,
			Vec::new()
		);
	}
}

#[test]
fn object_facts_settle_in_every_arrival_order() {
	// Create a diamond with a shared dependency.
	let ids = [b"root".as_slice(), b"left", b"right", b"shared"]
		.map(|seed| tg::object::Id::from(tg::blob::Id::new(seed)));
	let children = [
		vec![ids[1].clone(), ids[2].clone()],
		vec![ids[3].clone()],
		vec![ids[3].clone()],
		vec![],
	];
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	);

	// Compare every update and permission arrival order with the reference.
	for order in permutations([0, 1, 2, 3, 4]) {
		let arg = tg::sync::Arg::default();
		let mut graph = Graph::new(&arg, false);
		graph.insert_local_root(ids[0].clone().into());
		let mut granted = false;
		for index in order {
			if index == ids.len() {
				graph.update_object_local_permissions(&ids[0], permissions);
				granted = true;
			} else {
				update_object(&mut graph, &ids[index], &children[index]);
			}
			assert_object_reference(&graph, &ids[0], granted);
		}
		assert!(graph.end_local());
		for id in &ids {
			assert!(graph.object_local_permissions(id).contains(permissions));
			assert!(graph.get_object_local_availability(id).subtree);
		}
		let root = graph.nodes()[&tg::Id::from(ids[0].clone())].unwrap_object_ref();
		let metadata = &root.metadata().unwrap().subtree;
		assert_eq!(metadata.count, Some(5));
		assert_eq!(metadata.depth, Some(3));
		assert_eq!(metadata.size, Some(5));
		assert_eq!(metadata.solvable, Some(false));
		assert_eq!(metadata.solved, Some(true));

		// Repeated facts and edges must not count a shared dependency again.
		for index in order.into_iter().filter(|index| *index < ids.len()) {
			update_object(&mut graph, &ids[index], &children[index]);
			assert_object_reference(&graph, &ids[0], granted);
		}
		let root = graph.nodes()[&tg::Id::from(ids[0].clone())].unwrap_object_ref();
		assert_eq!(root.metadata().unwrap().subtree.count, Some(5));
	}
}

#[test]
fn process_facts_match_recomputation_in_every_arrival_order() {
	// Create the processes and their shared objects in all four aspects.
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let command = tg::command::Id::new(b"command");
	let error = tg::error::Id::new(b"error");
	let log = tg::blob::Id::new(b"log");
	let output = tg::blob::Id::new(b"output");
	let command_data = tg::object::Data::Command(
		serde_json::from_value(serde_json::json!({"executable": {}, "host": "test"})).unwrap(),
	);
	let error_data = tg::object::Data::Error(tg::error::Data::default());
	let mut parent_data = process_data(&command, Some(std::slice::from_ref(&child)));
	parent_data.error = Some(tg::Referent::with_node(tg::Either::Right(error.clone())));
	parent_data.log = Some(tg::Referent::with_node(log.clone()));
	parent_data.set_output(Some(tg::value::Data::Object(tg::Referent::with_node(
		output.clone().into(),
	))));
	let child_data = parent_data.clone();
	let child_data = tg::process::Data {
		children: Some(vec![]),
		..child_data
	};

	// Compare the intermediate states for every data arrival order.
	for order in permutations([0, 1, 2, 3, 4, 5]) {
		let arg = tg::sync::Arg::default();
		let mut graph = Graph::new(&arg, false);
		for event in order {
			match event {
				0 => update_process(&mut graph, &parent, &parent_data),
				1 => update_process(&mut graph, &child, &child_data),
				2 => update_object_data(&mut graph, &command.clone().into(), &command_data),
				3 => update_object_data(&mut graph, &error.clone().into(), &error_data),
				4 => update_object(&mut graph, &log.clone().into(), &[]),
				5 => update_object(&mut graph, &output.clone().into(), &[]),
				_ => unreachable!(),
			}
			for id in [&parent, &child] {
				let Some(node) = graph.nodes().get(&tg::Id::from(id.clone())) else {
					continue;
				};
				let node = node.unwrap_process_ref();
				let (metadata, storage) = reference_process(&graph, node);
				assert_eq!(
					node.metadata(),
					metadata.as_ref(),
					"order {order:?}, event {event}"
				);
				assert_eq!(node.local_storage(), storage);
				assert_eq!(
					serde_json::to_value(graph.get_process_local_availability(id)).unwrap(),
					serde_json::to_value(Graph::compute_process_availability_from_permissions(
						storage,
						Some(tg::authorization::permission::Set::Process(
							tg::authorization::permission::process::Set::all()
						))
					))
					.unwrap()
				);
			}
		}
	}
}

#[cfg(debug_assertions)]
#[test]
fn dependency_facts_reject_revisions() {
	for revised in [None, Some(2)] {
		let old = super::state::Facts {
			metadata: tg::object::metadata::Subtree {
				count: Some(1),
				..Default::default()
			},
			..Default::default()
		};
		let new = super::state::Facts {
			metadata: tg::object::metadata::Subtree {
				count: revised,
				..Default::default()
			},
			..Default::default()
		};
		assert!(
			std::panic::catch_unwind(|| {
				let mut dependencies = super::state::Dependencies::default();
				dependencies.insert(&old);
				dependencies.update(&old, &new);
			})
			.is_err()
		);
	}
	for old in [
		super::state::Facts {
			permissions: true,
			..Default::default()
		},
		super::state::Facts {
			storage: true,
			..Default::default()
		},
	] {
		assert!(
			std::panic::catch_unwind(|| {
				let mut dependencies = super::state::Dependencies::default();
				dependencies.insert(&old);
				dependencies.update(&old, &super::state::Facts::default());
			})
			.is_err()
		);
	}
}

#[test]
fn location_tokens_follow_ancestors() {
	let key = tg::authorization::Secret::generate(0, tg::authorization::Algorithm::Blake3);
	let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
	let child = tg::object::Id::from(tg::blob::Id::new(b"child"));
	let other = tg::object::Id::from(tg::blob::Id::new(b"other"));
	let body = tg::authorization::Body {
		expires_at: i64::MAX,
		permissions: vec![tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		)],
		principal: None,
		resource: parent.clone().into(),
		sync: None,
	};
	let token = tg::authorization::Token::sign(body, &key).unwrap();
	let remote = tg::Location::Remote(tg::location::Remote {
		name: "a".to_owned(),
		region: None,
	});
	let mut tokens = tg::authorization::Tokens::default();
	tokens.insert_authorization(remote.clone(), token.clone());
	let root = tg::Referent::with_node_and_tokens(tg::Selector::Id(parent.clone().into()), tokens);
	let arg = tg::sync::Arg {
		roots: vec![root],
		..Default::default()
	};
	let mut graph = Graph::new(&arg, false);

	// The root has its tokens before it is in the graph.
	let tokens = graph.get_node_location_tokens(&parent.clone().into());
	assert_eq!(tokens.authorization(&remote), std::slice::from_ref(&token));

	// A child inherits the tokens of the root, and an unrelated node does not.
	graph.update_object_remote(false, &parent, None, None, None);
	graph.update_object_remote(false, &child, Some(parent.clone().into()), None, None);
	graph.update_object_remote(false, &other, None, None, None);
	let tokens = graph.get_node_location_tokens(&child.into());
	assert_eq!(tokens.authorization(&remote), std::slice::from_ref(&token));
	assert_eq!(tokens.local_authorization(), []);
	assert!(graph.get_node_location_tokens(&other.into()).is_empty());
}

#[test]
fn remote_edges_inherit_existing_permissions_without_local_data() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
	let child = tg::object::Id::from(tg::blob::Id::new(b"child"));
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	);
	graph.update_object_local_permissions(&parent, permissions);
	graph.update_object_remote(false, &child, Some(parent.clone().into()), None, None);
	assert!(graph.object_local_permissions(&child).contains(permissions));
	assert!(!graph.get_object_local_availability(&child).subtree);
	update_object(&mut graph, &child, &[]);
	update_object(&mut graph, &parent, std::slice::from_ref(&child));
	let parent = graph.nodes()[&tg::Id::from(parent)].unwrap_object_ref();
	assert_eq!(parent.metadata().unwrap().subtree.count, Some(2));
	assert!(parent.local_availability().unwrap().subtree);
}

#[test]
fn object_metadata_waits_for_each_required_child_fact() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
	let child = tg::object::Id::from(tg::blob::Id::new(b"child"));
	update_object(&mut graph, &parent, std::slice::from_ref(&child));
	assert_eq!(
		graph.nodes()[&tg::Id::from(parent.clone())]
			.unwrap_object_ref()
			.metadata()
			.unwrap()
			.subtree
			.count,
		None
	);
	let metadata = tg::object::Metadata {
		node: tg::object::metadata::Node {
			size: 1,
			solvable: false,
			solved: true,
		},
		subtree: tg::object::metadata::Subtree {
			count: Some(4),
			..Default::default()
		},
	};
	let update = UpdateObjectLocalArg {
		data: None,
		id: &child,
		marked: None,
		metadata: Some(metadata),
		permissions: None,
		put: None,
		requested: None,
		storage: None,
	};
	graph.update_object_local(update);
	let parent = graph.nodes()[&tg::Id::from(parent)].unwrap_object_ref();
	assert_eq!(parent.metadata().unwrap().subtree.count, Some(5));
	assert_eq!(parent.metadata().unwrap().subtree.size, None);
}

#[test]
fn process_permissions_preserve_edge_and_aspect_boundaries() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let command = tg::command::Id::new(b"command");
	let permissions = tg::authorization::permission::Set::Process(
		tg::authorization::permission::process::Set::SUBTREE_LOG_OBJECTS,
	);
	graph.update_process_local_permissions(&parent, permissions);
	graph.update_process_remote(false, &child, Some(parent.clone().into()), None);
	let command_object = tg::object::Id::from(command.clone());
	graph.update_object_remote(
		false,
		&command_object,
		Some(parent.clone().into()),
		Some(crate::ObjectKind::Command),
		None,
	);
	let inherited = graph.process_local_permissions(&child);
	assert!(inherited.contains(permissions));
	assert!(inherited.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeLogObjects
	)));
	assert!(!inherited.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeOutputObjects
	)));
	assert!(graph.object_local_permissions(&command_object).is_empty());
	let permissions = tg::authorization::permission::Set::Process(
		tg::authorization::permission::process::Set::PARENT,
	);
	graph.update_process_local_permissions(&parent, permissions);
	assert_eq!(
		graph.process_local_permissions(&child),
		tg::authorization::permission::Set::Process(
			tg::authorization::permission::process::Set::all()
		)
	);
	assert!(graph.object_local_permissions(&command_object).is_empty());
}

#[test]
fn process_metadata_and_availability_settle_without_finalization() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let command = tg::command::Id::new(b"command");
	let output = tg::object::Id::from(tg::blob::Id::new(b"output"));
	let mut parent_data = process_data(&command, Some(std::slice::from_ref(&child)));
	parent_data.set_output(Some(tg::value::Data::Object(tg::Referent::with_node(
		output.clone(),
	))));
	update_process(&mut graph, &parent, &parent_data);
	let child_data = process_data(&command, None);
	update_process(&mut graph, &child, &child_data);
	assert_eq!(
		graph.nodes()[&tg::Id::from(child.clone())]
			.unwrap_process_ref()
			.metadata()
			.unwrap()
			.subtree
			.count,
		None
	);
	let command_data = tg::object::Data::Command(
		serde_json::from_value(serde_json::json!({"executable": {}, "host": "test"})).unwrap(),
	);
	update_object_data(&mut graph, &command.clone().into(), &command_data);
	let availability = graph.get_process_local_availability(&child);
	assert!(availability.node_command_objects);
	assert!(!availability.subtree_command_objects);
	let child_data = process_data(&command, Some(&[]));
	update_process(&mut graph, &child, &child_data);
	update_object(&mut graph, &output, &[]);
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	);
	graph.update_object_local_permissions(&command.into(), permissions);
	graph.update_object_local_permissions(&output, permissions);
	let parent = graph.nodes()[&tg::Id::from(parent)].unwrap_process_ref();
	let metadata = parent.metadata().unwrap();
	assert_eq!(metadata.subtree.count, Some(2));
	assert_eq!(metadata.node.command_objects.count, Some(1));
	assert_eq!(metadata.subtree.command_objects.count, Some(2));
	assert_eq!(metadata.subtree.command_objects.depth, Some(1));
	assert_eq!(metadata.subtree.output_objects.size, Some(1));
	assert!(
		parent
			.local_storage()
			.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS)
	);
	assert!(parent.local_availability().unwrap().subtree_command_objects);
	assert!(parent.local_availability().unwrap().subtree_output_objects);
}

#[test]
fn process_log_metadata_includes_the_finished_log() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let command = tg::command::Id::new(b"command");
	let parent_data = process_data(&command, Some(std::slice::from_ref(&child)));
	update_process(&mut graph, &parent, &parent_data);
	let mut child_data = process_data(&command, Some(&[]));
	child_data.stdout = tg::process::Stdio::Log;
	let log = tg::blob::Id::new(b"log");
	child_data.log = Some(tg::Referent::with_node(log.clone()));
	update_process(&mut graph, &child, &child_data);
	let node = graph.nodes()[&tg::Id::from(child.clone())].unwrap_process_ref();
	assert_eq!(node.metadata().unwrap().node.log_objects.count, None);
	assert!(
		!node
			.local_storage()
			.contains(tg::process::storage::Set::NODE_LOG_OBJECTS)
	);
	let node = graph.nodes()[&tg::Id::from(parent.clone())].unwrap_process_ref();
	assert_eq!(node.metadata().unwrap().subtree.log_objects.count, None);
	assert!(!node.local_availability().unwrap().subtree_log_objects);

	update_object(&mut graph, &log.clone().into(), &[]);
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	);
	graph.update_object_local_permissions(&log.into(), permissions);
	let node = graph.nodes()[&tg::Id::from(parent)].unwrap_process_ref();
	assert_eq!(node.metadata().unwrap().subtree.log_objects.count, Some(1));
	assert!(node.local_availability().unwrap().subtree_log_objects);
}

#[test]
fn object_control_updates_keep_storage_and_permissions_independent() {
	use tg::sync::service::{ObjectOutput, Output};
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let id = tg::object::Id::from(tg::file::Id::new(b"object"));
	let output = Output::Object(ObjectOutput {
		permissions: tg::authorization::permission::object::Set::SUBTREE,
		storage: tg::object::storage::Set::NODE,
		tokens: Vec::new(),
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	assert!(!graph.get_object_local_availability(&id).subtree);

	let output = Output::Object(ObjectOutput {
		permissions: tg::authorization::permission::object::Set::empty(),
		storage: tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
		tokens: Vec::new(),
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	assert!(graph.get_object_local_availability(&id).subtree);

	let output = Output::Object(ObjectOutput {
		permissions: tg::authorization::permission::object::Set::empty(),
		storage: tg::object::storage::Set::empty(),
		tokens: Vec::new(),
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	assert!(graph.get_object_local_availability(&id).subtree);
}

#[test]
fn process_control_updates_merge_individual_fields() {
	use tg::sync::service::{Output, ProcessOutput};
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let id = tg::process::Id::new();
	let output = Output::Process(ProcessOutput {
		permissions: tg::authorization::permission::process::Set::NODE_LOG_OBJECTS,
		storage: tg::process::storage::Set::NODE
			| tg::process::storage::Set::NODE_LOG_OBJECTS
			| tg::process::storage::Set::NODE_OUTPUT_OBJECTS,
		tokens: Vec::new(),
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	let availability = graph.get_process_local_availability(&id);
	assert!(availability.node_log_objects);
	assert!(!availability.node_output_objects);

	let output = Output::Process(ProcessOutput {
		permissions: tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS,
		storage: tg::process::storage::Set::NODE | tg::process::storage::Set::NODE_ERROR_OBJECTS,
		tokens: Vec::new(),
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	let availability = graph.get_process_local_availability(&id);
	assert!(availability.node_error_objects);
	assert!(availability.node_log_objects);
	assert!(!availability.node_output_objects);
	assert!(
		graph
			.get_process_local_storage(&id)
			.unwrap()
			.contains(tg::process::storage::Set::NODE_OUTPUT_OBJECTS)
	);
}

#[test]
fn control_responses_preserve_storage_and_permissions_on_the_wire() {
	use tg::sync::service::{ObjectOutput, Output, ProcessOutput};
	let outputs = [
		Output::Object(ObjectOutput {
			permissions: tg::authorization::permission::object::Set::empty(),
			storage: tg::object::storage::Set::empty(),
			tokens: Vec::new(),
		}),
		Output::Object(ObjectOutput {
			permissions: tg::authorization::permission::object::Set::SUBTREE,
			storage: tg::object::storage::Set::NODE,
			tokens: Vec::new(),
		}),
		Output::Process(ProcessOutput {
			permissions: tg::authorization::permission::process::Set::all(),
			storage: tg::process::storage::Set::NODE
				| tg::process::storage::Set::NODE_COMMAND_OBJECTS
				| tg::process::storage::Set::NODE_ERROR_OBJECTS
				| tg::process::storage::Set::SUBTREE_LOG_OBJECTS
				| tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS,
			tokens: Vec::new(),
		}),
	];
	for output in outputs {
		let json = serde_json::to_value(&output).unwrap();
		let decoded: Output = serde_json::from_value(json.clone()).unwrap();
		assert_eq!(serde_json::to_value(decoded).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&output).unwrap();
		let decoded: Output = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(serde_json::to_value(decoded).unwrap(), json);
	}
}

#[test]
fn control_requirements_are_independent_in_either_order() {
	use tg::sync::service::{ObjectOutput, Output, VerifyArg};
	for storage_first in [false, true] {
		let config = tg::sync::Arg::default();
		let mut graph = Graph::new(&config, false);
		let node: tg::Id = tg::blob::Id::new(b"independent").into();
		let permissions = tg::authorization::permission::object::Set::SUBTREE;
		let permission_request = VerifyArg {
			node: node.clone(),
			permissions: tg::authorization::permission::Set::Object(permissions),
			principal: None,
			root: None,
			root_permissions: None,
			storage: tg::storage::Set::Object(tg::object::storage::Set::empty()),
		};
		let stored_request = VerifyArg {
			storage: tg::storage::Set::Object(
				tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
			),
			..permission_request.clone()
		};
		let storage_only_request = VerifyArg {
			permissions: stored_request.permissions.empty_like(),
			..stored_request.clone()
		};
		assert!(
			graph
				.try_verify_node_local_service_output(&permission_request)
				.unwrap()
				.is_none()
		);
		for stored in [storage_first, !storage_first] {
			let output = Output::Object(ObjectOutput {
				permissions: if stored {
					tg::authorization::permission::object::Set::empty()
				} else {
					permissions
				},
				storage: if stored {
					tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE
				} else {
					tg::object::storage::Set::empty()
				},
				tokens: Vec::new(),
			});
			graph
				.update_node_local_service_output(&node, &output)
				.unwrap();
			if stored == storage_first {
				assert_eq!(
					graph
						.try_verify_node_local_service_output(&storage_only_request)
						.unwrap()
						.is_some(),
					stored
				);
				assert!(
					graph
						.try_verify_node_local_service_output(&stored_request)
						.unwrap()
						.is_none()
				);
				assert_eq!(
					graph
						.try_verify_node_local_service_output(&permission_request)
						.unwrap()
						.is_some(),
					!stored
				);
				assert_eq!(
					graph.nodes[&node]
						.unwrap_object_ref()
						.local_storage
						.contains(tg::object::storage::Set::NODE),
					stored
				);
			}
		}
		assert!(
			graph
				.try_verify_node_local_service_output(&stored_request)
				.unwrap()
				.is_some()
		);
		assert!(!graph.nodes[&node].unwrap_object_ref().marked);
		assert!(
			graph
				.try_verify_node_local_service_output(&storage_only_request)
				.unwrap()
				.is_some()
		);
	}
}

#[test]
fn process_data_and_permissions_do_not_prove_storage() {
	use tg::sync::service::VerifyArg;
	let config = tg::sync::Arg::default();
	let mut graph = Graph::new(&config, false);
	let id = tg::process::Id::new();
	let command = tg::command::Id::new(b"command");
	let data = process_data(&command, Some(&[]));
	let permissions = tg::authorization::permission::Set::Process(
		tg::authorization::permission::process::Set::all(),
	);
	let update = UpdateProcessLocalArg {
		data: Some(&data),
		id: &id,
		marked: None,
		metadata: None,
		permissions: Some(permissions),
		requested: None,
		storage: None,
	};
	graph.update_process_local(update);
	let request = VerifyArg {
		node: id.clone().into(),
		permissions,
		principal: None,
		root: None,
		root_permissions: None,
		storage: tg::storage::Set::Process(tg::process::storage::Set::empty()),
	};
	assert!(
		graph
			.try_verify_node_local_service_output(&request)
			.unwrap()
			.is_some()
	);
	assert!(
		graph
			.get_process_local_storage(&id)
			.is_some_and(tg::process::storage::Set::is_empty)
	);
	let request = VerifyArg {
		storage: tg::storage::Set::Process(tg::process::storage::Set::NODE),
		..request
	};
	assert!(
		graph
			.try_verify_node_local_service_output(&request)
			.unwrap()
			.is_none()
	);
	let update = UpdateProcessLocalArg {
		data: None,
		id: &id,
		marked: None,
		metadata: None,
		permissions: None,
		requested: None,
		storage: Some(tg::process::storage::Set::NODE),
	};
	graph.update_process_local(update);
	assert!(
		graph
			.try_verify_node_local_service_output(&request)
			.unwrap()
			.is_some()
	);
	let request = VerifyArg {
		storage: tg::storage::Set::Process(
			tg::process::storage::Set::NODE | tg::process::storage::Set::NODE_COMMAND_OBJECTS,
		),
		..request
	};
	assert!(
		graph
			.try_verify_node_local_service_output(&request)
			.unwrap()
			.is_none()
	);
}

#[test]
fn permissions_aggregate_without_storage() {
	use tg::sync::service::{ObjectOutput, Output, VerifyArg};
	let config = tg::sync::Arg::default();
	let mut graph = Graph::new(&config, false);
	let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
	let child = tg::blob::Id::new(b"child");
	let data = tg::object::Data::Blob(tg::blob::Data::Branch(tg::blob::data::Branch {
		children: vec![tg::blob::data::Child {
			blob: child.clone(),
			length: 1,
		}],
	}));
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		id: &parent,
		marked: None,
		metadata: None,
		permissions: Some(tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		)),
		put: None,
		requested: None,
		storage: None,
	};
	graph.update_object_local(update);
	let request = VerifyArg {
		node: parent.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		),
		principal: None,
		root: None,
		root_permissions: None,
		storage: tg::storage::Set::Object(tg::object::storage::Set::empty()),
	};
	assert!(
		graph
			.try_verify_node_local_service_output(&request)
			.unwrap()
			.is_none()
	);
	let output = Output::Object(ObjectOutput {
		permissions: tg::authorization::permission::object::Set::SUBTREE,
		storage: tg::object::storage::Set::empty(),
		tokens: Vec::new(),
	});
	graph
		.update_node_local_service_output(&child.into(), &output)
		.unwrap();
	assert!(
		graph
			.try_verify_node_local_service_output(&request)
			.unwrap()
			.is_some()
	);
	assert!(
		graph.nodes[&tg::Id::from(parent)]
			.unwrap_object_ref()
			.local_storage
			.is_empty()
	);
}

#[test]
fn process_command_permissions_aggregate_without_process_storage() {
	use tg::authorization::permission::{Set, object, process};
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let parent = tg::process::Id::new();
	let child = tg::process::Id::new();
	let command = tg::command::Id::new(b"command");
	let data = process_data(&command, Some(std::slice::from_ref(&child)));
	let update = UpdateProcessLocalArg {
		data: Some(&data),
		id: &parent,
		marked: None,
		metadata: None,
		permissions: Some(Set::Process(process::Set::NODE)),
		requested: None,
		storage: None,
	};
	graph.update_process_local(update);
	graph.update_object_local_permissions(&command.into(), Set::Object(object::Set::SUBTREE));
	let permissions = Set::Process(process::Set::SUBTREE_COMMAND_OBJECTS);
	assert!(
		!graph
			.process_local_permissions(&parent)
			.contains(permissions)
	);
	graph.update_process_local_permissions(&child, permissions);
	assert!(
		graph
			.process_local_permissions(&parent)
			.contains(permissions)
	);
	assert!(
		!graph
			.process_local_permissions(&child)
			.contains(Set::Process(process::Set::NODE))
	);
	assert!(
		!graph
			.process_local_permissions(&parent)
			.contains(Set::Process(process::Set::SUBTREE))
	);
	assert!(
		graph.nodes[&tg::Id::from(parent)]
			.unwrap_process_ref()
			.local_storage()
			.is_empty()
	);
}

#[test]
fn control_requests_preserve_storage_variants_on_the_wire() {
	use tg::sync::service::VerifyArg;
	let object: tg::Id = tg::blob::Id::new(b"object").into();
	let process: tg::Id = tg::process::Id::new().into();
	for (node, permissions, storage) in [
		(
			object,
			tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::NODE,
			),
			tg::storage::Set::Object(tg::object::storage::Set::NODE),
		),
		(
			process,
			tg::authorization::permission::Set::Process(
				tg::authorization::permission::process::Set::NODE,
			),
			tg::storage::Set::Process(tg::process::storage::Set::NODE),
		),
	] {
		for permissions in [permissions.empty_like(), permissions] {
			for storage in [storage.empty_like(), storage] {
				let request = VerifyArg {
					node: node.clone(),
					permissions,
					principal: None,
					root: None,
					root_permissions: None,
					storage,
				};
				request.validate().unwrap();
				let json = serde_json::to_value(&request).unwrap();
				let decoded: VerifyArg = serde_json::from_value(json.clone()).unwrap();
				assert_eq!(serde_json::to_value(decoded).unwrap(), json);
				let bytes = tangram_serialize::to_vec(&request).unwrap();
				let decoded: VerifyArg = tangram_serialize::from_slice(&bytes).unwrap();
				assert_eq!(serde_json::to_value(decoded).unwrap(), json);
			}
		}
	}
	let request = VerifyArg {
		node: tg::blob::Id::new(b"mismatched").into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		),
		principal: None,
		root: None,
		root_permissions: None,
		storage: tg::storage::Set::Process(tg::process::storage::Set::NODE),
	};
	assert!(request.validate().is_err());
}

fn permutations<const N: usize>(values: [usize; N]) -> Vec<[usize; N]> {
	fn visit<const N: usize>(values: &mut [usize; N], index: usize, output: &mut Vec<[usize; N]>) {
		if index == N {
			output.push(*values);
			return;
		}
		for next in index..N {
			values.swap(index, next);
			visit(values, index + 1, output);
			values.swap(index, next);
		}
	}
	let mut values = values;
	let mut output = Vec::new();
	visit(&mut values, 0, &mut output);
	output
}

fn assert_object_reference(graph: &Graph, root: &tg::object::Id, granted: bool) {
	// Walk the known edges to determine the inherited permissions.
	let mut reachable = std::collections::BTreeSet::new();
	let mut pending = vec![graph.nodes().get_key(&tg::Id::from(root.clone())).unwrap()];
	while let Some(key) = pending.pop() {
		if reachable.insert(key) {
			pending.extend(
				graph
					.nodes()
					.get_by_key(key)
					.unwrap()
					.1
					.children()
					.into_iter()
					.flatten(),
			);
		}
	}

	// Compare the stored facts with independent subtree walks.
	for (key, id, node) in graph.nodes().iter() {
		let node = node.unwrap_object_ref();
		let (metadata, stored) = reference_object(graph, key);
		assert_eq!(
			node.metadata()
				.map_or_default(|metadata| metadata.subtree.clone()),
			metadata
		);
		assert_eq!(
			node.local_storage()
				.contains(tg::object::storage::Set::SUBTREE),
			stored
		);
		assert_eq!(
			node.local_availability()
				.is_some_and(|availability| availability.subtree),
			stored
		);
		let permissions = graph.object_local_permissions(&id.clone().try_into().unwrap());
		assert_eq!(
			!permissions.is_empty(),
			node.marked() || granted && reachable.contains(&key)
		);
		assert_eq!(
			permissions.contains(tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::SUBTREE,
			)),
			stored || granted && reachable.contains(&key)
		);
	}
}

// Recompute from the input node metadata and topology, without consulting any derived fields or counters.
fn reference_object(graph: &Graph, key: super::NodeKey) -> (tg::object::metadata::Subtree, bool) {
	let node = graph.nodes().get_by_key(key).unwrap().1.unwrap_object_ref();
	let Some(children) = node.children() else {
		return (tg::object::metadata::Subtree::default(), false);
	};
	let mut metadata = tg::object::metadata::Subtree {
		count: Some(1),
		depth: Some(1),
		size: node.metadata().map(|metadata| metadata.node.size),
		solvable: node.metadata().map(|metadata| metadata.node.solvable),
		solved: node.metadata().map(|metadata| metadata.node.solved),
	};
	let mut stored = true;
	for child in children {
		let (child, child_stored) = reference_object(graph, *child);
		metadata.count = metadata.count.zip(child.count).map(|(a, b)| a + b);
		metadata.depth = metadata.depth.zip(child.depth).map(|(a, b)| a.max(b + 1));
		metadata.size = metadata.size.zip(child.size).map(|(a, b)| a + b);
		metadata.solvable = metadata.solvable.zip(child.solvable).map(|(a, b)| a || b);
		metadata.solved = metadata.solved.zip(child.solved).map(|(a, b)| a && b);
		stored &= child_stored;
	}

	(metadata, stored)
}

fn reference_process(
	graph: &Graph,
	node: &ProcessNode,
) -> (Option<tg::process::Metadata>, tg::process::storage::Set) {
	let Some(objects) = node.objects() else {
		return (None, tg::process::storage::Set::empty());
	};
	let mut metadata = tg::process::Metadata::default();
	let mut storage = tg::process::storage::Set::NODE;

	// Recompute the child process subtrees.
	let children = node.children().map(|children| {
		children
			.iter()
			.map(|key| {
				reference_process(
					graph,
					graph
						.nodes()
						.get_by_key(*key)
						.unwrap()
						.1
						.unwrap_process_ref(),
				)
			})
			.collect::<Vec<_>>()
	});
	if let Some(children) = &children {
		metadata.subtree.count = children.iter().try_fold(1, |count, (metadata, _)| {
			Some(count + metadata.as_ref()?.subtree.count?)
		});
		// Preserve the existing sync depth convention.
		metadata.subtree.depth = Some(1);
		if children
			.iter()
			.all(|(_, storage)| storage.contains(tg::process::storage::Set::SUBTREE))
		{
			storage.insert(tg::process::storage::Set::SUBTREE);
		}
	}

	// Aggregate the direct objects and child subtrees for each aspect.
	for kind in [
		tangram_index::process::object::Kind::Command,
		tangram_index::process::object::Kind::Error,
		tangram_index::process::object::Kind::Log,
		tangram_index::process::object::Kind::Output,
	] {
		let mut direct = tg::object::metadata::Subtree {
			count: Some(0),
			depth: Some(0),
			size: Some(0),
			solvable: None,
			solved: None,
		};
		let mut direct_stored = true;
		for (index, _) in objects
			.iter()
			.filter(|(_, object_kind)| *object_kind == kind)
		{
			let (object, stored) = reference_object(graph, *index);
			add_reference_metadata(&mut direct, &object);
			direct_stored &= stored;
		}
		let mut subtree = direct.clone();
		let mut subtree_stored = direct_stored;
		if let Some(children) = &children {
			for (child_metadata, child_storage) in children {
				let child_metadata = child_metadata.clone().unwrap_or_default();
				let (child, stored) = match kind {
					tangram_index::process::object::Kind::Command => (
						&child_metadata.subtree.command_objects,
						child_storage.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS),
					),
					tangram_index::process::object::Kind::Error => (
						&child_metadata.subtree.error_objects,
						child_storage.contains(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS),
					),
					tangram_index::process::object::Kind::Log => (
						&child_metadata.subtree.log_objects,
						child_storage.contains(tg::process::storage::Set::SUBTREE_LOG_OBJECTS),
					),
					tangram_index::process::object::Kind::Output => (
						&child_metadata.subtree.output_objects,
						child_storage.contains(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS),
					),
				};
				add_reference_metadata(&mut subtree, child);
				subtree_stored &= stored;
			}
		} else {
			subtree = tg::object::metadata::Subtree::default();
			subtree_stored = false;
		}
		let (node_metadata, subtree_metadata, node_storage, subtree_storage) = match kind {
			tangram_index::process::object::Kind::Command => (
				&mut metadata.node.command_objects,
				&mut metadata.subtree.command_objects,
				tg::process::storage::Set::NODE_COMMAND_OBJECTS,
				tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS,
			),
			tangram_index::process::object::Kind::Error => (
				&mut metadata.node.error_objects,
				&mut metadata.subtree.error_objects,
				tg::process::storage::Set::NODE_ERROR_OBJECTS,
				tg::process::storage::Set::SUBTREE_ERROR_OBJECTS,
			),
			tangram_index::process::object::Kind::Log => (
				&mut metadata.node.log_objects,
				&mut metadata.subtree.log_objects,
				tg::process::storage::Set::NODE_LOG_OBJECTS,
				tg::process::storage::Set::SUBTREE_LOG_OBJECTS,
			),
			tangram_index::process::object::Kind::Output => (
				&mut metadata.node.output_objects,
				&mut metadata.subtree.output_objects,
				tg::process::storage::Set::NODE_OUTPUT_OBJECTS,
				tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS,
			),
		};
		*node_metadata = direct;
		*subtree_metadata = subtree;
		if direct_stored {
			storage.insert(node_storage);
		}
		if subtree_stored {
			storage.insert(subtree_storage);
		}
	}

	(Some(metadata), storage)
}

fn add_reference_metadata(
	total: &mut tg::object::metadata::Subtree,
	metadata: &tg::object::metadata::Subtree,
) {
	total.count = total.count.zip(metadata.count).map(|(a, b)| a + b);
	total.depth = total.depth.zip(metadata.depth).map(|(a, b)| a.max(b));
	total.size = total.size.zip(metadata.size).map(|(a, b)| a + b);
}

fn update_object(graph: &mut Graph, id: &tg::object::Id, children: &[tg::object::Id]) {
	let children = children
		.iter()
		.map(|id| tg::blob::data::Child {
			blob: id.clone().try_into().unwrap(),
			length: 1,
		})
		.collect();
	let data = tg::object::Data::Blob(tg::blob::Data::Branch(tg::blob::data::Branch { children }));
	update_object_data(graph, id, &data);
}

fn update_object_data(graph: &mut Graph, id: &tg::object::Id, data: &tg::object::Data) {
	let metadata = tg::object::Metadata {
		node: tg::object::metadata::Node {
			size: 1,
			solvable: false,
			solved: true,
		},
		subtree: tg::object::metadata::Subtree::default(),
	};
	let update = UpdateObjectLocalArg {
		data: Some(data),
		id,
		marked: Some(true),
		metadata: Some(metadata),
		permissions: None,
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::NODE),
	};
	graph.update_object_local(update);
}

fn process_data(
	command: &tg::command::Id,
	children: Option<&[tg::process::Id]>,
) -> tg::process::Data {
	let children = children.map(|children| {
		children
			.iter()
			.map(|child| serde_json::json!({"process": child.to_string()}))
			.collect::<Vec<_>>()
	});
	serde_json::from_value(serde_json::json!({
		"children": children,
		"command": {"node": command.to_string()},
		"created_at": 0,
		"host": "test",
		"sandbox": tg::sandbox::Id::new().to_string(),
		"status": "finished"
	}))
	.unwrap()
}

fn update_process(graph: &mut Graph, id: &tg::process::Id, data: &tg::process::Data) {
	let update = UpdateProcessLocalArg {
		data: Some(data),
		id,
		marked: Some(true),
		metadata: None,
		permissions: Some(tg::authorization::permission::Set::Process(
			tg::authorization::permission::process::Set::NODE,
		)),
		requested: None,
		storage: Some(tg::process::storage::Set::NODE),
	};
	graph.update_process_local(update);
}

#[test]
fn stored_process_data_does_not_grant_permissions() {
	let config = tg::sync::Arg {
		process_error_objects: true,
		process_output_objects: true,
		..Default::default()
	};
	let mut graph = Graph::new(&config, false);
	let id = tg::process::Id::new();
	graph.insert_local_root(id.clone().into());
	let command = tg::command::Id::new(b"command");
	let data = process_data(&command, Some(&[]));
	let update = UpdateProcessLocalArg {
		data: Some(&data),
		id: &id,
		marked: Some(true),
		metadata: None,
		permissions: None,
		requested: None,
		storage: Some(tg::process::storage::Set::NODE),
	};
	graph.update_process_local(update);
	assert!(graph.end_local());
	assert!(graph.process_local_permissions(&id).is_empty());
	assert!(!graph.get_process_local_availability(&id).subtree);
}

#[test]
fn checkout_files_of_a_graph_leaf_point_into_its_root_graph() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, true);
	let (branch_id, branch, leaf_id, leaf) = graph_branch_and_leaf();

	// Update the branch before its leaf.
	graph.update_checkout_object(&branch_id, &branch).unwrap();
	graph.update_checkout_object(&leaf_id, &leaf).unwrap();

	// The leaf's second file is the root graph's node at index three.
	let pointer = tg::graph::data::Pointer {
		graph: branch_id.clone().try_into().unwrap(),
		index: 3,
		kind: tg::artifact::Kind::File,
	};
	let expected = tg::file::Id::new(&tg::file::Data::Pointer(pointer).serialize().unwrap());
	let ids = graph
		.checkout_files()
		.values()
		.flatten()
		.map(|file| file.id.clone())
		.collect::<Vec<_>>();
	assert!(ids.contains(&expected));
}

#[test]
fn a_graph_leaf_received_before_its_branch_is_an_error() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, true);
	let (branch_id, branch, leaf_id, leaf) = graph_branch_and_leaf();

	// Update the leaf before its branch.
	graph.update_checkout_object(&leaf_id, &leaf).unwrap();
	let error = graph
		.update_checkout_object(&branch_id, &branch)
		.unwrap_err();
	assert_eq!(
		error.to_string(),
		"received a child of a graph branch before the branch"
	);
}

#[test]
fn high_priority_bumps_requested_unsent_object() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let id = tg::object::Id::from(tg::blob::Id::new(b"blob"));

	let (first, _) = graph.update_object_remote(true, &id, None, None, None);
	assert!(first.send);

	// A normal duplicate does not re-send.
	let (normal, _) = graph.update_object_remote(false, &id, None, None, None);
	assert!(!normal.send);

	// A high-priority request bumps the already-queued unsent node.
	let (bumped, _) = graph.update_object_remote_with_priority(
		false,
		false,
		&id,
		None,
		None,
		None,
		tg::sync::Priority::High,
	);
	assert!(bumped.send);

	// Once sent, even a high-priority request does not re-send.
	graph.update_object_remote_sent(&id);
	let (after_sent, _) = graph.update_object_remote_with_priority(
		false,
		false,
		&id,
		None,
		None,
		None,
		tg::sync::Priority::High,
	);
	assert!(!after_sent.send);
}

#[test]
fn verify_node_local_service_output_respects_root_subtree_scope() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let root_a = tg::object::Id::from(tg::blob::Id::new(b"root-a"));
	let child_a = tg::object::Id::from(tg::blob::Id::new(b"child-a"));
	let root_b = tg::object::Id::from(tg::blob::Id::new(b"root-b"));
	let child_b = tg::object::Id::from(tg::blob::Id::new(b"child-b"));
	update_object(&mut graph, &root_a, std::slice::from_ref(&child_a));
	update_object(&mut graph, &child_a, &[]);
	update_object(&mut graph, &root_b, std::slice::from_ref(&child_b));
	update_object(&mut graph, &child_b, &[]);
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	);
	graph.update_object_local_permissions(&root_a, permissions);
	graph.update_object_local_permissions(&root_b, permissions);

	assert!(graph.is_descendant(
		&root_a.clone().into(),
		&root_a.clone().into(),
		Some(permissions)
	));
	assert!(graph.is_descendant(
		&root_a.clone().into(),
		&child_a.clone().into(),
		Some(permissions)
	));
	assert!(!graph.is_descendant(
		&root_a.clone().into(),
		&root_b.clone().into(),
		Some(permissions)
	));
	assert!(!graph.is_descendant(
		&root_a.clone().into(),
		&child_b.clone().into(),
		Some(permissions)
	));
	let node_only = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::NODE,
	);
	assert!(!graph.is_descendant(
		&root_a.clone().into(),
		&child_a.clone().into(),
		Some(node_only)
	));

	let verify_child_a_under_a = tg::sync::service::VerifyArg {
		node: child_a.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		),
		principal: None,
		root: Some(root_a.clone().into()),
		root_permissions: Some(permissions),
		storage: tg::storage::Set::Object(tg::object::storage::Set::NODE),
	};
	assert!(
		graph
			.try_verify_node_local_service_output(&verify_child_a_under_a)
			.unwrap()
			.is_some()
	);

	let verify_child_a_under_a_node_only = tg::sync::service::VerifyArg {
		node: child_a.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		),
		principal: None,
		root: Some(root_a.clone().into()),
		root_permissions: Some(node_only),
		storage: tg::storage::Set::Object(tg::object::storage::Set::NODE),
	};
	assert!(
		graph
			.try_verify_node_local_service_output(&verify_child_a_under_a_node_only)
			.unwrap()
			.is_none()
	);

	let verify_child_b_under_a = tg::sync::service::VerifyArg {
		node: child_b.into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		),
		principal: None,
		root: Some(root_a.into()),
		root_permissions: Some(permissions),
		storage: tg::storage::Set::Object(tg::object::storage::Set::NODE),
	};
	assert!(
		graph
			.try_verify_node_local_service_output(&verify_child_b_under_a)
			.unwrap()
			.is_none()
	);
}

#[test]
fn multi_principal_marked_and_unmarked_isolation() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let process_a = tg::process::Id::new();
	let process_b = tg::process::Id::new();
	let subject_a = tg::authorization::Subject::Process(process_a);
	let subject_b = tg::authorization::Subject::Process(process_b);

	// Subtree 1: fully transferred for process_a -> available for process_a, NOT for process_b until process_b proves it.
	let transferred_root = tg::object::Id::from(tg::blob::Id::new(b"transferred-root"));
	let transferred_child = tg::object::Id::from(tg::blob::Id::new(b"transferred-child"));
	update_object(
		&mut graph,
		&transferred_root,
		std::slice::from_ref(&transferred_child),
	);
	update_object(&mut graph, &transferred_child, &[]);
	graph.update_object_subject_permissions(
		&transferred_root,
		&subject_a,
		tg::authorization::permission::object::Set::NODE,
	);
	graph.update_object_subject_permissions(
		&transferred_child,
		&subject_a,
		tg::authorization::permission::object::Set::NODE,
	);
	let subtree = tg::object::Availability { subtree: true };
	assert!(graph.is_object_available_for_subject(&transferred_root, Some(&subject_a), &subtree));
	assert!(!graph.is_object_available_for_subject(&transferred_root, Some(&subject_b), &subtree));

	// Subtree 2: skipped via index hit for process_a (marked = false) -> NOT available for process_b.
	let indexed_root = tg::object::Id::from(tg::blob::Id::new(b"indexed-root"));
	let indexed_child = tg::object::Id::from(tg::blob::Id::new(b"indexed-child"));
	update_object(
		&mut graph,
		&indexed_root,
		std::slice::from_ref(&indexed_child),
	);
	let update = UpdateObjectLocalArg {
		data: None,
		id: &indexed_child,
		marked: Some(false),
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE),
	};
	graph.update_object_local(update);
	graph.update_object_subject_permissions(
		&indexed_root,
		&subject_a,
		tg::authorization::permission::object::Set::NODE,
	);
	graph.update_object_subject_permissions(
		&indexed_child,
		&subject_a,
		tg::authorization::permission::object::Set::SUBTREE,
	);
	assert!(graph.is_object_available_for_subject(&indexed_root, Some(&subject_a), &subtree));
	assert!(!graph.is_object_available_for_subject(&indexed_root, Some(&subject_b), &subtree));

	// Once process_b also proves indexed_root and indexed_child, indexed_root becomes available for process_b.
	graph.update_object_subject_permissions(
		&indexed_root,
		&subject_b,
		tg::authorization::permission::object::Set::NODE,
	);
	graph.update_object_subject_permissions(
		&indexed_child,
		&subject_b,
		tg::authorization::permission::object::Set::SUBTREE,
	);
	assert!(graph.is_object_available_for_subject(&indexed_root, Some(&subject_b), &subtree));
}

#[test]
fn roots_linger_and_gc_in_place() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let process_0 = tg::process::Id::new();
	let process_1 = tg::process::Id::new();
	let root_0 = tg::object::Id::from(tg::blob::Id::new(b"root-0"));
	let shared = tg::object::Id::from(tg::blob::Id::new(b"shared"));
	let root_1 = tg::object::Id::from(tg::blob::Id::new(b"root-1"));

	let subject_0 = tg::authorization::Subject::Process(process_0.clone());
	let subject_1 = tg::authorization::Subject::Process(process_1.clone());

	let root_entry_0 = super::Root {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		flushing: false,
		id: root_0.clone().into(),
		principal: tg::Principal::Process(process_0.clone()),
		public: false,
		sequence: 0,
	};
	graph.insert_root(root_entry_0);
	update_object(&mut graph, &root_0, std::slice::from_ref(&shared));
	update_object(&mut graph, &shared, &[]);
	graph.update_object_subject_permissions(
		&root_0,
		&subject_0,
		tg::authorization::permission::object::Set::NODE,
	);
	graph.update_object_subject_permissions(
		&shared,
		&subject_0,
		tg::authorization::permission::object::Set::NODE,
	);

	let complete = graph.take_complete_roots();
	assert_eq!(complete.len(), 1);
	assert_eq!(complete[0].sequence, 0);
	assert!(graph.take_complete_roots().is_empty());

	// Mark root 0 as indexed at t0; its nodes linger while within ttl and capacity.
	let t0 = std::time::Instant::now();
	graph.mark_root_indexed(0, t0);
	assert_eq!(graph.gc(t0, std::time::Duration::from_secs(60), 10), 0);
	assert!(graph.contains_node(&root_0.clone().into()));
	assert!(graph.contains_node(&shared.clone().into()));

	// Verify that a lingering node still answers sync.service verification for process_0, and rejects process_1.
	let verify_0 = tg::sync::service::VerifyArg {
		node: shared.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		),
		principal: Some(tg::Principal::Process(process_0.clone())),
		root: Some(root_0.clone().into()),
		root_permissions: Some(tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		)),
		storage: tg::storage::Set::Object(tg::object::storage::Set::SUBTREE),
	};
	assert!(
		graph
			.try_verify_node_local_service_output_for_principal(&verify_0)
			.unwrap()
			.is_some()
	);
	let verify_1 = tg::sync::service::VerifyArg {
		node: shared.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		),
		principal: Some(tg::Principal::Process(process_1.clone())),
		root: Some(root_0.clone().into()),
		root_permissions: Some(tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		)),
		storage: tg::storage::Set::Object(tg::object::storage::Set::SUBTREE),
	};
	assert!(
		graph
			.try_verify_node_local_service_output_for_principal(&verify_1)
			.unwrap()
			.is_none()
	);
	let verify_1_storage_only = tg::sync::service::VerifyArg {
		node: shared.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::empty(),
		),
		principal: Some(tg::Principal::Process(process_1.clone())),
		root: None,
		root_permissions: None,
		storage: tg::storage::Set::Object(tg::object::storage::Set::NODE),
	};
	assert!(
		graph
			.try_verify_node_local_service_output_for_principal(&verify_1_storage_only)
			.unwrap()
			.is_none()
	);
	assert!(graph.node_local_received_for_principal(
		&shared.clone().into(),
		Some(&tg::Principal::Process(process_0))
	));
	assert!(!graph.node_local_received_for_principal(
		&shared.clone().into(),
		Some(&tg::Principal::Process(process_1.clone()))
	));

	// Pin shared with a new unindexed root_1; GC past ttl evicts root_0 while keeping root_1 and shared.
	let root_entry_1 = super::Root {
		availability: tg::Availability::Object(tg::object::Availability { subtree: true }),
		flushing: false,
		id: root_1.clone().into(),
		principal: tg::Principal::Process(process_1),
		public: false,
		sequence: 1,
	};
	graph.insert_root(root_entry_1);
	update_object(&mut graph, &root_1, std::slice::from_ref(&shared));
	graph.update_object_subject_permissions(
		&root_1,
		&subject_1,
		tg::authorization::permission::object::Set::NODE,
	);
	graph.update_object_subject_permissions(
		&shared,
		&subject_1,
		tg::authorization::permission::object::Set::NODE,
	);
	let t1 = t0 + std::time::Duration::from_secs(120);
	assert_eq!(graph.gc(t1, std::time::Duration::from_secs(60), 10), 1);
	assert!(!graph.contains_node(&root_0.clone().into()));
	assert!(graph.contains_node(&root_1.clone().into()));
	assert!(graph.contains_node(&shared.clone().into()));

	// After marking root_1 as indexed and advancing past ttl, both remaining nodes are collected in-place.
	graph.mark_root_indexed(1, t1);
	let t2 = t1 + std::time::Duration::from_secs(120);
	assert_eq!(graph.gc(t2, std::time::Duration::from_secs(60), 10), 2);
	assert!(graph.nodes().is_empty());
}

#[test]
fn object_root_node_only_availability_completes_without_children() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process.clone());
	let parent = tg::object::Id::from(tg::blob::Id::new(b"node-only-parent"));
	let missing_child = tg::object::Id::from(tg::blob::Id::new(b"node-only-missing-child"));

	let root = super::Root {
		availability: tg::Availability::Object(tg::object::Availability { subtree: false }),
		flushing: false,
		id: parent.clone().into(),
		principal: tg::Principal::Process(process),
		public: false,
		sequence: 0,
	};
	graph.insert_root(root);

	update_object(&mut graph, &parent, std::slice::from_ref(&missing_child));
	graph.update_object_subject_permissions(
		&parent,
		&subject,
		tg::authorization::permission::object::Set::NODE,
	);

	// Subtree availability is still false, while node-only availability is complete.
	assert!(!graph.is_object_available_for_subject(
		&parent,
		Some(&subject),
		&tg::object::Availability { subtree: true },
	));
	let complete = graph.take_complete_roots();
	assert_eq!(complete.len(), 1);
	assert_eq!(complete[0].sequence, 0);
}

#[test]
fn process_roots_respect_availability_per_subject_and_gc() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let principal_a_id = tg::process::Id::new();
	let principal_b_id = tg::process::Id::new();
	let subject_a = tg::authorization::Subject::Process(principal_a_id.clone());
	let subject_b = tg::authorization::Subject::Process(principal_b_id.clone());

	let parent_id = tg::process::Id::new();
	let child_id = tg::process::Id::new();
	let command_id = tg::command::Id::new(b"process-root-command");
	let output_id = tg::object::Id::from(tg::blob::Id::new(b"process-root-output"));

	let mut child_data = process_data(&command_id, Some(&[]));
	child_data.output = Some(tg::Referent::with_node(tg::value::Data::Object(
		tg::Referent::with_node(output_id.clone()),
	)));
	let parent_data = process_data(&command_id, Some(std::slice::from_ref(&child_id)));

	// Register a process root requiring subtree + subtree_output_objects for principal_a.
	let root_a = super::Root {
		availability: tg::Availability::Process(tg::process::Availability {
			subtree: true,
			subtree_output_objects: true,
			..Default::default()
		}),
		flushing: false,
		id: parent_id.clone().into(),
		principal: tg::Principal::Process(principal_a_id.clone()),
		public: false,
		sequence: 0,
	};
	graph.insert_root(root_a);

	// Register a second root for principal_b on the same process; it must stay isolated.
	let root_b = super::Root {
		availability: tg::Availability::Process(tg::process::Availability {
			subtree: true,
			subtree_output_objects: true,
			..Default::default()
		}),
		flushing: false,
		id: parent_id.clone().into(),
		principal: tg::Principal::Process(principal_b_id.clone()),
		public: false,
		sequence: 1,
	};
	graph.insert_root(root_b);

	// Store parent and child processes and grant subject_a NODE on both, without output_id yet.
	graph.update_process_local(UpdateProcessLocalArg {
		data: Some(&parent_data),
		id: &parent_id,
		marked: Some(true),
		metadata: None,
		permissions: None,
		requested: None,
		storage: Some(tg::process::storage::Set::NODE),
	});
	graph.update_process_local(UpdateProcessLocalArg {
		data: Some(&child_data),
		id: &child_id,
		marked: Some(true),
		metadata: None,
		permissions: None,
		requested: None,
		storage: Some(tg::process::storage::Set::NODE),
	});
	graph.update_process_subject_permissions(
		&parent_id,
		&subject_a,
		tg::authorization::permission::process::Set::NODE,
	);
	graph.update_process_subject_permissions(
		&child_id,
		&subject_a,
		tg::authorization::permission::process::Set::NODE,
	);

	// Subtree without output objects is not yet complete for root_a.
	assert!(graph.take_complete_roots().is_empty());

	// Failing a missing output object for principal_b fails root_b without touching root_a.
	let failed = graph.fail_roots_depending_on(
		&output_id.clone().into(),
		Some(&tg::Principal::Process(principal_b_id.clone())),
	);
	assert_eq!(failed.len(), 1);
	assert_eq!(failed[0].sequence, 1);

	// Store output_id and prove it for subject_a -> root_a becomes complete!
	update_object(&mut graph, &output_id, &[]);
	graph.update_object_subject_permissions(
		&output_id,
		&subject_a,
		tg::authorization::permission::object::Set::NODE,
	);
	let complete = graph.take_complete_roots();
	assert_eq!(complete.len(), 1);
	assert_eq!(complete[0].sequence, 0);

	// Verify sync.service verification answers for principal_a and rejects principal_b.
	let verify_a = tg::sync::service::VerifyArg {
		node: output_id.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		),
		principal: Some(tg::Principal::Process(principal_a_id)),
		root: Some(parent_id.clone().into()),
		root_permissions: Some(tg::authorization::permission::Set::Process(
			tg::authorization::permission::process::Set::SUBTREE_OUTPUT_OBJECTS,
		)),
		storage: tg::storage::Set::Object(tg::object::storage::Set::SUBTREE),
	};
	assert!(
		graph
			.try_verify_node_local_service_output_for_principal(&verify_a)
			.unwrap()
			.is_some()
	);
	let verify_b = tg::sync::service::VerifyArg {
		principal: Some(tg::Principal::Process(principal_b_id)),
		..verify_a
	};
	assert!(
		graph
			.try_verify_node_local_service_output_for_principal(&verify_b)
			.unwrap()
			.is_none()
	);
	let _ = subject_b;

	// Mark root_a as indexed and verify GC collects process + child process + objects in-place after ttl.
	let t0 = std::time::Instant::now();
	graph.mark_root_indexed(0, t0);
	assert_eq!(graph.gc(t0, std::time::Duration::from_secs(60), 10), 0);
	let t1 = t0 + std::time::Duration::from_secs(120);
	assert!(graph.gc(t1, std::time::Duration::from_secs(60), 10) >= 3);
	assert!(!graph.contains_node(&parent_id.into()));
	assert!(!graph.contains_node(&child_id.into()));
	assert!(!graph.contains_node(&output_id.into()));
}

#[test]
fn received_stored_and_object_stored_subtree() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let process = tg::process::Id::new();
	let subject = tg::authorization::Subject::Process(process);
	let parent = tg::object::Id::from(tg::directory::Id::new(b"received-parent"));
	let marked_child = tg::file::Id::new(b"received-marked-child");
	let indexed_child = tg::file::Id::new(b"received-indexed-child");
	let parent_id = tg::Id::from(parent.clone());

	// Receiving bytes sets `received` and records children without marking the node stored or available.
	let entries = std::collections::BTreeMap::from([
		(
			"0".to_owned(),
			tg::graph::data::Edge::Object(tg::artifact::Id::from(marked_child.clone())),
		),
		(
			"1".to_owned(),
			tg::graph::data::Edge::Object(tg::artifact::Id::from(indexed_child.clone())),
		),
	]);
	let parent_data = tg::object::Data::Directory(tg::directory::Data::Node(
		tg::graph::data::Directory::Leaf(tg::graph::data::DirectoryLeaf { entries }),
	));
	let mut expected_children = std::collections::BTreeSet::new();
	parent_data.children(&mut expected_children);
	let expected_children = expected_children.into_iter().collect::<Vec<_>>();
	let arg = UpdateObjectLocalArg {
		data: Some(&parent_data),
		id: &parent,
		marked: None,
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: None,
	};
	graph.update_object_local(arg);
	graph.mark_node_received(&parent_id);
	assert!(graph.node_received(&parent_id));
	assert!(!graph.node_stored(&parent_id));
	assert!(!graph.object_stored_subtree(&parent));
	assert_eq!(
		graph.object_children(&parent),
		Some(expected_children.clone())
	);
	graph.update_object_subject_permissions(
		&parent,
		&subject,
		tg::authorization::permission::object::Set::NODE,
	);
	assert!(!graph.is_object_available_for_subject(
		&parent,
		Some(&subject),
		&tg::object::Availability { subtree: false },
	));

	// Once the parent is stored and its children are stored (one marked, one indexed), `object_stored_subtree` is true.
	let arg = UpdateObjectLocalArg {
		data: None,
		id: &parent,
		marked: Some(true),
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::NODE),
	};
	graph.update_object_local(arg);
	assert!(graph.node_stored(&parent_id));
	assert!(!graph.object_stored_subtree(&parent));

	update_object(&mut graph, &expected_children[0], &[]);
	let indexed_update = UpdateObjectLocalArg {
		data: None,
		id: &expected_children[1],
		marked: Some(false),
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE),
	};
	graph.update_object_local(indexed_update);
	assert!(graph.object_stored_subtree(&parent));
}

// Create a branch whose second child is a leaf of two files, which are the root graph's nodes at indices two and three.
fn graph_branch_and_leaf() -> (
	tg::object::Id,
	tg::object::Data,
	tg::object::Id,
	tg::object::Data,
) {
	let files = Vec::from_fn(2, |index| {
		tg::graph::data::Node::File(tg::graph::data::File {
			contents: Some(tg::blob::Id::new(format!("{index}").as_bytes())),
			dependencies: std::collections::BTreeMap::new(),
			executable: false,
			module: None,
		})
	});
	let leaf = tg::object::Data::Graph(tg::graph::Data::Leaf(tg::graph::data::Leaf {
		nodes: files,
	}));
	let leaf_id = tg::object::Id::new(tg::object::Kind::Graph, &leaf.serialize().unwrap());
	let branch = tg::object::Data::Graph(tg::graph::Data::Branch(tg::graph::data::Branch {
		children: vec![
			tg::graph::data::Child {
				count: 2,
				graph: tg::graph::Id::new(b"first"),
			},
			tg::graph::data::Child {
				count: 2,
				graph: leaf_id.clone().try_into().unwrap(),
			},
		],
	}));
	let branch_id = tg::object::Id::new(tg::object::Kind::Graph, &branch.serialize().unwrap());
	(branch_id, branch, leaf_id, leaf)
}
