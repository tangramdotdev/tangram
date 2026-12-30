use {
	super::{Graph, ProcessNode, UpdateObjectLocalArg, UpdateProcessLocalArg},
	tangram_client::prelude::*,
};

#[test]
fn inline_command_objects_are_distinct_process_children() {
	for count in [0, 2] {
		let id = tg::process::Id::new();
		let command_id = tg::command::Id::new(b"unused");
		let mut data = process_data(&id, &command_id);
		let objects = (0..count)
			.map(|index| tg::object::Id::from(tg::blob::Id::new(&[index])))
			.collect::<Vec<_>>();
		let args = objects
			.iter()
			.cycle()
			.take(usize::from(count) * 2)
			.map(|id| tg::command::data::Value::Value(tg::value::Data::Object(id.clone())))
			.collect();
		let executable = tg::command::data::Executable {
			artifact: None,
			path: Some("true".into()),
		};
		let command = tg::command::Data {
			args,
			cwd: None,
			env: std::collections::BTreeMap::default(),
			executable,
			host: "test".to_owned(),
			stdin: None,
			user: None,
		};
		let command_id = command.id().unwrap();
		data.command = tg::Either::Left(Box::new(command));
		let arg = tg::sync::Arg::default();
		let mut graph = Graph::new(&arg, false);
		update_process(&mut graph, &id, &data, Some(&[]));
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
fn only_a_missing_object_can_be_retried() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let id = tg::object::Id::from(tg::blob::Id::new(b"output"));
	let path = vec![tg::process::Id::new().into()];
	let request = tg::node::Arg::new(id.clone(), path.clone());
	graph.insert_remote_root(id.clone().into());
	graph.update_object_remote_inner(true, true, &id, None, None, None);
	assert!(graph.retry_object(request.clone()).is_err());

	// Reopen the original eager subtree request with a new path.
	graph.update_object_remote_missing(&id);
	assert_eq!(graph.retry_object(request.clone()).unwrap(), (true, true));
	assert_eq!(graph.ancestors(&id.clone().into()), path);
	let (action, _) = graph.update_object_remote_inner(true, true, &id, None, None, None);
	assert!(action.send && action.descendants);
	graph.update_object_remote_sent(&id);
	assert!(graph.retry_object(request).is_err());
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
		deser_value::from_value(&deser_value::value!({"executable": {}, "host": "test"})).unwrap(),
	);
	let error_data = tg::object::Data::Error(tg::error::Data::default());
	let mut parent_data = process_data(&parent, &command);
	parent_data.error = Some(tg::Either::Right(error.clone()));
	parent_data.log = Some(log.clone());
	parent_data.output = Some(tg::value::Data::Object(output.clone().into()));
	let child_data = parent_data.clone();

	let child_data = tg::process::Data {
		id: child.clone(),
		..child_data
	};

	// Compare the intermediate states for every data arrival order.
	for order in permutations([0, 1, 2, 3, 4, 5]) {
		let arg = tg::sync::Arg::default();
		let mut graph = Graph::new(&arg, false);
		for event in order {
			match event {
				0 => update_process(
					&mut graph,
					&parent,
					&parent_data,
					Some(&[process_child(&child)]),
				),
				1 => update_process(&mut graph, &child, &child_data, Some(&[])),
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
					deser_value::to_value(&graph.get_process_local_availability(id)).unwrap(),
					deser_value::to_value(&Graph::compute_process_availability_from_permissions(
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
	let mut parent_data = process_data(&parent, &command);
	parent_data.output = Some(tg::value::Data::Object(output.clone()));
	update_process(
		&mut graph,
		&parent,
		&parent_data,
		Some(&[process_child(&child)]),
	);
	let child_data = process_data(&child, &command);
	update_process(&mut graph, &child, &child_data, None);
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
		deser_value::from_value(&deser_value::value!({"executable": {}, "host": "test"})).unwrap(),
	);
	update_object_data(&mut graph, &command.clone().into(), &command_data);
	let availability = graph.get_process_local_availability(&child);
	assert!(availability.node_command_objects);
	assert!(!availability.subtree_command_objects);
	let child_data = process_data(&child, &command);
	update_process(&mut graph, &child, &child_data, Some(&[]));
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
	let parent_data = process_data(&parent, &command);
	update_process(
		&mut graph,
		&parent,
		&parent_data,
		Some(&[process_child(&child)]),
	);
	let mut child_data = process_data(&child, &command);
	child_data.stdout = tg::process::Stdio::Log;
	let log = tg::blob::Id::new(b"log");
	child_data.log = Some(log.clone());
	update_process(&mut graph, &child, &child_data, Some(&[]));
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
	use tangram_server_core::sync::service::{ObjectOutput, Output};
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let id = tg::object::Id::from(tg::file::Id::new(b"object"));
	let output = Output::Object(ObjectOutput {
		entries: Vec::new(),
		permissions: tg::authorization::permission::object::Set::SUBTREE,
		storage: tg::object::storage::Set::NODE,
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	assert!(!graph.get_object_local_availability(&id).subtree);

	let output = Output::Object(ObjectOutput {
		entries: Vec::new(),
		permissions: tg::authorization::permission::object::Set::empty(),
		storage: tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	assert!(graph.get_object_local_availability(&id).subtree);

	let output = Output::Object(ObjectOutput {
		entries: Vec::new(),
		permissions: tg::authorization::permission::object::Set::empty(),
		storage: tg::object::storage::Set::empty(),
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	assert!(graph.get_object_local_availability(&id).subtree);
}

#[test]
fn process_control_updates_merge_individual_fields() {
	use tangram_server_core::sync::service::{Output, ProcessOutput};
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
	let id = tg::process::Id::new();
	let output = Output::Process(ProcessOutput {
		entries: Vec::new(),
		permissions: tg::authorization::permission::process::Set::NODE_LOG_OBJECTS,
		storage: tg::process::storage::Set::NODE
			| tg::process::storage::Set::NODE_LOG_OBJECTS
			| tg::process::storage::Set::NODE_OUTPUT_OBJECTS,
	});
	graph
		.update_node_local_service_output(&id.clone().into(), &output)
		.unwrap();
	let availability = graph.get_process_local_availability(&id);
	assert!(availability.node_log_objects);
	assert!(!availability.node_output_objects);

	let output = Output::Process(ProcessOutput {
		entries: Vec::new(),
		permissions: tg::authorization::permission::process::Set::NODE_ERROR_OBJECTS,
		storage: tg::process::storage::Set::NODE | tg::process::storage::Set::NODE_ERROR_OBJECTS,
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
	use tangram_server_core::sync::service::{ObjectOutput, Output, ProcessOutput};
	let outputs = [
		Output::Object(ObjectOutput {
			entries: Vec::new(),
			permissions: tg::authorization::permission::object::Set::empty(),
			storage: tg::object::storage::Set::empty(),
		}),
		Output::Object(ObjectOutput {
			entries: Vec::new(),
			permissions: tg::authorization::permission::object::Set::SUBTREE,
			storage: tg::object::storage::Set::NODE,
		}),
		Output::Process(ProcessOutput {
			entries: Vec::new(),
			permissions: tg::authorization::permission::process::Set::all(),
			storage: tg::process::storage::Set::NODE
				| tg::process::storage::Set::NODE_COMMAND_OBJECTS
				| tg::process::storage::Set::NODE_ERROR_OBJECTS
				| tg::process::storage::Set::SUBTREE_LOG_OBJECTS
				| tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS,
		}),
	];
	for output in outputs {
		let json = deser_value::to_value(&output).unwrap();
		let decoded: Output = deser_value::from_value(&json).unwrap();
		assert_eq!(deser_value::to_value(&decoded).unwrap(), json);
		let bytes = tangram_serialize::to_vec(&output).unwrap();
		let decoded: Output = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(deser_value::to_value(&decoded).unwrap(), json);
	}
}

#[test]
fn control_requirements_are_independent_in_either_order() {
	use tangram_server_core::sync::service::{ObjectOutput, Output, VerifyArg};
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
				entries: Vec::new(),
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
	use tangram_server_core::sync::service::VerifyArg;
	let config = tg::sync::Arg::default();
	let mut graph = Graph::new(&config, false);
	let id = tg::process::Id::new();
	let command = tg::command::Id::new(b"command");
	let data = process_data(&id, &command);
	let permissions = tg::authorization::permission::Set::Process(
		tg::authorization::permission::process::Set::all(),
	);
	let update = UpdateProcessLocalArg {
		children: Some(&[]),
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
		children: None,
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
	use tangram_server_core::sync::service::{ObjectOutput, Output, VerifyArg};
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
		entries: Vec::new(),
		permissions: tg::authorization::permission::object::Set::SUBTREE,
		storage: tg::object::storage::Set::empty(),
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
	let data = process_data(&parent, &command);
	let update = UpdateProcessLocalArg {
		children: Some(&[process_child(&child)]),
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
	use tangram_server_core::sync::service::VerifyArg;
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
				let json = deser_value::to_value(&request).unwrap();
				let decoded: VerifyArg = deser_value::from_value(&json).unwrap();
				assert_eq!(deser_value::to_value(&decoded).unwrap(), json);
				let bytes = tangram_serialize::to_vec(&request).unwrap();
				let decoded: VerifyArg = tangram_serialize::from_slice(&bytes).unwrap();
				assert_eq!(deser_value::to_value(&decoded).unwrap(), json);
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
	let mut pending = vec![
		graph
			.nodes()
			.get_index_of(&tg::Id::from(root.clone()))
			.unwrap(),
	];
	while let Some(index) = pending.pop() {
		if reachable.insert(index) {
			pending.extend(
				graph
					.nodes()
					.get_index(index)
					.unwrap()
					.1
					.children()
					.into_iter()
					.flatten(),
			);
		}
	}

	// Compare the stored facts with independent subtree walks.
	for (index, (id, node)) in graph.nodes().iter().enumerate() {
		let node = node.unwrap_object_ref();
		let (metadata, stored) = reference_object(graph, index);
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
			node.marked() || granted && reachable.contains(&index)
		);
		assert_eq!(
			permissions.contains(tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::SUBTREE,
			)),
			stored || granted && reachable.contains(&index)
		);
	}
}

// Recompute from the input node metadata and topology, without consulting any derived fields or counters.
fn reference_object(graph: &Graph, index: usize) -> (tg::object::metadata::Subtree, bool) {
	let node = graph
		.nodes()
		.get_index(index)
		.unwrap()
		.1
		.unwrap_object_ref();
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
			.map(|index| {
				reference_process(
					graph,
					graph
						.nodes()
						.get_index(*index)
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

fn process_child(id: &tg::process::Id) -> tg::process::data::Child {
	tg::process::data::Child {
		cached: false,
		location: None,
		process: tg::Named::new(id.clone(), tg::Name::default()),
	}
}

fn process_data(id: &tg::process::Id, command: &tg::command::Id) -> tg::process::Data {
	deser_value::from_value(&deser_value::value!({
		"command": command.to_string(),
		"created_at": 0,
		"host": "test",
		"id": id.to_string(),
		"sandbox": tg::sandbox::Id::new().to_string(),
		"status": "finished"
	}))
	.unwrap()
}

fn update_process(
	graph: &mut Graph,
	id: &tg::process::Id,
	data: &tg::process::Data,
	children: Option<&[tg::process::data::Child]>,
) {
	let update = UpdateProcessLocalArg {
		children,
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
	let mut graph = Graph::default();
	let id = tg::process::Id::new();
	let goal = tg::process::Availability {
		node_error_objects: true,
		node_output_objects: true,
		..Default::default()
	};
	graph.require_local_process(&id.clone().into(), &goal);
	graph.insert_local_root(id.clone().into());
	let command = tg::command::Id::new(b"command");
	let data = process_data(&id, &command);
	let update = UpdateProcessLocalArg {
		children: Some(&[]),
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
fn repeated_requests_only_schedule_one_send() {
	let mut graph = Graph::new(&tg::sync::Arg::default(), false);
	let id = tg::blob::Id::new(b"object").into();
	assert!(
		graph
			.update_object_remote(false, &id, None, None, None)
			.0
			.send
	);
	let (upgrade, _) = graph.update_object_remote_inner(true, true, &id, None, None, None);
	assert!(!upgrade.send);
	assert!(upgrade.descendants);
	graph.update_object_remote_sent(&id);
	assert!(
		!graph
			.update_object_remote(true, &id, None, None, None)
			.0
			.send
	);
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

	let verify_child_a_under_a = tangram_server_core::sync::service::VerifyArg {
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

	let verify_child_a_under_a_node_only = tangram_server_core::sync::service::VerifyArg {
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

	let verify_child_b_under_a = tangram_server_core::sync::service::VerifyArg {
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

#[test]
fn a_shared_process_can_gain_new_requirements_after_its_node_arrives() {
	let id = tg::process::Id::new();
	let node = tg::Id::from(id.clone());
	let command = tg::command::Id::new(b"command");
	let data = process_data(&id, &command);
	let mut graph = Graph::default();
	graph.insert_local_root(node.clone());
	assert!(!graph.end_local());
	update_process(&mut graph, &id, &data, Some(&[]));
	assert!(graph.end_local());

	// A get can require the command without changing the put of the same process.
	let goal = tg::process::Availability {
		node_command_objects: true,
		..Default::default()
	};
	graph.require_local_process(&node, &goal);
	assert!(!graph.end_local());
	assert_eq!(
		graph.remote_process_goal(&node),
		tg::process::Availability::default()
	);
	let update = UpdateObjectLocalArg {
		data: None,
		id: &command.into(),
		marked: Some(true),
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::SUBTREE),
	};
	graph.update_object_local(update);
	assert!(graph.end_local());

	// A stronger put traverses the new edges without sending the node again.
	graph.update_process_remote(true, &id, None, None);
	graph.update_process_remote_sent(&id);
	graph.finish_process_remote_descendants(&id, false);
	graph.require_remote_process(&node, &goal);
	let (action, _) = graph.update_process_remote(true, &id, None, None);
	assert!(!action.send);
	assert!(action.descendants);
}

#[test]
fn a_shared_tag_forwards_new_goals_to_its_target_once() {
	let mut graph = Graph::default();
	let id = tg::tag::Id::new();
	let node = tg::Id::from(id.clone());
	let target = tg::Id::from(tg::process::Id::new());
	let message = tg::sync::PutNodeTagMessage {
		id,
		name: "tag".into(),
		parent: None,
		permissions: None,
		specifier: "tag".parse().unwrap(),
		target: target.clone(),
		target_included: true,
	};
	graph
		.update_node_local_message(tg::sync::PutNodeMessage::Tag(message))
		.unwrap();
	let goal = tg::process::Availability {
		node_log_objects: true,
		..Default::default()
	};
	let Some(tg::sync::PutNodeMessage::Tag(tag)) = graph.require_local_process(&node, &goal) else {
		panic!("expected the previously received tag");
	};
	assert_eq!(tag.target, target);
	assert!(graph.require_local_process(&node, &goal).is_none());
}

#[test]
fn process_availability_preserves_verification_paths() {
	let parent = tg::Id::from(tg::group::Id::new());
	for id in [
		tg::Id::from(tg::process::Id::new()),
		tg::Id::from(tg::sandbox::Id::new()),
		tg::Id::from(tg::group::Id::new()),
	] {
		let node = tg::node::Arg::new(id.clone(), vec![parent.clone()]);
		let arg = tg::sync::Arg {
			put: vec![tg::sync::Root::new(node.clone())],
			..Default::default()
		};
		let graph = Graph::new(&arg, false);
		assert_eq!(graph.resource(id), node);
	}
}

#[test]
fn specifier_hints_follow_the_resolved_id() {
	let parent = tg::Id::from(tg::group::Id::new());
	let specifier = "team/project".parse::<tg::Specifier>().unwrap();
	let node = tg::node::Arg::new(
		tg::Selector::Specifier(specifier.clone()),
		vec![parent.clone()],
	);
	let arg = tg::sync::Arg {
		roots: vec![node],
		..Default::default()
	};
	let mut graph = Graph::new(&arg, false);
	let id = tg::Id::from(tg::group::Id::new());
	assert!(graph.insert_remote_selector(
		false,
		false,
		tg::process::Availability::default(),
		specifier.clone()
	));
	graph
		.resolve_remote_selector(&specifier, Some(&id))
		.unwrap();
	assert_eq!(graph.ancestors(&id), [parent]);
}
