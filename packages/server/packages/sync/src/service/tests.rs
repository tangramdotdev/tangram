use {
	crate::{
		Component,
		graph::{Graph, UpdateObjectLocalArg},
	},
	std::{collections::BTreeSet, sync::Mutex},
	tangram_client::prelude::*,
	tangram_server_core::sync::service as protocol,
};

#[test]
fn empty_requests_are_notified_when_a_child_enters_the_graph() {
	let mut graph = new_graph();
	let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
	graph.set_changed(sender.downgrade());
	let parent: tg::object::Id = tg::blob::Id::new(b"parent").into();
	let child = tg::blob::Id::new(b"child");
	let request = protocol::VerifyArg {
		node: child.clone().into(),
		permissions: tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::empty(),
		),
		principal: None,
		root: None,
		root_permissions: None,
		storage: tg::storage::Set::Object(tg::object::storage::Set::empty()),
	};
	assert!(graph.verify(&request, 0).unwrap().is_none());
	let data = tg::object::Data::Blob(tg::blob::Data::Branch(tg::blob::data::Branch {
		children: vec![tg::blob::data::Child {
			blob: child,
			length: 1,
		}],
	}));
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		..Default::default()
	};
	graph.update_object_local(&parent, update);
	let nodes = receiver.try_recv().unwrap();
	assert!(nodes.contains(&request.node));
	let output = graph.verify(&request, 0).unwrap().unwrap();
	assert!(output.permissions().is_empty());
	let protocol::Output::Object(output) = output else {
		panic!("expected an object response")
	};
	assert!(output.storage.is_empty());
}

#[test]
fn requests_wait_for_their_own_requirements() {
	let id: tg::object::Id = tg::blob::Id::new(b"requirements").into();
	let graph = graph();
	let permissions = tg::authorization::permission::object::Set::SUBTREE;
	let permissions_arg =
		protocol::VerifyArg::object(id.clone(), permissions, tg::object::storage::Set::empty());
	let storage_arg = protocol::VerifyArg::object(
		id.clone(),
		permissions,
		tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
	);
	assert!(Component::sync_service_result(&graph, None, &permissions_arg, 0).is_none());
	assert!(Component::sync_service_result(&graph, None, &storage_arg, 0).is_none());
	graph.lock().unwrap().update_local_permissions(
		&id.clone().into(),
		tg::authorization::permission::Set::Object(permissions),
	);
	let output = Component::sync_service_result(&graph, None, &permissions_arg, 0)
		.unwrap()
		.unwrap();
	assert!(matches!(output, Some(protocol::Output::Object(output)) if output.storage.is_empty()));
	assert!(Component::sync_service_result(&graph, None, &storage_arg, 0).is_none());
	let update = UpdateObjectLocalArg {
		storage: Some(tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE),
		..Default::default()
	};
	graph.lock().unwrap().update_object_local(&id, update);
	assert!(Component::sync_service_result(&graph, None, &storage_arg, 0).is_some());
}

#[test]
fn finished_sync_distinguishes_missing_from_permission_only_success() {
	let id: tg::object::Id = tg::blob::Id::new(b"finished").into();
	for failure in [false, true] {
		let graph = graph();
		let permissions = tg::authorization::permission::object::Set::NODE;
		let permissions_arg =
			protocol::VerifyArg::object(id.clone(), permissions, tg::object::storage::Set::empty());
		let storage_arg =
			protocol::VerifyArg::object(id.clone(), permissions, tg::object::storage::Set::NODE);
		graph.lock().unwrap().update_local_permissions(
			&id.clone().into(),
			tg::authorization::permission::Set::Object(permissions),
		);
		let result = if failure {
			Err(tg::error!("the transfer failed"))
		} else {
			Ok(())
		};
		let permissions =
			Component::sync_service_result(&graph, Some(&result), &permissions_arg, 0).unwrap();
		assert!(matches!(permissions, Ok(Some(_))));
		let storage =
			Component::sync_service_result(&graph, Some(&result), &storage_arg, 0).unwrap();
		assert_eq!(storage.is_err(), failure);
		if !failure {
			assert!(matches!(storage, Ok(None)));
		}
	}
}

#[test]
fn graph_notifies_ancestors_and_inherited_children_without_retaining_control() {
	let mut graph = new_graph();
	let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
	graph.set_changed(sender.downgrade());
	let parent: tg::object::Id = tg::blob::Id::new(b"parent").into();
	let child = tg::blob::Id::new(b"child");
	let data = tg::object::Data::Blob(tg::blob::Data::Branch(tg::blob::data::Branch {
		children: vec![tg::blob::data::Child {
			blob: child.clone(),
			length: 1,
		}],
	}));
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		permissions: Some(tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		)),
		storage: Some(tg::object::storage::Set::NODE),
		..Default::default()
	};
	graph.update_object_local(&parent, update);
	while receiver.try_recv().is_ok() {}
	let child: tg::object::Id = child.into();
	graph.update_verified(
		&child.clone().into(),
		&tg::authorization::Subject::Root,
		tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::SUBTREE,
		),
		tg::storage::Set::Object(
			tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
		),
		i64::MAX,
	);
	let nodes = receiver.try_recv().unwrap();
	assert!(nodes.contains(&parent.clone().into()));
	assert!(nodes.contains(&child.clone().into()));
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	);
	assert!(
		graph
			.local_permissions(&parent.clone().into())
			.contains(permissions)
	);
	let descendant: tg::object::Id = tg::blob::Id::new(b"descendant").into();
	let message = tg::sync::GetNodeMessage {
		descendants: true,
		eager: true,
		kind: None,
		priority: tg::sync::Priority::Normal,
		process: tg::process::Availability::default(),
		selector: tg::Selector::Id(parent.clone().into()),
		subject: None,
	};
	graph
		.update_node_remote_requested(parent.into(), message)
		.unwrap();
	let node = graph.take_remote_actions().nodes.pop().unwrap();
	while receiver.try_recv().is_ok() {}
	graph.finish_node_remote(&node, [(descendant.clone().into(), None)]);
	let nodes = receiver.try_recv().unwrap();
	assert!(nodes.contains(&descendant.clone().into()));
	assert!(
		graph
			.local_permissions(&descendant.clone().into())
			.contains(permissions)
	);
	drop(sender);
	assert!(receiver.is_closed());
}

#[test]
fn a_new_parent_changes_the_nodes_that_can_answer_a_request() {
	let mut graph = new_graph();
	let node: tg::Id = tg::blob::Id::new(b"node").into();
	let root: tg::Id = tg::blob::Id::new(b"root").into();
	let permissions = tg::authorization::permission::object::Set::SUBTREE;
	let storage = tg::object::storage::Set::empty();
	let arg = protocol::VerifyArg {
		root: Some(root.clone()),
		root_permissions: Some(tg::authorization::permission::Set::Object(permissions)),
		..protocol::VerifyArg::object(tg::blob::Id::new(b"node").into(), permissions, storage)
	};
	let ids = |ids: &[&tg::Id]| ids.iter().copied().cloned().collect::<BTreeSet<_>>();
	assert_eq!(graph.verify_nodes(&arg), ids(&[&node, &root]));

	// A change to a parent that connects the node to the root can answer the request.
	let middle: tg::object::Id = tg::blob::Id::new(b"middle").into();
	let data = tg::object::Data::Blob(tg::blob::Data::Branch(tg::blob::data::Branch {
		children: vec![tg::blob::data::Child {
			blob: tg::blob::Id::new(b"node"),
			length: 1,
		}],
	}));
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		..Default::default()
	};
	graph.update_object_local(&middle, update);
	assert_eq!(
		graph.verify_nodes(&arg),
		ids(&[&node, &root, &middle.into()])
	);
}

fn graph() -> Mutex<Graph> {
	Mutex::new(new_graph())
}

fn new_graph() -> Graph {
	let arg = tg::sync::Arg::default();
	Graph::new(&arg, false, tg::authorization::Subject::Root)
}
