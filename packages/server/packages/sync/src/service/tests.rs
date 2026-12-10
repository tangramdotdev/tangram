use {
	crate::{
		Component,
		graph::{Graph, UpdateObjectLocalArg},
	},
	std::sync::Mutex,
	tangram_client::prelude::*,
	tg::sync::service as protocol,
};

#[test]
fn empty_requests_are_notified_when_a_child_enters_the_graph() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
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
	assert!(
		graph
			.try_verify_node_local_service_output(&request)
			.unwrap()
			.is_none()
	);
	let data = tg::object::Data::Blob(tg::blob::Data::Branch(tg::blob::data::Branch {
		children: vec![tg::blob::data::Child {
			blob: child,
			length: 1,
		}],
	}));
	let update = UpdateObjectLocalArg {
		data: Some(&data),
		id: &parent,
		marked: None,
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: None,
	};
	graph.update_object_local(update);
	let nodes = receiver.try_recv().unwrap();
	assert!(nodes.contains(&request.node));
	let output = graph
		.try_verify_node_local_service_output(&request)
		.unwrap()
		.unwrap();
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
	let principal = tg::Principal::Root;
	assert!(
		Component::sync_service_result(&graph, &principal, false, None, &permissions_arg).is_none()
	);
	assert!(
		Component::sync_service_result(&graph, &principal, false, None, &storage_arg).is_none()
	);
	graph.lock().unwrap().update_object_local_permissions(
		&id,
		tg::authorization::permission::Set::Object(permissions),
	);
	let output = Component::sync_service_result(&graph, &principal, false, None, &permissions_arg)
		.unwrap()
		.unwrap();
	assert!(matches!(output, Some(protocol::Output::Object(output)) if output.storage.is_empty()));
	assert!(
		Component::sync_service_result(&graph, &principal, false, None, &storage_arg).is_none()
	);
	let update = UpdateObjectLocalArg {
		data: None,
		id: &id,
		marked: None,
		metadata: None,
		permissions: None,
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE),
	};
	graph.lock().unwrap().update_object_local(update);
	assert!(
		Component::sync_service_result(&graph, &principal, false, None, &storage_arg).is_some()
	);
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
		graph.lock().unwrap().update_object_local_permissions(
			&id,
			tg::authorization::permission::Set::Object(permissions),
		);
		let result = if failure {
			Err(tg::error!("the transfer failed"))
		} else {
			Ok(())
		};
		let principal = tg::Principal::Root;
		let permissions = Component::sync_service_result(
			&graph,
			&principal,
			false,
			Some(&result),
			&permissions_arg,
		)
		.unwrap();
		assert!(matches!(permissions, Ok(Some(_))));
		let storage =
			Component::sync_service_result(&graph, &principal, false, Some(&result), &storage_arg)
				.unwrap();
		assert_eq!(storage.is_err(), failure);
		if !failure {
			assert!(matches!(storage, Ok(None)));
		}
	}
}

#[test]
fn graph_notifies_ancestors_and_inherited_children_without_retaining_control() {
	let arg = tg::sync::Arg::default();
	let mut graph = Graph::new(&arg, false);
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
		id: &parent,
		marked: None,
		metadata: None,
		permissions: Some(tg::authorization::permission::Set::Object(
			tg::authorization::permission::object::Set::NODE,
		)),
		put: None,
		requested: None,
		storage: Some(tg::object::storage::Set::NODE),
	};
	graph.update_object_local(update);
	while receiver.try_recv().is_ok() {}
	let child: tg::object::Id = child.into();
	let output = protocol::Output::Object(protocol::ObjectOutput {
		permissions: tg::authorization::permission::object::Set::SUBTREE,
		storage: tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
		tokens: Vec::new(),
	});
	graph
		.update_node_local_service_output(&child.clone().into(), &output)
		.unwrap();
	let nodes = receiver.try_recv().unwrap();
	assert!(nodes.contains(&parent.clone().into()));
	assert!(nodes.contains(&child.clone().into()));
	let permissions = tg::authorization::permission::Set::Object(
		tg::authorization::permission::object::Set::SUBTREE,
	);
	assert!(
		graph
			.object_local_permissions(&parent)
			.contains(permissions)
	);
	let descendant: tg::object::Id = tg::blob::Id::new(b"descendant").into();
	graph.update_object_remote(false, &descendant, Some(parent.into()), None, None);
	let nodes = receiver.try_recv().unwrap();
	assert!(nodes.contains(&descendant.clone().into()));
	assert!(
		graph
			.object_local_permissions(&descendant)
			.contains(permissions)
	);
	drop(sender);
	assert!(receiver.is_closed());
}

#[test]
fn retained_verify_requests_send_high_priority_get_node() {
	let graph = graph();
	let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
	let get_sender = Mutex::new(Some(sender));
	let mut requested = std::collections::BTreeMap::new();
	let id: tg::object::Id = tg::blob::Id::new(b"urgent").into();

	// An unknown node not in this sync's graph does not send a GetNodeMessage.
	let node_arg = protocol::VerifyArg::object(
		id.clone(),
		tg::authorization::permission::object::Set::NODE,
		tg::object::storage::Set::NODE,
	);
	Component::sync_service_request_node(
		&graph,
		&get_sender,
		false,
		false,
		&mut requested,
		&node_arg,
	);
	assert!(receiver.try_recv().is_err());

	// Once the node is known to this sync's graph, a node-only verify request sends a high-priority GetNodeMessage with descendants = false.
	graph.lock().unwrap().insert_local_root(id.clone().into());
	Component::sync_service_request_node(
		&graph,
		&get_sender,
		false,
		false,
		&mut requested,
		&node_arg,
	);
	let message = receiver.try_recv().unwrap().unwrap();
	let tg::sync::GetMessage::Node(message) = message else {
		panic!("expected get node message");
	};
	assert_eq!(message.selector, tg::Selector::Id(id.clone().into()));
	assert!(!message.descendants);
	assert!(message.priority.is_high());

	// A duplicate node-only request is deduplicated.
	Component::sync_service_request_node(
		&graph,
		&get_sender,
		false,
		false,
		&mut requested,
		&node_arg,
	);
	assert!(receiver.try_recv().is_err());

	// Upgrading to a subtree request sends once with descendants = true.
	let subtree_arg = protocol::VerifyArg::object(
		id.clone(),
		tg::authorization::permission::object::Set::SUBTREE,
		tg::object::storage::Set::NODE,
	);
	Component::sync_service_request_node(
		&graph,
		&get_sender,
		false,
		false,
		&mut requested,
		&subtree_arg,
	);
	let message = receiver.try_recv().unwrap().unwrap();
	let tg::sync::GetMessage::Node(message) = message else {
		panic!("expected get node message");
	};
	assert!(message.descendants);
	assert!(message.priority.is_high());

	// Once get_sender is closed before GetMessage::End, nothing further is sent.
	get_sender.lock().unwrap().take();
	let other: tg::object::Id = tg::blob::Id::new(b"after-end").into();
	graph
		.lock()
		.unwrap()
		.insert_local_root(other.clone().into());
	let other_arg = protocol::VerifyArg::object(
		other,
		tg::authorization::permission::object::Set::NODE,
		tg::object::storage::Set::NODE,
	);
	Component::sync_service_request_node(
		&graph,
		&get_sender,
		false,
		false,
		&mut requested,
		&other_arg,
	);
	assert!(receiver.try_recv().is_err());
}

#[test]
fn runner_sync_requests_high_priority_node_for_second_principal() {
	let graph = graph();
	let id: tg::object::Id = tg::blob::Id::new(b"shared").into();
	let process_a = tg::Principal::Process(tg::process::Id::new());
	let process_b = tg::Principal::Process(tg::process::Id::new());
	let subject_a = Graph::principal_subject(&process_a).unwrap();

	// Mark the object as received and proven for process A only.
	let data = tg::object::Data::Blob(tg::blob::Data::Leaf(tg::blob::data::Leaf {
		bytes: bytes::Bytes::from_static(b"shared"),
	}));
	{
		let mut graph = graph.lock().unwrap();
		let arg = UpdateObjectLocalArg {
			data: Some(&data),
			id: &id,
			marked: Some(true),
			metadata: Some(tg::object::Metadata::default()),
			permissions: None,
			put: None,
			requested: None,
			storage: Some(tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE),
		};
		graph.update_object_local(arg);
		graph.update_object_subject_permissions(
			&id,
			&subject_a,
			tg::authorization::permission::object::Set::NODE,
		);
	}

	let (sender, mut receiver) = tokio::sync::mpsc::channel(4);
	let get_sender = Mutex::new(Some(sender));
	let mut requested = std::collections::BTreeMap::new();

	// A node-only request for process B must still send a high-priority GetNodeMessage for process B.
	let mut arg = protocol::VerifyArg::object(
		id.clone(),
		tg::authorization::permission::object::Set::NODE,
		tg::object::storage::Set::empty(),
	);
	arg.principal = Some(process_b.clone());
	Component::sync_service_request_node(&graph, &get_sender, false, true, &mut requested, &arg);
	let message = receiver.try_recv().unwrap().unwrap();
	let tg::sync::GetMessage::Node(message) = message else {
		panic!("expected get node message");
	};
	assert_eq!(message.selector, tg::Selector::Id(id.into()));
	assert_eq!(message.principal, Some(process_b));
	assert!(message.priority.is_high());
}

fn graph() -> Mutex<Graph> {
	let arg = tg::sync::Arg::default();
	Mutex::new(Graph::new(&arg, false))
}
