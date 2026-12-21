use {
	crate::{
		Component,
		graph::{Graph, UpdateObjectLocalArg},
	},
	std::sync::Mutex,
	tangram_client::prelude::*,
	tangram_server_core::sync::service as protocol,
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
	assert!(Component::sync_service_result(&graph, &principal, None, &permissions_arg).is_none());
	assert!(Component::sync_service_result(&graph, &principal, None, &storage_arg).is_none());
	graph.lock().unwrap().update_object_local_permissions(
		&id,
		tg::authorization::permission::Set::Object(permissions),
	);
	let output = Component::sync_service_result(&graph, &principal, None, &permissions_arg)
		.unwrap()
		.unwrap();
	assert!(matches!(output, Some(protocol::Output::Object(output)) if output.storage.is_empty()));
	assert!(Component::sync_service_result(&graph, &principal, None, &storage_arg).is_none());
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
	assert!(Component::sync_service_result(&graph, &principal, None, &storage_arg).is_some());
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
		let permissions =
			Component::sync_service_result(&graph, &principal, Some(&result), &permissions_arg)
				.unwrap();
		assert!(matches!(permissions, Ok(Some(_))));
		let storage =
			Component::sync_service_result(&graph, &principal, Some(&result), &storage_arg)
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
		entries: Vec::new(),
		permissions: tg::authorization::permission::object::Set::SUBTREE,
		storage: tg::object::storage::Set::NODE | tg::object::storage::Set::SUBTREE,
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

#[tokio::test]
async fn a_blocked_read_survives_a_full_channel_and_stops_at_end() {
	use futures::FutureExt as _;
	let graph = graph();
	let mut reads = super::Reads::default();
	let id = tg::object::Id::from(tg::blob::Id::new(b"urgent"));
	let mut arg = protocol::VerifyArg::object(
		id.clone(),
		tg::authorization::permission::object::Set::NODE,
		tg::object::storage::Set::NODE,
	);
	reads.request(&graph.lock().unwrap(), &arg);
	assert!(reads.pending.is_empty());
	graph.lock().unwrap().insert_local_root(id.clone().into());
	reads.request(&graph.lock().unwrap(), &arg);
	reads.request(&graph.lock().unwrap(), &arg);
	assert_eq!(reads.pending.len(), 1);

	let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
	sender.try_send(Ok(tg::sync::GetMessage::End)).unwrap();
	let channel = Mutex::new(Some(sender));
	assert!(reads.send(&channel, false).now_or_never().is_none());
	receiver.try_recv().unwrap().unwrap();
	reads.send(&channel, false).await;
	let tg::sync::GetMessage::Node(node) = receiver.try_recv().unwrap().unwrap() else {
		panic!()
	};
	assert!(node.priority.is_high());
	assert_eq!(node.selector, tg::Selector::Id(id.into()));
	assert!(!node.descendants);
	arg.storage = tg::storage::Set::Object(tg::object::storage::Set::SUBTREE);
	reads.request(&graph.lock().unwrap(), &arg);
	assert_eq!(reads.pending.len(), 1);
	channel.lock().unwrap().take();
	reads.send(&channel, false).await;
	assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn upgrade_a_queued_read_before_sending() {
	let graph = graph();
	let mut reads = super::Reads::default();
	let id = tg::object::Id::from(tg::blob::Id::new(b"upgrade"));
	graph.lock().unwrap().insert_local_root(id.clone().into());
	for storage in [
		tg::object::storage::Set::NODE,
		tg::object::storage::Set::SUBTREE,
	] {
		let arg = protocol::VerifyArg::object(
			id.clone(),
			tg::authorization::permission::object::Set::NODE,
			storage,
		);
		reads.request(&graph.lock().unwrap(), &arg);
	}
	let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
	reads.send(&Mutex::new(Some(sender)), false).await;
	let tg::sync::GetMessage::Node(node) = receiver.try_recv().unwrap().unwrap() else {
		panic!()
	};
	assert!(node.descendants);
	assert!(reads.pending.is_empty());
}

fn graph() -> Mutex<Graph> {
	let arg = tg::sync::Arg::default();
	Mutex::new(Graph::new(&arg, false))
}
