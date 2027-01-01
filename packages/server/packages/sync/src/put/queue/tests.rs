use {super::*, futures::FutureExt as _, std::time::Duration, tg::sync::Priority};

#[tokio::test]
async fn a_promotion_reaches_a_node_that_waits_for_space() {
	let graph = Arc::new(Mutex::new(Graph::default()));
	let (queue, _receivers) = Queue::new(1, graph);
	let node = |data: &[u8]| Node::new(tg::blob::Id::new(data).into(), false);
	let first = node(b"first");
	let urgent = node(b"urgent");
	queue.update(|graph| {
		for node in [&first, &urgent] {
			graph.update_node_remote_pending(&node.id);
		}
	});
	queue.store(first.clone()).await.unwrap();

	// The store stage has space for only one node, unless the node is urgent.
	let store = queue.store(urgent.clone());
	tokio::pin!(store);
	assert!(store.as_mut().now_or_never().is_none());
	queue.update(|graph| graph.prioritize_remote(&urgent.id, None, (Priority::High, None)));
	store.await.unwrap();
	let batches = queue.store_objects.batches(1, Duration::ZERO);
	tokio::pin!(batches);
	for node in [&urgent, &first] {
		let batch = batches.next().await.unwrap();
		assert_eq!(batch.len(), 1);
		assert_eq!(batch[0].id, node.id);
	}
}

#[tokio::test]
async fn a_node_that_waits_for_space_fails_when_the_put_ends() {
	let graph = Arc::new(Mutex::new(Graph::default()));
	let (queue, _receivers) = Queue::new(1, graph);
	let node = |data: &[u8]| Node::new(tg::blob::Id::new(data).into(), false);
	queue.store(node(b"first")).await.unwrap();
	let store = queue.store(node(b"second"));
	tokio::pin!(store);
	assert!(store.as_mut().now_or_never().is_none());
	queue.update(Graph::end_remote_input);
	assert!(store.await.is_err());
}

#[tokio::test]
async fn a_stage_stops_waiting_once_the_peer_has_the_node() {
	let graph = Arc::new(Mutex::new(Graph::default()));
	let (queue, _receivers) = Queue::new(1, graph);
	let id = tg::Id::from(tg::blob::Id::new(b"blob"));
	let other = tg::Id::from(tg::blob::Id::new(b"other"));
	let wait = queue.wait_available(std::slice::from_ref(&id));
	tokio::pin!(wait);
	let availability = tg::Availability::Object(tg::object::Availability { subtree: true });
	for (node, available) in [(&other, false), (&id, true)] {
		assert!(wait.as_mut().now_or_never().is_none());
		queue.update(|graph| graph.update_node_remote_available(node, None, &availability));
		assert_eq!(wait.as_mut().now_or_never().is_some(), available);
		if available {
			break;
		}
	}
}
