use {
	super::{State, nodes::Event},
	crate::{Component, Key, Order, graph::UpdateObjectLocalArg},
	futures::{StreamExt as _, TryStreamExt as _},
	std::{collections::BTreeSet, sync::Arc},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

/// The objects and processes to look for before asking the peer for them.
#[derive(Default)]
pub(super) struct Queue {
	pub objects: crate::priority::Queue<Node, Key>,
	pub processes: crate::priority::Queue<Node, Key>,
}

/// A node that a subject needs.
pub(super) struct Node {
	pub descendants: bool,
	pub key: Key,
}

impl Queue {
	pub fn enqueue(&self, node: Node, order: Order) {
		self.for_kind(node.key.0.kind())
			.push(node.key.clone(), node, order)
			.ok();
	}

	pub fn promote(&self, key: &Key, order: Order) {
		self.for_kind(key.0.kind()).promote_queued(key, order);
	}

	pub fn close(&self) {
		self.objects.close();
		self.processes.close();
	}

	fn for_kind(&self, kind: tg::id::Kind) -> &crate::priority::Queue<Node, Key> {
		if kind == tg::id::Kind::Process {
			&self.processes
		} else {
			&self.objects
		}
	}
}

impl Component {
	pub(super) async fn sync_get_queue(
		&self,
		session: &Session,
		state: &Arc<State>,
		checkout_sender: tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
	) -> tg::Result<()> {
		let config = &session.server.config.sync.get.queue;

		// Create the objects future.
		let objects_future = state
			.queue
			.objects
			.batches(config.object_batch_size, config.object_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(config.object_concurrency, |nodes| {
				let checkout_sender = checkout_sender.clone();
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				async move {
					component
						.sync_get_queue_batch(&session, &state, &checkout_sender, nodes)
						.await
				}
			});

		// Create the processes future.
		let processes_future = state
			.queue
			.processes
			.batches(config.process_batch_size, config.process_batch_timeout)
			.map(Ok)
			.try_for_each_concurrent(config.process_concurrency, |nodes| {
				let checkout_sender = checkout_sender.clone();
				let component = self.clone();
				let session = session.clone();
				let state = state.clone();
				async move {
					component
						.sync_get_queue_batch(&session, &state, &checkout_sender, nodes)
						.await
				}
			});

		// Join the futures.
		futures::try_join!(objects_future, processes_future)?;

		Ok(())
	}

	async fn sync_get_queue_batch(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		nodes: Vec<Node>,
	) -> tg::Result<()> {
		// Check whether this side can skip receiving the nodes, without waiting for another sync.
		let found = self
			.sync_get_touch(session, state, checkout_sender, &nodes, false)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch the nodes"))?;
		for (node, found) in std::iter::zip(nodes, found) {
			let event = if found {
				Self::sync_get_increment_skipped(session, state, &node);
				Event::Available(node.key)
			} else {
				Event::Absent(node.key)
			};
			state.events.send(event).ok();
		}

		Ok(())
	}

	pub(super) async fn sync_get_queue_checkout_object(
		&self,
		session: &Session,
		state: &State,
		checkout_sender: &tokio::sync::mpsc::Sender<super::checkout::ObjectNode>,
		id: tg::object::Id,
	) -> tg::Result<()> {
		let mut stack = vec![id];
		let batch_size = session.server.config.sync.get.queue.checkout_batch_size;
		while !stack.is_empty() {
			let mut ids = Vec::with_capacity(batch_size);
			while ids.len() < batch_size
				&& let Some(id) = stack.pop()
			{
				let queued = state.graph.lock().unwrap().queue_checkout_object(&id);
				if queued {
					ids.push(id);
				}
			}
			let (blobs, objects): (Vec<_>, Vec<_>) = ids
				.into_iter()
				.partition(|id| id.kind() == tg::object::Kind::Blob);
			for id in blobs {
				let node = super::checkout::ObjectNode {
					bytes: None,
					id: id.unwrap_blob_ref().clone(),
					metadata: None,
				};
				checkout_sender
					.send(node)
					.await
					.map_err(|_| tg::error!("failed to send the blob to the checkout task"))?;
			}
			if objects.is_empty() {
				continue;
			}
			let outputs = session
				.server
				.components
				.object
				.try_get_object_batch_local_with_server(&session.server, &objects, false)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the existing objects"))?;
			for (id, output) in std::iter::zip(objects, outputs) {
				let Some(output) = output else {
					state.graph.lock().unwrap().unqueue_checkout_object(&id);
					continue;
				};
				let bytes = output.bytes;
				let data = tg::object::Data::deserialize(id.kind(), bytes).map_err(|error| {
					tg::error!(!error, "failed to deserialize the existing object")
				})?;
				let arg = UpdateObjectLocalArg {
					data: Some(&data),
					..Default::default()
				};
				{
					let mut graph = state.graph.lock().unwrap();
					graph.update_object_local(&id, arg);
					graph.update_checkout_object(&id, &data)?;
				}
				let mut children = BTreeSet::new();
				data.children(&mut children);
				stack.extend(children);
			}
		}

		Ok(())
	}
}
