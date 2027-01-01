use {
	super::State,
	crate::{
		Component, Key,
		graph::{
			Graph, UpdateObjectLocalArg,
			get::{Actions, Lookup, Queued},
		},
	},
	futures::{StreamExt as _, TryStreamExt as _},
	std::{
		collections::BTreeSet,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

/// The work that each change to the graph gives to the stages.
pub(crate) struct Queue {
	checks: async_channel::Sender<tg::sync::PutRootMessage>,
	completions: async_channel::Sender<(u64, tg::Result<()>)>,
	graph: Arc<Mutex<Graph>>,
	indexing: async_channel::Sender<tg::Id>,
	lookups: async_channel::Sender<Lookup>,

	/// Notifies the output stage that the graph has messages to send, or that it will not have any more.
	pub(super) messages: tokio::sync::Notify,

	/// The objects to look for before asking the peer for them.
	objects: crate::priority::Queue<Node, Key>,

	/// The processes to look for before asking the peer for them.
	processes: crate::priority::Queue<Node, Key>,

	roots: async_channel::Sender<tg::sync::PutRootMessage>,
}

pub(super) struct Receivers {
	/// The roots whose principals to check.
	pub checks: async_channel::Receiver<tg::sync::PutRootMessage>,

	/// The results of the submitted roots.
	pub completions: async_channel::Receiver<(u64, tg::Result<()>)>,

	/// The nodes of completed roots that the index does not have yet.
	pub indexing: async_channel::Receiver<tg::Id>,

	/// The lookups to start and to stop.
	pub lookups: async_channel::Receiver<Lookup>,

	/// The roots to index.
	pub roots: async_channel::Receiver<tg::sync::PutRootMessage>,
}

/// A node that a subject needs.
pub(super) struct Node {
	pub descendants: bool,
	pub key: Key,
}

impl Queue {
	pub(super) fn new(graph: Arc<Mutex<Graph>>) -> (Self, Receivers) {
		let (checks_sender, checks) = async_channel::unbounded();
		let (completions_sender, completions) = async_channel::unbounded();
		let (indexing_sender, indexing) = async_channel::unbounded();
		let (lookups_sender, lookups) = async_channel::unbounded();
		let (roots_sender, roots) = async_channel::unbounded();
		let queue = Self {
			checks: checks_sender,
			completions: completions_sender,
			graph,
			indexing: indexing_sender,
			lookups: lookups_sender,
			messages: tokio::sync::Notify::new(),
			objects: crate::priority::Queue::default(),
			processes: crate::priority::Queue::default(),
			roots: roots_sender,
		};
		let receivers = Receivers {
			checks,
			completions,
			indexing,
			lookups,
			roots,
		};

		(queue, receivers)
	}

	/// Update the graph, and give the stages the work that follows from the change. Every change to what the sync gets goes through here.
	pub fn update<T>(&self, f: impl FnOnce(&mut Graph) -> T) -> T {
		let mut graph = self.graph.lock().unwrap();
		let output = f(&mut graph);

		// Keep the graph locked, so that the stages get the work in the order of the changes.
		let Actions {
			checks,
			completions,
			indexing,
			lookups,
			nodes,
			promotions,
			roots,
		} = graph.take_local_actions();
		for root in checks {
			self.checks.try_send(root).ok();
		}
		for completion in completions {
			self.completions.try_send(completion).ok();
		}
		for id in indexing {
			self.indexing.try_send(id).ok();
		}
		for lookup in lookups {
			self.lookups.try_send(lookup).ok();
		}
		for node in nodes {
			let Queued {
				descendants,
				key,
				order,
			} = node;
			let node = Node {
				descendants,
				key: key.clone(),
			};
			self.for_kind(key.0.kind()).push(key, node, order).ok();
		}
		for (key, order) in promotions {
			self.for_kind(key.0.kind()).promote(&key, order);
		}
		for root in roots {
			self.roots.try_send(root).ok();
		}
		let end = graph.end_local();
		if end {
			self.checks.close();
			self.completions.close();
			self.indexing.close();
			self.lookups.close();
			self.objects.close();
			self.processes.close();
			self.roots.close();
		}
		if end || graph.has_local_messages() {
			self.messages.notify_one();
		}

		output
	}

	fn for_kind(&self, kind: tg::id::Kind) -> &crate::priority::Queue<Node, Key> {
		if kind == tg::id::Kind::Process {
			&self.processes
		} else {
			&self.objects
		}
	}
}

/// Wait for work, and get everything that is waiting. Return none once the queue is closed.
pub(super) async fn batch<T>(receiver: &async_channel::Receiver<T>) -> Option<Vec<T>> {
	let mut batch = vec![receiver.recv().await.ok()?];
	while let Ok(item) = receiver.try_recv() {
		batch.push(item);
	}

	Some(batch)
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
		let now = session.server.clock.unix_timestamp();
		for (node, found) in std::iter::zip(nodes, found) {
			if found {
				Self::sync_get_increment_skipped(session, state, &node);
			}
			state.queue.update(|graph| {
				if found {
					graph.update_node_local_available(&node.key, now);
				} else {
					graph.update_node_local_absent(&node.key, now);
				}
			});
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
