use {
	crate::{
		Component,
		get::nodes::{Event, Sender},
		graph::Graph,
	},
	futures::FutureExt as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_client::{authorization::Subject, prelude::*},
	tangram_futures::task::Stopper,
	tangram_server_core::{
		Server, Session,
		sync::service::{Output, VerifyArg},
	},
	tangram_server_service as service,
};

#[cfg(test)]
mod tests;

/// The name of the sync service's checkpoints.
pub(crate) const NAME: &str = "sync.service";

/// The subject under which the sync services serve the subjects of their syncs.
pub(crate) const SUBJECT: &str = "syncs.service";

/// The handle with which a sync tells its service that it finished.
#[derive(Clone)]
pub(super) struct Handle {
	sender: tokio::sync::mpsc::UnboundedSender<tg::Result<()>>,
}

pub(super) struct SpawnArg {
	pub(super) events: Sender,
	pub(super) graph: Arc<Mutex<Graph>>,
	pub(super) id: tg::sync::Key,

	/// The principal of the requests that do not name one, or `None` for a runner, which only sends nodes for its processes and sandboxes.
	pub(super) principal: Option<tg::Principal>,

	/// The subjects that the sync gets nodes for, or `None` if the peer can add more.
	pub(super) subjects: Option<BTreeSet<Subject>>,
}

struct TaskArg {
	events: Sender,
	finish: tokio::sync::mpsc::UnboundedReceiver<tg::Result<()>>,
	graph: Arc<Mutex<Graph>>,
	id: tg::sync::Key,
	nodes: tokio::sync::mpsc::UnboundedReceiver<Vec<tg::Id>>,
	principal: Option<tg::Principal>,
	server: Server,
	stopper: Stopper,
	subjects: Option<BTreeSet<Subject>>,
}

/// The requests that the sync cannot answer yet.
#[derive(Default)]
struct Retained {
	next: u64,

	/// The requests to check again when each node changes.
	nodes: BTreeMap<tg::Id, BTreeSet<u64>>,

	requests: BTreeMap<u64, RetainedRequest>,
}

struct RetainedRequest {
	arg: VerifyArg,
	nodes: BTreeSet<tg::Id>,
	responder: service::Responder<Response>,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub(crate) enum Request {
	#[tangram_serialize(id = 0)]
	Verify(VerifyArg),
}

#[derive(Clone)]
pub(crate) struct Response(pub tangram_server_core::sync::service::Response);

impl Handle {
	pub fn finish(&self, result: tg::Result<()>) {
		self.sender.send(result).ok();
	}
}

impl Retained {
	/// Keep the nodes of a request in the graph until it is answered.
	fn insert(
		&mut self,
		graph: &mut Graph,
		arg: VerifyArg,
		responder: service::Responder<Response>,
	) {
		let id = self.next;
		self.next += 1;
		for node in std::iter::once(&arg.node).chain(&arg.root) {
			graph.retain_read(node);
		}
		let request = RetainedRequest {
			arg,
			nodes: BTreeSet::new(),
			responder,
		};
		self.requests.insert(id, request);
		self.update(graph, id);
	}

	/// Update the nodes whose changes can answer a request.
	fn update(&mut self, graph: &Graph, id: u64) {
		let request = self.requests.get_mut(&id).unwrap();
		let nodes = graph.verify_nodes(&request.arg);
		for node in request.nodes.difference(&nodes) {
			Self::remove_node(&mut self.nodes, node, id);
		}
		for node in nodes.difference(&request.nodes) {
			self.nodes.entry(node.clone()).or_default().insert(id);
		}
		request.nodes = nodes;
	}

	fn remove(&mut self, graph: &mut Graph, id: u64) -> RetainedRequest {
		let request = self.requests.remove(&id).unwrap();
		for node in std::iter::once(&request.arg.node).chain(&request.arg.root) {
			graph.release_read(node);
		}
		for node in &request.nodes {
			Self::remove_node(&mut self.nodes, node, id);
		}

		request
	}

	fn remove_node(nodes: &mut BTreeMap<tg::Id, BTreeSet<u64>>, node: &tg::Id, id: u64) {
		if let Some(ids) = nodes.get_mut(node) {
			ids.remove(&id);
			if ids.is_empty() {
				nodes.remove(node);
			}
		}
	}

	/// Get the requests that the changed nodes can answer.
	fn changed(&self, nodes: &[tg::Id]) -> BTreeSet<u64> {
		nodes
			.iter()
			.filter_map(|node| self.nodes.get(node))
			.flatten()
			.copied()
			.collect()
	}

	fn cancelled(&self) -> Vec<u64> {
		self.requests
			.iter()
			.filter(|(_, request)| request.responder.is_cancelled())
			.map(|(id, _)| *id)
			.collect()
	}
}

impl Component {
	pub(super) fn spawn_sync_service_task(&self, session: &Session, arg: SpawnArg) -> Handle {
		let SpawnArg {
			events,
			graph,
			id,
			principal,
			subjects,
		} = arg;
		let (sender, finish) = tokio::sync::mpsc::unbounded_channel();
		let handle = Handle { sender };
		let (nodes_sender, nodes) = tokio::sync::mpsc::unbounded_channel();
		graph.lock().unwrap().set_changed(nodes_sender.downgrade());
		self.service_tasks
			.spawn({
				let component = self.clone();
				let server = session.server.clone();
				move |stopper| async move {
					let arg = TaskArg {
						events,
						finish,
						graph,
						id,
						nodes,
						principal,
						server,
						stopper,
						subjects,
					};
					let result = component.sync_service_task(arg).await;

					// Close the graph's node notifications once the service stops.
					drop(nodes_sender);
					if let Err(error) = &result {
						tracing::error!(error = %error.trace(), "the sync service task failed");
					}
					result
				}
			})
			.detach();
		handle
	}
}

impl Component {
	/// Ask a sync's service to verify a node, over the local channel if it runs on this server, waiting until the sync can answer.
	pub(crate) async fn request_sync_verification(
		&self,
		sync: &tg::sync::Key,
		arg: VerifyArg,
		ack: &tokio::sync::Notify,
	) -> tg::Result<Option<Output>> {
		let Response(response) = loop {
			let server = self.servers.get(sync).map(|server| server.value().clone());
			let result = self
				.client
				.request_with_ack(
					sync,
					server.as_ref(),
					Request::Verify(arg.clone()),
					Some(ack),
				)
				.await;
			match result {
				Ok(response) => break response,

				Err(service::Error::Stopped) => {
					return Err(tg::error!(
						code = tg::error::Code::Cancellation,
						"the server is stopping"
					));
				},

				// Recheck the index when the sync ended before answering, even if it accepted this read.
				Err(service::Error::OwnerLost) => ack.notify_one(),
				Err(service::Error::Timeout) => return Ok(None),

				Err(error) => return Err(tg::error!(!error, "the sync request failed")),
			}
		};
		if let Some(error) = response.error {
			let error = tg::Error::try_from(error).unwrap_or_else(|source| {
				tg::error!(!source, "failed to deserialize the sync service error")
			});
			return Err(error);
		}
		Ok(response.output)
	}

	async fn sync_service_task(&self, arg: TaskArg) -> tg::Result<()> {
		let TaskArg {
			events,
			mut finish,
			graph,
			id,
			mut nodes,
			principal,
			server,
			stopper,
			subjects,
		} = arg;
		let server = &server;
		let id = &id;
		// Start answering the sync's verification requests, and register the service so that the requests on this server skip the messenger.
		tangram_server_core::checkpoint!(server, "sync.service.subscribe").await;
		let options = server.config.sync.service.clone();
		let observer = Arc::new(observer(server.checkpoints.clone()));
		let service =
			service::Server::start(&server.messenger, SUBJECT, id, options.clone(), observer);
		self.servers.insert(id.clone(), service.clone());

		// Stop and unregister the service when this task ends, even if it panics or is aborted.
		let guard = std::mem::DropGuard::new((), {
			let component = self.clone();
			let id = id.clone();
			let service = service.clone();
			move |()| {
				service.stop();
				component
					.servers
					.remove_if(&id, |_, server| server.is_stopped());
			}
		});

		// Answer the requests as the sync's nodes arrive, retaining each until it can be answered.
		let mut finished = None::<tg::Result<()>>;
		let mut indexing = None;
		let mut indexed = false;
		let mut retained = Retained::default();
		let mut prune = tokio::time::interval(options.heartbeat_interval);
		prune.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		let result = loop {
			tokio::select! {
				() = stopper.wait() => {
					let error = tg::error!(code = tg::error::Code::Cancellation, "the server is stopping");
					self.sync_service_finish(server, &graph, &mut finished, &mut retained, Err(error)).await;
					break Ok(());
				},
				result = finish.recv(), if finished.is_none() => {
					// Leave unanswered requests to retry against a new attempt if the transfer failed or disconnected.
					if !matches!(result, Some(Ok(()))) {
						break Ok(());
					}
					self.sync_service_finish(server, &graph, &mut finished, &mut retained, Ok(())).await;
					indexing = Some(Self::sync_service_wait(server.clone(), id.clone()).boxed());
				},
				() = async { indexing.as_mut().unwrap().await }, if indexing.is_some() => {
					indexing = None;
					indexed = true;
				},
				Some(ids) = nodes.recv() => {
					let now = server.clock.unix_timestamp();
					for id in retained.changed(&ids) {
						let mut graph = graph.lock().unwrap();
						let result = graph.verify(&retained.requests[&id].arg, now);
						if let Ok(None) = result {
							retained.update(&graph, id);
							continue;
						}
						let request = retained.remove(&mut graph, id);
						drop(graph);
						Self::sync_service_respond(server, &request.arg, request.responder, result);
					}
				},
				incoming = service.next() => {
					let Some((request, responder)) = incoming else {
						break Err(tg::error!("the sync service stopped"));
					};
					let Request::Verify(arg) = std::sync::Arc::unwrap_or_clone(request);

					// Do not wait for a subject that the sync does not get any nodes for.
					let subject = arg
						.principal
						.as_ref()
						.or(principal.as_ref())
						.map(tg::Principal::to_subject)
						.filter(|subject| subjects.as_ref().is_none_or(|subjects| subjects.contains(subject)));
					let Some(subject) = subject else {
						Self::sync_service_respond(server, &arg, responder, Ok(None));
						continue;
					};
					let now = server.clock.unix_timestamp();
					let result = Self::sync_service_result(&graph, finished.as_ref(), &arg, now);
					if let Some(result) = result {
						Self::sync_service_respond(server, &arg, responder, result);
						continue;
					}
					tangram_server_core::checkpoint!(server, "sync.service.request.retain", node = %arg.node).await;
					if !responder.ack() {
						continue;
					}

					// Get the nodes sooner than the ones that nothing waits for.
					let keys = std::iter::once(&arg.node)
						.chain(&arg.root)
						.map(|id| (id.clone(), subject.clone()))
						.collect::<Vec<_>>();
					retained.insert(&mut graph.lock().unwrap(), arg, responder);
					for key in keys {
						events.send(Event::Prioritize(key)).ok();
					}
				},
				_ = prune.tick() => {
					// Drop the retained requests whose clients cancelled them or stopped, and check whether to stop.
					for id in retained.cancelled() {
						retained.remove(&mut graph.lock().unwrap(), id);
					}
				},
			}

			// Stop once indexing finishes and the sync has no attempts left.
			if indexed && service.status().attempts == 0 {
				break Ok(());
			}
		};

		// Stop the service, unregister it, and wait for its responses to be acknowledged.
		drop(guard);
		service.wait().await;
		let subject = format!("{SUBJECT}.{id}");
		tangram_server_core::checkpoint!(server, "sync.service.stopped", subject = %subject).await;

		result
	}

	/// Record the sync's result and answer every retained request with it.
	async fn sync_service_finish(
		&self,
		server: &Server,
		graph: &Mutex<Graph>,
		finished: &mut Option<tg::Result<()>>,
		retained: &mut Retained,
		result: tg::Result<()>,
	) {
		if finished.is_some() {
			return;
		}
		let now = server.clock.unix_timestamp();
		let ids = retained.requests.keys().copied().collect::<Vec<_>>();
		for id in ids {
			let (request, output) = {
				let mut graph = graph.lock().unwrap();
				let request = retained.remove(&mut graph, id);
				let output = graph.verify(&request.arg, now);
				(request, output)
			};
			let output = match output {
				Ok(None) => result.clone().map(|()| None),
				output => output,
			};
			Self::sync_service_respond(server, &request.arg, request.responder, output);
		}
		*finished = Some(result);
		tangram_server_core::checkpoint!(server, "sync.service.finish").await;
	}

	// Keep answering verification requests until the permissions and storage are indexed.
	async fn sync_service_wait(server: Server, id: tg::sync::Key) {
		let options = tangram_futures::retry::Options {
			max_retries: u64::MAX,
			..Default::default()
		};
		let result = tangram_futures::retry::retry(&options, || {
			let server = server.clone();
			let id = id.clone();
			async move {
				let result =
					Self::sync_service_await_indexing(&server.session(&server.context)).await;
				let Err(error) = result else {
					return Ok(ControlFlow::Break(()));
				};
				tracing::warn!(error = %error.trace(), %id, "failed to wait for indexing");
				tangram_server_core::checkpoint!(server, "sync.service.index.failed", id = %id)
					.await;
				Ok::<_, tg::Error>(ControlFlow::Continue(error))
			}
		})
		.await;
		if let Err(error) = result {
			tracing::error!(error = %error.trace(), %id, "failed to wait for indexing");
		}
	}

	pub(crate) async fn sync_service_await_indexing(session: &Session) -> tg::Result<()> {
		let updates = [
			tg::index::Update::Permission,
			tg::index::Update::StorageAndMetadata,
		]
		.into();
		session
			.wait_for_index(tangram_server_core::indexer::Writes::Indexers, updates)
			.await?;
		Ok(())
	}

	/// Get the result of a request, or `None` if the sync cannot answer it yet.
	fn sync_service_result(
		graph: &Mutex<Graph>,
		finished: Option<&tg::Result<()>>,
		arg: &VerifyArg,
		now: i64,
	) -> Option<tg::Result<Option<Output>>> {
		match graph.lock().unwrap().verify(arg, now) {
			Ok(None) => finished.map(|result| result.clone().map(|()| None)),
			result => Some(result),
		}
	}

	fn sync_service_respond(
		server: &Server,
		arg: &VerifyArg,
		responder: service::Responder<Response>,
		result: tg::Result<Option<Output>>,
	) {
		let response = Self::sync_service_response(server, arg, result);
		responder.respond(Response(response));
	}

	/// Create the response to a request, with the verified permissions.
	fn sync_service_response(
		server: &Server,
		arg: &VerifyArg,
		result: tg::Result<Option<Output>>,
	) -> tangram_server_core::sync::service::Response {
		let result = result.map(|mut output| {
			if let Some(output) = &mut output {
				Self::sync_service_add_entry(server, arg, output);
			}
			output
		});
		match result {
			Ok(output) => tangram_server_core::sync::service::Response {
				error: None,
				output,
			},
			Err(error) => {
				let error = tg::error!(!error, "the sync failed");
				let tg::Either::Left(error) = error.to_data_or_id() else {
					unreachable!()
				};
				tangram_server_core::sync::service::Response {
					error: Some(error),
					output: None,
				}
			},
		}
	}

	fn sync_service_add_entry(server: &Server, arg: &VerifyArg, output: &mut Output) {
		let permissions = output.permissions().iter().collect::<Vec<_>>();
		if permissions.is_empty() {
			return;
		}
		let expires_at = server.clock.unix_timestamp()
			+ i64::try_from(server.config.sync.permission_time_to_live.as_secs()).unwrap();
		let entry = tangram_cache::permission::Entry {
			condition: None,
			expires_at,
			permissions,
		};
		match output {
			Output::Object(output) => {
				output.entries.push((arg.node.clone(), entry));
			},
			Output::Process(output) => {
				output.entries.push((arg.node.clone(), entry));
			},
		}
	}
}

impl tangram_messenger::Payload for Request {
	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		tangram_serialize::to_vec(self)
			.map(Into::into)
			.map_err(tangram_messenger::Error::serialization)
	}

	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error> {
		tangram_serialize::from_slice(&bytes).map_err(tangram_messenger::Error::deserialization)
	}
}

impl tangram_messenger::Payload for Response {
	fn serialize(&self) -> Result<bytes::Bytes, tangram_messenger::Error> {
		tangram_serialize::to_vec(&self.0)
			.map(Into::into)
			.map_err(tangram_messenger::Error::serialization)
	}

	fn deserialize(bytes: bytes::Bytes) -> Result<Self, tangram_messenger::Error> {
		tangram_serialize::from_slice(&bytes)
			.map(Self)
			.map_err(tangram_messenger::Error::deserialization)
	}
}

/// Create the observer of the sync service's events, whose checkpoints carry the node of each request.
pub(crate) fn observer(
	checkpoints: Option<Arc<tangram_server_core::checkpoint::State>>,
) -> service::Checkpoints<Request> {
	service::Checkpoints::with_params(checkpoints, NAME, |request, params| match request {
		Request::Verify(arg) => {
			params.insert("node".to_owned(), arg.node.to_string().into());
		},
	})
}
