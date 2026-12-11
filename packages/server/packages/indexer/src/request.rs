use {
	super::{Indexer, IndexerState, queue, wait},
	crate::Component,
	std::sync::{Arc, Mutex},
	tangram_client::prelude::*,
	tangram_server_core::{Server, indexer::EnqueueArg, service},
};

#[cfg(test)]
mod tests;

pub(crate) type Request = service::Request<RequestArg>;

type Response = service::Response<ResponseOutput>;

type Sender = service::Sender<Kind>;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub(crate) enum RequestArg {
	#[tangram_serialize(id = 0)]
	Enqueue(EnqueueArg),

	#[tangram_serialize(id = 1)]
	Wait,
}

#[derive(
	Clone,
	Debug,
	derive_more::TryUnwrap,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub(crate) enum ResponseOutput {
	#[tangram_serialize(id = 0)]
	Enqueue,

	#[tangram_serialize(id = 1)]
	Wait,
}

/// The indexer kind of server.
pub(crate) struct Kind;

/// The handler that runs each accepted request concurrently.
pub(super) struct Handler {
	pub changed: Arc<tokio::sync::Notify>,
	pub indexer: Indexer,
	pub requests: tokio::task::JoinSet<tg::Result<()>>,
	pub state: Arc<Mutex<IndexerState>>,
	pub wait_sender: wait::Sender,
	pub queue_sender: queue::Sender,
}

struct HandleIndexerRequestArgs {
	guard: Guard,
	request: Request,
	sender: Sender,
	wait_sender: wait::Sender,
	queue_sender: queue::Sender,
}

pub(super) struct Guard {
	changed: Arc<tokio::sync::Notify>,
	enqueue: bool,
	state: Arc<Mutex<IndexerState>>,
}

impl Component {
	pub(crate) async fn send_indexer_request(
		&self,
		server: &Server,
		indexer: &tg::indexer::Id,
		id: &str,
		arg: RequestArg,
	) -> tg::Result<Option<tg::Result<ResponseOutput>>> {
		let config = &server.config.indexer.request;
		let options = tangram_server_core::control::Options {
			retry: config.retry.clone().into(),
			timeout: config.timeout,
		};
		service::send::<Kind>(server, indexer, id, arg, options).await
	}
}

impl Indexer {
	async fn handle_indexer_request(&self, args: HandleIndexerRequestArgs) -> tg::Result<()> {
		let HandleIndexerRequestArgs {
			mut guard,
			request,
			sender,
			wait_sender,
			queue_sender,
		} = args;
		let result = match request.arg {
			RequestArg::Enqueue(arg) => {
				Self::handle_enqueue_request(&guard.state, &guard.changed, &queue_sender, arg)
					.await
					.map(|()| ResponseOutput::Enqueue)
			},
			RequestArg::Wait => self
				.wait_for_indexing(&wait_sender, request.id.clone())
				.await
				.map(|()| ResponseOutput::Wait),
		};
		guard.finish();
		sender.send_now(service::ClientMessage::Response(Response::new(
			request.id, result,
		)));
		Ok(())
	}

	#[tracing::instrument(name = "indexer.enqueue", level = "debug", skip_all, fields(archive = arg.archive.writes.len(), index = arg.index.writes.len()), err(level = "debug"))]
	async fn handle_enqueue_request(
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		queue_sender: &queue::Sender,
		arg: EnqueueArg,
	) -> tg::Result<()> {
		// Send the request to the queue task, which hands its writes to the write tasks in memory or writes them to the cache's queues.
		let (assigned, assigned_receiver) = tokio::sync::oneshot::channel();
		let (written, written_receiver) = tokio::sync::oneshot::channel();
		let request = queue::Request {
			arg,
			assigned,
			written,
		};
		queue_sender
			.send(request)
			.await
			.map_err(|_| tg::error!("the indexer queue task stopped"))?;
		let assignment = assigned_receiver
			.await
			.map_err(|_| tg::error!("the indexer queue task stopped"))??;
		let queued = async {
			written_receiver
				.await
				.map_err(|_| tg::error!("the indexer queue task stopped"))?
		};

		// Accept a request whose writes overflowed to the cache's queues when their queue item writes finish, because the cache then holds their only copy.
		if assignment.overflowed {
			queued.await?;
			return Ok(());
		}

		// Accept a request whose writes are held in memory when they are either written to the cache's queues or processed. An in-memory queue writes no queue items for them, so it accepts the request at once.
		let handled = Self::wait_for_processing(state, changed, &assignment.sequences);
		tangram_server_core::control::accept::accept(queued, handled).await?;

		Ok(())
	}

	async fn wait_for_processing(
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		sequences: &[(queue::Kind, u64)],
	) -> tg::Result<()> {
		loop {
			let notified = changed.notified();
			let processed = {
				let state = state.lock().unwrap();
				sequences
					.iter()
					.all(|(kind, sequence)| state.queues.processing_finished(*kind, *sequence))
			};
			if processed {
				return Ok(());
			}
			notified.await;
		}
	}
}

impl service::Kind for Kind {
	type Arg = RequestArg;

	type Id = tg::indexer::Id;

	type Output = ResponseOutput;

	const NAME: &'static str = "indexer";

	async fn available(server: &Server) -> tg::Result<Vec<Self::Id>> {
		let indexers = Component::get_indexers(server).await?;
		let indexers = indexers.into_iter().map(|indexer| indexer.id).collect();

		Ok(indexers)
	}
}

impl service::Handler<Kind> for Handler {
	type Accepted = Guard;

	fn accept(&mut self, request: &Request) -> Option<Self::Accepted> {
		// Accept requests only while the indexer is available, so that callers retry or fail over while it starts or stops.
		let enqueue = !matches!(request.arg, RequestArg::Wait);
		let mut state = self.state.lock().unwrap();
		if !state.available {
			return None;
		}
		if enqueue {
			state.enqueues += 1;
		}
		let guard = Guard {
			changed: self.changed.clone(),
			enqueue,
			state: self.state.clone(),
		};

		Some(guard)
	}

	async fn handle(&mut self, request: Request, guard: Guard, sender: Sender) -> tg::Result<()> {
		// Propagate the errors of the handlers that finished.
		while let Some(result) = self.requests.try_join_next() {
			result
				.map_err(|source| tg::error!(!source, "an indexer request handler panicked"))??;
		}

		// Spawn the handler.
		let indexer = self.indexer.clone();
		let args = HandleIndexerRequestArgs {
			guard,
			request,
			sender,
			wait_sender: self.wait_sender.clone(),
			queue_sender: self.queue_sender.clone(),
		};
		self.requests
			.spawn(async move { indexer.handle_indexer_request(args).await });

		Ok(())
	}

	async fn shutdown(&mut self) {
		// The queues are drained and indexing has finished when the shutdown task stops reception.
		self.requests.shutdown().await;
	}
}

impl Guard {
	fn finish(&mut self) {
		if self.enqueue {
			self.state
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner)
				.enqueues -= 1;
			self.enqueue = false;
			self.changed.notify_waiters();
		}
	}
}

impl Drop for Guard {
	fn drop(&mut self) {
		self.finish();
	}
}
