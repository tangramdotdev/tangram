use {
	super::{
		Indexer, IndexerState,
		queue::{self, Queue, Queues},
		wait,
	},
	crate::Component,
	futures::future,
	std::sync::{Arc, Mutex},
	tangram_client::prelude::*,
	tangram_server_core::{Server, indexer::EnqueueArg},
	tangram_server_discovery as service,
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

	#[tangram_serialize(id = 2)]
	WaitPriority,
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
	pub queues: Queues,
	pub requests: tokio::task::JoinSet<tg::Result<()>>,
	pub state: Arc<Mutex<IndexerState>>,
	pub wait_sender: wait::Senders,
}

struct HandleIndexerRequestArgs {
	guard: Guard,
	queues: Queues,
	request: Request,
	sender: Sender,
	wait_sender: wait::Senders,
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
	) -> tg::Result<tangram_server_discovery::Delivery<tg::Result<ResponseOutput>>> {
		let config = &server.config.indexer.request;
		let options = tangram_server_core::control::Options {
			retry: config.retry.clone().into(),
			timeout: config.timeout,
		};
		self.indexers
			.send(
				server,
				indexer,
				id,
				arg,
				options,
				config.response_time_to_live,
			)
			.await
	}
}

impl Indexer {
	async fn handle_indexer_request(&self, args: HandleIndexerRequestArgs) -> tg::Result<()> {
		let HandleIndexerRequestArgs {
			mut guard,
			queues,
			request,
			sender,
			wait_sender,
		} = args;
		let result = match request.arg {
			RequestArg::Enqueue(arg) => Self::handle_enqueue_request(&queues, arg)
				.await
				.map(|()| ResponseOutput::Enqueue),
			RequestArg::Wait | RequestArg::WaitPriority => self
				.wait_for_indexing(
					&wait_sender,
					request.id.clone(),
					matches!(request.arg, RequestArg::WaitPriority),
				)
				.await
				.map(|()| ResponseOutput::Wait),
		};
		guard.finish();
		sender.send_now(Response::new(request.id, result));
		Ok(())
	}

	#[tracing::instrument(name = "indexer.enqueue", level = "debug", skip_all, fields(archive = arg.archive.writes.len(), index = arg.index.writes.len()), err(level = "debug"))]
	async fn handle_enqueue_request(queues: &Queues, arg: EnqueueArg) -> tg::Result<()> {
		// Each write is independent. Keep the original vector for the common object-only request.
		let EnqueueArg { archive, mut index } = arg;
		let writes = index
			.writes
			.extract_if(.., |write| write.uses_priority_queue())
			.collect();
		let priority = tangram_index::write::Arg { writes };
		future::try_join3(
			Self::enqueue_writes(&queues.archive, queue::Writes::Archive(archive)),
			Self::enqueue_writes(&queues.index, queue::Writes::Index(index)),
			Self::enqueue_writes(&queues.priority, queue::Writes::Index(priority)),
		)
		.await?;
		Ok(())
	}

	async fn enqueue_writes(queue: &Queue, writes: queue::Writes) -> tg::Result<()> {
		if writes.len() == 0 {
			return Ok(());
		}

		// Send the writes to the queue's queue task, which puts them in the queue's memory for the write task or writes them to the cache's queue.
		let (assigned, assigned_receiver) = tokio::sync::oneshot::channel();
		let (written, written_receiver) = tokio::sync::oneshot::channel();
		let request = queue::Request {
			assigned,
			writes,
			written,
		};
		queue
			.sender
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

		// Accept writes that overflowed to the cache's queue when their queue item writes finish, because the cache then holds their only copy.
		if assignment.overflowed {
			queued.await?;
			return Ok(());
		}

		// Accept writes in memory when they are either written to the cache's queue or processed. A queue that is not durable writes no queue items for them, so it accepts them at once.
		let handled = Self::wait_for_processing(queue, &assignment.sequences);
		tangram_server_core::control::accept::accept(queued, handled).await?;

		Ok(())
	}

	async fn wait_for_processing(queue: &Queue, sequences: &[u64]) -> tg::Result<()> {
		loop {
			let notified = queue.changed.notified();
			let processed = {
				let state = queue.state.lock().unwrap();
				sequences
					.iter()
					.all(|sequence| state.processing_finished(*sequence))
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
		let enqueue = matches!(request.arg, RequestArg::Enqueue(_));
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
			queues: self.queues.clone(),
			request,
			sender,
			wait_sender: self.wait_sender.clone(),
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
