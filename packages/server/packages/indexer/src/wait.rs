use {
	crate::{Indexer, queue::Queue},
	futures::{FutureExt as _, StreamExt as _, stream::FuturesUnordered},
	std::{collections::BTreeMap, time::Instant},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_server_core::Server,
};

#[cfg(test)]
mod tests;

pub(super) type Receiver = tokio::sync::mpsc::Receiver<Request>;
pub(super) type Sender = tokio::sync::mpsc::Sender<Request>;

type TaskWaits = FuturesUnordered<futures::future::BoxFuture<'static, Vec<String>>>;

struct State {
	task_waits: TaskWaits,
	waits: BTreeMap<String, Request>,
}

pub(super) struct Request {
	id: String,
	phase_started: Instant,
	span: tracing::Span,
	sender: tokio::sync::oneshot::Sender<tg::Result<()>>,
	state: RequestState,
}

#[derive(Clone, Copy)]
pub(super) enum RequestState {
	Queues,
	QueuesPending { index_sequence: u64 },
	Tasks,
	TasksPending,
}

impl Request {
	fn finish_phase(&mut self, field: &'static str) {
		let now = Instant::now();
		self.span
			.record(field, (now - self.phase_started).as_secs_f64() * 1000.0);
		self.phase_started = now;
	}
}

impl Indexer {
	#[tracing::instrument(name = "indexer.wait", level = "info", skip_all, fields(
		%id,
		admission_ms = tracing::field::Empty,
		batch_wait_ms = tracing::field::Empty,
		object_puts_ms = tracing::field::Empty,
		queue_ms = tracing::field::Empty,
		queue_read = tracing::field::Empty,
		queue_target = tracing::field::Empty,
	), err)]
	pub(crate) async fn wait_for_indexing(
		&self,
		wait_sender: &Sender,
		id: String,
	) -> tg::Result<()> {
		tangram_server_core::checkpoint!(
			self.server,
			"indexer.request.receive",
			request = id.clone()
		)
		.await;
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let request = Request {
			id,
			phase_started: Instant::now(),
			span: tracing::Span::current(),
			sender,
			state: RequestState::Tasks,
		};
		wait_sender
			.send(request)
			.await
			.map_err(|_| tg::error!("the indexer wait task stopped"))?;
		receiver
			.await
			.map_err(|_| tg::error!("the indexer wait task stopped"))??;
		Ok(())
	}

	/// Answer each wait request once the object put tasks have finished and the index queue has processed the index writes that it was given before the request.
	pub(super) async fn wait_task(
		&self,
		queue: &Queue,
		mut receiver: Receiver,
		stopper: Stopper,
	) -> tg::Result<()> {
		let mut state = State::new();
		let mut interval = tokio::time::interval(self.server.config.indexer.request.poll_interval);
		interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		loop {
			// Register before reading progress so changes during the reads wake the next pass.
			let notified = queue.changed.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();

			// Advance every request as far as the current queue state allows.
			state.waits.retain(|_, request| !request.sender.is_closed());
			if !state
				.waits
				.values()
				.any(|request| matches!(request.state, RequestState::TasksPending))
			{
				state.task_waits.clear();
			}
			if !state.waits.is_empty() {
				state.start_task_wait(&self.server);
				let (read, target) = {
					let state = queue.state.lock().unwrap();
					(state.read_sequence(), state.target_sequence())
				};
				state.poll_queues(read, target);
			}

			// Wake on new requests, task wait completion, index queue changes, or the fallback tick.
			tokio::select! {
				() = stopper.wait() => return Ok(()),
				request = receiver.recv(), if state.waits.len() < self.server.config.indexer.request.wait_concurrency => {
					let mut request = request.ok_or_else(|| tg::error!("the indexer wait request channel closed"))?;
					request.finish_phase("admission_ms");
					state.waits.insert(request.id.clone(), request);
				},
				Some(ids) = state.task_waits.next(), if !state.task_waits.is_empty() => {
					state.handle_task_wait(ids);
				},
				() = &mut notified, if !state.waits.is_empty() => {},
				_ = interval.tick(), if !state.waits.is_empty() => {},
			}
		}
	}
}

impl State {
	fn new() -> Self {
		Self {
			task_waits: TaskWaits::new(),
			waits: BTreeMap::new(),
		}
	}

	fn poll_queues(&mut self, read: u64, target: u64) {
		// Capture the private index queue cutoff for the next batch of requests.
		for request in self.waits.values_mut() {
			if matches!(request.state, RequestState::Queues) {
				request.finish_phase("object_puts_ms");
				request.span.record("queue_read", read);
				request.span.record("queue_target", target);
				request.state = RequestState::QueuesPending {
					index_sequence: target,
				};
			}
		}

		// Finish each request once the index queue has passed its cutoff.
		let ids = self
			.waits
			.iter()
			.filter_map(|(id, request)| {
				let RequestState::QueuesPending { index_sequence } = request.state else {
					return None;
				};
				(read >= index_sequence).then(|| id.clone())
			})
			.collect::<Vec<_>>();
		for id in ids {
			if let Some(mut request) = self.waits.remove(&id) {
				request.finish_phase("queue_ms");
				request.sender.send(Ok(())).ok();
			}
		}
	}

	fn start_task_wait(&mut self, server: &Server) {
		if !self.task_waits.is_empty() {
			return;
		}
		let ids = self
			.waits
			.iter_mut()
			.filter_map(|(id, request)| {
				if !matches!(request.state, RequestState::Tasks) {
					return None;
				}
				request.finish_phase("batch_wait_ms");
				request.state = RequestState::TasksPending;
				Some(id.clone())
			})
			.collect::<Vec<_>>();
		if ids.is_empty() {
			return;
		}
		let server = server.clone();
		self.task_waits.push(
			async move {
				let request = ids.first().unwrap().clone();
				tangram_server_core::checkpoint!(server, "indexer.request.wait", request,).await;
				server
					.components
					.object
					.wait_remote_object_put_tasks()
					.await;

				ids
			}
			.boxed(),
		);
	}

	fn handle_task_wait(&mut self, ids: Vec<String>) {
		for id in ids {
			let Some(request) = self.waits.get_mut(&id) else {
				continue;
			};
			if matches!(request.state, RequestState::TasksPending) {
				request.state = RequestState::Queues;
			}
		}
	}
}
