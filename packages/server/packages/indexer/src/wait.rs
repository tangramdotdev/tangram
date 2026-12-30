use {
	crate::{Indexer, queue::Queue},
	futures::{Stream, StreamExt as _},
	std::{
		collections::VecDeque,
		time::{Duration, Instant},
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
};

#[cfg(test)]
mod tests;

pub(super) type Receiver = tokio::sync::mpsc::Receiver<Request>;
pub(super) type Sender = tokio::sync::mpsc::Sender<Request>;

pub(super) struct Request {
	id: String,
	phase_started: Instant,
	span: tracing::Span,
	sender: tokio::sync::oneshot::Sender<tg::Result<()>>,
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
		receiver: Receiver,
		stopper: Stopper,
	) -> tg::Result<()> {
		let config = &self.server.config.indexer.request;
		let batches = tokio_stream::wrappers::ReceiverStream::new(receiver)
			.ready_chunks(config.wait_batch_size)
			.map(|requests| self.wait_batch(requests))
			.buffer_unordered(config.wait_concurrency);
		let limit = config
			.wait_batch_size
			.saturating_mul(config.wait_concurrency);
		tokio::select! {
			() = stopper.wait() => Ok(()),
			result = Self::wait_queue(queue, batches, limit, config.poll_interval) => result,
		}
	}

	async fn wait_batch(&self, mut requests: Vec<Request>) -> Vec<Request> {
		requests.retain(|request| !request.sender.is_closed());
		let Some(first) = requests.first() else {
			return requests;
		};
		let request = first.id.clone();
		for item in &mut requests {
			item.finish_phase("admission_ms");
		}
		tangram_server_core::checkpoint!(self.server, "indexer.request.wait", request,).await;
		self.server
			.components
			.object
			.wait_remote_object_put_tasks()
			.await;
		requests
	}

	async fn wait_queue(
		queue: &Queue,
		batches: impl Stream<Item = Vec<Request>>,
		limit: usize,
		poll_interval: Duration,
	) -> tg::Result<()> {
		tokio::pin!(batches);
		let mut pending = VecDeque::<(u64, Request)>::new();
		let mut interval = tokio::time::interval(poll_interval);
		interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		loop {
			let changed = queue.changed.notified();
			tokio::pin!(changed);
			changed.as_mut().enable();
			let batch = tokio::select! {
				batch = batches.next(), if pending.len() < limit => {
					batch.ok_or_else(|| tg::error!("the indexer wait request channel closed"))?
				},
				() = &mut changed, if !pending.is_empty() => Vec::new(),
				_ = interval.tick(), if !pending.is_empty() => {
					pending.retain(|(_, request)| !request.sender.is_closed());
					Vec::new()
				},
			};

			// Remote puts may enqueue writes. Sample the target after the batch
			// finishes those puts, freeing its slot while the queue catches up.
			let (read, target) = {
				let state = queue.state.lock().unwrap();
				(state.read_sequence(), state.target_sequence())
			};
			for mut request in batch {
				request.finish_phase("object_puts_ms");
				request.span.record("queue_read", read);
				request.span.record("queue_target", target);
				pending.push_back((target, request));
			}

			// Targets are sampled here in arrival order and never decrease.
			while let Some((_, mut request)) = pending.pop_front_if(|(target, _)| *target <= read) {
				request.finish_phase("queue_ms");
				request.sender.send(Ok(())).ok();
			}
		}
	}
}
